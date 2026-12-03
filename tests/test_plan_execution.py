"""Tests for the plan-execution coordinator shared by the daemon and run-once.

Attempts run through a real Engine and real ``@step`` functions against a real
plan store (see ``tests/execution_support.py``). Each test states a guarantee
and would fail if that guarantee were removed:

- a request is admitted from one plan snapshot, whatever prompted it;
- how an attempt ended, not the exception it raised, decides whether its
  request is consumed: a success, a drained ``continue_independent`` failure,
  a ``fail_fast`` attempt that stopped at its first failure and a preflight
  rejection under either policy are recorded, for the request the attempt was
  admitted with; a cancelled attempt and one aborted by an infrastructure
  failure leave the plan eligible;
- a recorded failure is finished: handing the plan over again, or changing
  its document without raising ``run_token``, starts nothing; a raised token
  runs it again under the engine's rule for reuse, and a token raised during
  the attempt stays open behind the recorded failure;
- at most one attempt per plan is in flight, excluded until its result is
  recorded or retained; a request arriving meanwhile is rechecked, not lost,
  and runs only if it is newer than the request that attempt ran;
- cancellation, of a caller or of the coordination itself, stops new steps but
  never abandons a running worker or a drained result; a coordination
  cancelled before it starts still releases its plan, and a CancelledError a
  step raises itself ends that attempt without stalling anything else;
- finalization is retried within its bound, never re-executes the plan, and a
  result it cannot record is kept and settled before the plan runs again, with
  one more bounded retry cycle per newer run request; after a restart, which
  is a new coordinator over the same store, the plan document alone decides;
- the line that resolves a finished request says which of four things is
  known about its result, worded the same for every ending: recorded with no
  newer request open, recorded with a newer request already open, recording
  not confirmed, or recording refused for good; no line calls an unconfirmed
  result unrecorded, and none asks for a new run token because of it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import unittest
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from tests.contract.support import problems
from tests.execution_support import (
    PLAN_ID,
    REALM,
    RETRYABLE,
    SCOPE,
    WAIT,
    CapturingEngine,
    Clock,
    ControlTestCase,
    CouchBackend,
    ExecutionTestCase,
    Gate,
    SQLiteBackend,
    chain_plan,
    directory_tree,
    lanes_plan,
    make_plan,
    run_bounded,
    spec,
)
from yggdrasil.contract import ATTEMPT_REPORT, PLAN_DOCUMENT
from yggdrasil.contract.read import is_eligible
from yggdrasil.core.engine import SUCCESS_MARKER
from yggdrasil.core.execution_ids import ExecutionIdAllocator, execution_timestamp
from yggdrasil.daemon.plan_execution import (
    DAEMON_CLAIM,
    ExecutionClaim,
    ExecutionResult,
    ExecutionStatus,
    PlanExecutionCoordinator,
    _describe_attempt,
    _log_level,
)
from yggdrasil.flow.attempt import AttemptContext
from yggdrasil.flow.errors import (
    AttemptCancelledError,
    OrchestrationError,
    PreflightValidationError,
)
from yggdrasil.flow.events.attempt_records import (
    ATTEMPT_REPORT_EVENT,
    ATTEMPT_STARTED_EVENT,
    ATTEMPTS_DIR,
    SpoolAttemptDirectories,
    SpoolAttemptHistory,
)
from yggdrasil.flow.events.emitter import FileSpoolEmitter
from yggdrasil.flow.model import (
    CONTINUE_INDEPENDENT_POLICY,
    FAIL_FAST_POLICY,
    Plan,
    StepSpec,
)
from yggdrasil.flow.outcomes import (
    AttemptReport,
    ExecutionOutcome,
    StepOutcome,
    TerminationReason,
)
from yggdrasil.flow.step import StepContext
from yggdrasil.ops.consumer import build_plan_snapshot
from yggdrasil.storage.errors import PlanStoreError
from yggdrasil.storage.plan_documents import build_plan_document
from yggdrasil.storage.plan_updates import FinalizationStatus, SupersessionReason

CONTINUE = CONTINUE_INDEPENDENT_POLICY
FAIL_FAST = FAIL_FAST_POLICY
POLICIES = (FAIL_FAST, CONTINUE)

T0 = datetime(2026, 9, 21, 12, 5, tzinfo=UTC)

COORDINATOR_LOGGER = "yggdrasil.daemon.plan_execution.PlanExecutionCoordinator"

# A fingerprint no step of these tests has: a marker holding it does not match.
OTHER_FINGERPRINT = "sha256:" + "0" * 64


def cyclic_plan(policy: str, plan_id: str = PLAN_ID) -> Plan:
    """A plan whose two steps depend on each other: preflight rejects it."""
    return make_plan(spec("a", "b"), spec("b", "a"), policy=policy, plan_id=plan_id)


def producing(step_id: str, *deps: str) -> StepSpec:
    """A scripted step that declares one output, ``<step_id>.out``."""
    declared = spec(step_id, *deps)
    declared.outputs = {"out": f"{step_id}.out"}
    return declared


def producing_chain(plan_id: str = PLAN_ID) -> Plan:
    """A fail_fast chain a -> b -> c, in which a and b each declare an output."""
    return make_plan(
        producing("a"), producing("b", "a"), spec("c", "b"), plan_id=plan_id
    )


def write_outputs(ctx: StepContext) -> None:
    """Write every output the step declares, as a well-behaved producer does."""
    for path in ctx.required_outputs.values():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"written by {ctx.step_id}", encoding="utf-8")


def fail_after_writing_nothing(ctx: StepContext) -> None:
    """Fail as a step does whose input is bad, before it writes anything."""
    raise RuntimeError(f"step {ctx.step_id} found a bad input")


def published_reports(emitter_events: list[dict]) -> list[dict]:
    """The reports published in a list of recorded events, in order."""
    return [
        event["report"]
        for event in emitter_events
        if event.get("type") == ATTEMPT_REPORT_EVENT
    ]


class ConsumptionScenarios:
    """Which endings consume an execution request, against one backend.

    Mixed into one test case per plan-store backend.
    """

    def test_successful_attempt_is_recorded_under_either_policy(self):
        for policy in POLICIES:
            plan_id = f"{PLAN_ID}_{policy}"
            with self.subTest(policy=policy):
                self.save(chain_plan(policy, plan_id=plan_id))

                result = self.execute(plan_id)

                self.assertEqual(result.status, ExecutionStatus.FINALIZED)
                self.assertTrue(result.succeeded)
                self.assertEqual(
                    result.finalization.status, FinalizationStatus.COMMITTED
                )
                self.assert_recorded(result)
                self.assertFalse(is_eligible(self.stored(plan_id)))

    def test_fail_fast_failure_is_recorded(self):
        # The attempt stops at its first failure, and that finishes its
        # request, as failed: the result and the executed token are written
        # together, and the plan is not eligible again.
        self.steps.fail("a", RuntimeError("boom"))
        self.save(chain_plan(FAIL_FAST))

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertFalse(result.succeeded)
        self.assertEqual(result.finalization.status, FinalizationStatus.COMMITTED)
        report = result.report
        self.assertEqual(report.outcome, ExecutionOutcome.FAILED)
        self.assertEqual(report.termination_reason, TerminationReason.FAILED_FAST)
        self.assertEqual(self.steps.calls, ["a"])  # b was never called
        stored = self.assert_failure_recorded(result, TerminationReason.FAILED_FAST)
        (published,) = published_reports(self.emitter.events)
        self.assertEqual(stored["last_finalized_execution"]["report"], published)

    def test_fail_fast_preflight_rejection_is_recorded(self):
        self.save(cyclic_plan(FAIL_FAST))

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertFalse(result.succeeded)
        report = result.report
        self.assertEqual(report.outcome, ExecutionOutcome.FAILED)
        self.assertEqual(
            report.termination_reason, TerminationReason.PREFLIGHT_REJECTED
        )
        self.assertIn("cycle", report.diagnostic.message)
        self.assertEqual(self.steps.calls, [])
        stored = self.assert_failure_recorded(
            result, TerminationReason.PREFLIGHT_REJECTED
        )
        (published,) = published_reports(self.emitter.events)
        self.assertEqual(stored["last_finalized_execution"]["report"], published)

    def test_drained_continuation_failure_consumes_the_request(self):
        # Lane 1 fails and its upload is blocked; lane 2 still completes.
        self.steps.fail("lane1_demux", RuntimeError("bad sample sheet"))
        self.save(lanes_plan(CONTINUE))

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertFalse(result.succeeded)
        report = result.report
        self.assertEqual(report.outcome, ExecutionOutcome.FAILED)
        self.assertEqual(report.termination_reason, TerminationReason.COMPLETED)
        self.assertEqual(
            report.step_outcomes,
            {
                "lane1_demux": StepOutcome.FAILED,
                "lane1_upload": StepOutcome.BLOCKED,
                "lane2_demux": StepOutcome.SUCCEEDED,
                "lane2_upload": StepOutcome.SUCCEEDED,
            },
        )
        self.assert_recorded(result)
        self.assertEqual(self.stored()["last_finalized_execution"]["outcome"], "failed")
        self.assertFalse(is_eligible(self.stored()))

    def test_continuation_preflight_rejection_consumes_the_request(self):
        self.save(cyclic_plan(CONTINUE))

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.PREFLIGHT_REJECTED
        )
        self.assertIn("cycle", result.report.diagnostic.message)
        self.assertEqual(self.steps.calls, [])
        self.assert_recorded(result)
        self.assertFalse(is_eligible(self.stored()))

    def test_step_ids_that_are_not_strings_are_rejected_and_recorded(self):
        # A stored document can carry anything as a step ID, and reading the
        # plan keeps it. Its rejection must still be reported and recorded
        # like any other preflight rejection, under either policy. What is
        # recorded conforms; the plan keeps its own problems, no more and no
        # fewer, and its body is not repaired. A null step ID is a missing
        # execution field instead, which admission refuses before
        # deserializing; see tests/test_plan_execution_controls.py.
        cases = [
            (policy, step_id)
            for policy in POLICIES
            for step_id in (["bad"], {"bad": 1})
        ]
        for index, (policy, step_id) in enumerate(cases):
            plan_id = f"{PLAN_ID}_malformed_{index}"
            with self.subTest(policy=policy, step_id=step_id):
                malformed = spec("b")
                malformed.step_id = step_id  # type: ignore[assignment]
                before = self.save(
                    make_plan(spec("a"), malformed, policy=policy, plan_id=plan_id)
                )

                result = self.execute(plan_id)

                report = result.report
                assert report is not None
                self.assertEqual(
                    report.termination_reason, TerminationReason.PREFLIGHT_REJECTED
                )
                assert report.diagnostic is not None
                self.assertEqual(
                    report.diagnostic.error_type, "PreflightValidationError"
                )
                self.assertIn("not a string", report.diagnostic.message)
                self.assertEqual(report.unreached_step_ids, ["a", step_id])
                self.assertEqual(result.status, ExecutionStatus.FINALIZED)
                after = self.assert_failure_recorded(
                    result, TerminationReason.PREFLIGHT_REJECTED, policy=policy
                )
                self.assertEqual(after["plan"], before["plan"])
                self.assertNotEqual(problems(PLAN_DOCUMENT, before), [])
                self.assertEqual(
                    problems(PLAN_DOCUMENT, after), problems(PLAN_DOCUMENT, before)
                )
                recorded_report = after["last_finalized_execution"]["report"]
                self.assertEqual(problems(ATTEMPT_REPORT, recorded_report), [])
        self.assertEqual(self.steps.calls, [])

    def test_orchestration_failure_leaves_the_request_eligible(self):
        self.emitter.fail_on.add("step.started")
        for policy in POLICIES:
            plan_id = f"{PLAN_ID}_{policy}"
            with self.subTest(policy=policy):
                self.save(chain_plan(policy, plan_id=plan_id))

                result = self.execute(plan_id)

                self.assertEqual(result.status, ExecutionStatus.UNFINISHED)
                self.assertEqual(
                    result.report.termination_reason,
                    TerminationReason.ORCHESTRATION_ERROR,
                )
                self.assert_unconsumed(plan_id)
        self.assertEqual(self.store.calls["finalize"], 0)

    def test_consumption_follows_the_ending_not_the_exception_type(self):
        # A step body may raise the engine's own control-flow types. They are
        # that step's ordinary failure, so the policy decides how the attempt
        # ends, as for any other: it stops at the failure under fail_fast and
        # drains under continue_independent. It is never a preflight rejection
        # or a cancellation, and it is recorded with the ending it had.
        cases = [
            (policy, error, ending)
            for policy, ending in (
                (FAIL_FAST, TerminationReason.FAILED_FAST),
                (CONTINUE, TerminationReason.COMPLETED),
            )
            for error in (
                PreflightValidationError("raised by a step"),
                AttemptCancelledError("raised by a step"),
            )
        ]
        for index, (policy, error, ending) in enumerate(cases):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(policy=policy, error=type(error).__name__):
                self.steps.fail("a", error)
                self.save(chain_plan(policy, plan_id=plan_id))

                result = self.execute(plan_id)

                self.assertEqual(
                    result.status, ExecutionStatus.FINALIZED, result.message
                )
                self.assertEqual(result.report.termination_reason, ending)
                self.assertEqual(result.report.step_outcomes["a"], StepOutcome.FAILED)
                self.assert_failure_recorded(result, ending, policy=policy)


class TestConsumptionSQLite(ConsumptionScenarios, ExecutionTestCase):
    """The consumption rule against the SQLite plan store."""


class TestConsumptionCouch(ConsumptionScenarios, ExecutionTestCase):
    """The consumption rule against the CouchDB plan store."""

    backend_type = CouchBackend


class FinishedFailureScenarios:
    """What follows once a fail_fast failure has finished its request.

    A rerun is a new request, and runs under the engine's rule for reuse. A
    newer request raised during the attempt stays open behind the recorded
    failure. A result that cannot be confirmed is kept pending, and after a
    restart the plan document decides; one that is refused for good is
    dropped. Cancelled attempts finish nothing. Mixed into one
    ``ExecutionTestCase`` per plan-store backend.
    """

    # ----- a rerun is a new request -----

    def test_a_raised_run_token_runs_a_failed_plan_again(self):
        # Reuse keeps its two conditions: a step is reused only when its
        # success marker matches its fingerprint and its declared outputs
        # exist. The step that failed runs again when it is reached.
        written = {}

        def write(ctx):
            written[ctx.step_id] = dict(ctx.required_outputs)
            write_outputs(ctx)

        def remove_output(plan_id):
            for path in written["a"].values():
                path.unlink()

        def change_fingerprint(plan_id):
            marker = self.engine.work_root / plan_id / "a" / SUCCESS_MARKER
            self.assertTrue(marker.exists())
            marker.write_text(OTHER_FINGERPRINT, encoding="utf-8")

        cases = (
            ("both conditions hold", None, write, True),
            ("an output is missing", remove_output, write, True),
            ("the fingerprint differs", change_fingerprint, write, True),
            ("the step fails again", None, fail_after_writing_nothing, False),
        )
        for index, (case, change, second_b, succeeds) in enumerate(cases):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(case):
                self.steps.behaviors.update(a=write, b=fail_after_writing_nothing)
                self.save(producing_chain(plan_id))
                first = self.execute(plan_id)
                self.assertEqual(first.status, ExecutionStatus.FINALIZED)
                self.assert_failure_recorded(first, TerminationReason.FAILED_FAST)
                self.assertTrue(written["a"])
                if change is not None:
                    change(plan_id)
                self.steps.behaviors["b"] = second_b
                self.request_rerun(plan_id)
                del self.steps.calls[:]

                second = self.execute(plan_id)

                self.assertEqual(second.status, ExecutionStatus.FINALIZED)
                report = second.report
                self.assertEqual(report.run_token, 1)
                skipped = [
                    event["step_id"]
                    for event in self.emitter.events
                    if event.get("type") == "step.skipped"
                    and event.get("execution_id") == report.execution_id
                    and event.get("reason") == "cache_hit"
                ]
                reused = change is None
                self.assertEqual(skipped, ["a"] if reused else [])
                self.assertEqual(
                    report.step_outcomes["a"],
                    StepOutcome.REUSED if reused else StepOutcome.SUCCEEDED,
                )
                called = ["b", "c"] if succeeds else ["b"]
                self.assertEqual(self.steps.calls, called if reused else ["a", *called])
                if succeeds:
                    self.assertTrue(second.succeeded)
                    self.assert_recorded(second, run_token=1)
                else:
                    self.assertEqual(
                        report.termination_reason, TerminationReason.FAILED_FAST
                    )
                    stored = self.assert_failure_recorded(
                        second, TerminationReason.FAILED_FAST, run_token=1
                    )
                    self.assertNotIn(first.report.execution_id, json.dumps(stored))

    def test_a_recorded_failure_replaces_an_earlier_success(self):
        # The plan document keeps one result, the last finished one, whatever
        # its outcome. A failure of a later request takes the place of an
        # earlier success.
        written = {}

        def write(ctx):
            written[ctx.step_id] = dict(ctx.required_outputs)
            write_outputs(ctx)

        self.steps.behaviors.update(a=write, b=write)
        self.save(producing_chain())
        success = self.execute()
        self.assertTrue(success.succeeded, success.message)
        self.assert_recorded(success)
        # The second step has to run again, and this time it fails.
        for path in written["b"].values():
            path.unlink()
        self.steps.behaviors["b"] = fail_after_writing_nothing
        self.request_rerun()
        del self.steps.calls[:]

        failure = self.execute()

        self.assertEqual(failure.status, ExecutionStatus.FINALIZED, failure.message)
        report = failure.report
        self.assertEqual(
            report.step_outcomes, {"a": StepOutcome.REUSED, "b": StepOutcome.FAILED}
        )
        self.assertEqual(report.unreached_step_ids, ["c"])
        self.assertEqual(self.steps.calls, ["b"])
        stored = self.assert_failure_recorded(
            failure, TerminationReason.FAILED_FAST, run_token=1
        )
        self.assertNotIn(success.report.execution_id, json.dumps(stored))

    # ----- a newer request, raised while the attempt runs -----

    def test_a_newer_request_raised_during_a_failing_attempt_stays_open(self):
        first_gate, second_gate = Gate(), Gate()
        attempts = []

        def a(ctx):
            attempts.append(ctx.run_id)
            if len(attempts) == 1:
                first_gate.pass_through()
                raise RuntimeError("boom")
            second_gate.pass_through()

        self.steps.behaviors["a"] = a
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await first_gate.reached()
            await asyncio.to_thread(self.request_rerun)
            raised = await asyncio.to_thread(self.stored)
            newer = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            first_gate.release()
            await second_gate.reached()
            # The second attempt runs; nothing of it is recorded yet.
            held = await asyncio.to_thread(self.stored)
            second_gate.release()
            return await first, await newer, raised, held

        first, newer, raised, held = run_bounded(scenario())

        # Token 0's failure was recorded once: one write since the token was
        # raised, which holds the failure and leaves the newer request open.
        self.assertEqual(self.write_count(held), self.write_count(raised) + 1)
        self.assertEqual((held["run_token"], held["executed_run_token"]), (1, 0))
        record = held["last_finalized_execution"]
        self.assertEqual(
            {
                key: record[key]
                for key in (
                    "execution_id",
                    "run_token",
                    "outcome",
                    "termination_reason",
                )
            },
            {
                "execution_id": first.report.execution_id,
                "run_token": 0,
                "outcome": "failed",
                "termination_reason": "failed_fast",
            },
        )
        self.assertTrue(is_eligible(held))
        self.assertEqual(first.status, ExecutionStatus.FINALIZED, first.message)
        # The coordinator then admitted the newer request, and recorded it.
        self.assertEqual(newer.status, ExecutionStatus.FINALIZED, newer.message)
        self.assertEqual(newer.report.run_token, 1)
        self.assertEqual(
            self.journal,
            ["read", "attempt:0", "finalize:0", "read", "attempt:1", "finalize:1"],
        )
        self.assertEqual(len(self.store.finalizations), 2)
        self.assert_recorded(newer, run_token=1)

    # ----- endings that finish nothing -----

    def test_a_cancelled_attempt_finishes_nothing_under_either_policy(self):
        # Interrupted between two steps, the attempt did not end on the plan's
        # own terms: its request stays open whatever the policy.
        for policy in POLICIES:
            plan_id = f"{PLAN_ID}_{policy}"
            with self.subTest(policy=policy):
                gate = self.steps.block("a")
                before = self.save(chain_plan(policy, plan_id=plan_id))
                finalizations = self.store.calls["finalize"]

                async def scenario(plan_id=plan_id, gate=gate):
                    running = self.coordinator.submit(plan_id, DAEMON_CLAIM)
                    await gate.reached()
                    self.coordinator.request_cancellation(plan_id)
                    gate.release()
                    return await running

                result = run_bounded(scenario())

                self.assertEqual(result.status, ExecutionStatus.CANCELLED)
                report = result.report
                self.assertEqual(report.termination_reason, TerminationReason.CANCELLED)
                self.assertEqual(report.outcome, ExecutionOutcome.FAILED)
                self.assertEqual(report.unreached_step_ids, ["b"])
                self.assertEqual(self.store.calls["finalize"], finalizations)
                after = self.stored(plan_id)
                self.assertEqual(
                    (after["run_token"], after["executed_run_token"]),
                    (before["run_token"], before["executed_run_token"]),
                )
                self.assertNotIn("last_finalized_execution", after)
                self.assertTrue(is_eligible(after))
        self.assertNotIn("b", self.steps.calls)

    def test_an_aborted_attempt_finishes_nothing_under_either_policy(self):
        # An infrastructure failure in the second step aborts the attempt
        # after the first step succeeded. The attempt did not end on the
        # plan's own terms: whatever the policy, its request stays open and
        # the stored plan is as it was.
        def abort(ctx):
            raise OrchestrationError("the work root is unwritable")

        self.steps.behaviors["b"] = abort
        for policy in POLICIES:
            with self.subTest(policy=policy):
                plan = chain_plan(policy, plan_id=f"{PLAN_ID}_{policy}")
                before = self.save(plan)
                finalizations = self.store.calls["finalize"]

                result = self.execute(plan.plan_id)

                self.assertEqual(result.status, ExecutionStatus.UNFINISHED)
                report = result.report
                self.assertEqual(
                    report.termination_reason, TerminationReason.ORCHESTRATION_ERROR
                )
                self.assertEqual(report.outcome, ExecutionOutcome.FAILED)
                self.assertEqual(report.step_outcomes["a"], StepOutcome.SUCCEEDED)
                self.assertEqual(self.store.calls["finalize"], finalizations)
                after = self.stored(plan.plan_id)
                self.assertEqual(
                    (after["run_token"], after["executed_run_token"]),
                    (before["run_token"], before["executed_run_token"]),
                )
                self.assertNotIn("last_finalized_execution", after)
                self.assertTrue(is_eligible(after))
        self.assertEqual(self.steps.calls, ["a", "b", "a", "b"])

    # ----- a result whose recording cannot be confirmed -----

    def pending_failure(self, *, landed):
        """Fail a fail_fast attempt whose recording is never confirmed.

        All three tries raise a retryable store error. With landed, the last
        one writes the result first, and its acknowledgement is lost.

        Returns:
            ExecutionResult: The FINALIZATION_PENDING result.
        """
        self.steps.fail("a", RuntimeError("boom"))
        self.save()
        if landed:
            self.store.fail_finalize(RETRYABLE, RETRYABLE)
            self.store.commit_then_fail_finalize(RETRYABLE)
        else:
            self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE)
        result = self.execute()
        self.assertEqual(
            result.status, ExecutionStatus.FINALIZATION_PENDING, result.message
        )
        self.assertEqual(self.store.calls["finalize"], 3)
        pending = self.coordinator.pending_finalization(PLAN_ID)
        assert pending is not None, "no pending finalization"
        self.assertEqual(pending.execution_id, result.report.execution_id)
        return result

    def after_a_restart(self):
        """Hand the plan to a new coordinator over the same store and engine.

        That is what a restart is: the pending result, held in the old
        coordinator's memory only, is gone, and the store is as it was.

        Returns:
            ExecutionResult: How the new coordinator resolved the request.
        """
        restarted = PlanExecutionCoordinator(
            engine=self.engine, plan_store=self.store, sleep=self.record_delay
        )
        return run_bounded(restarted.execute(PLAN_ID, DAEMON_CLAIM))

    def test_an_unconfirmed_result_never_written_is_run_again_after_a_restart(self):
        pending = self.pending_failure(landed=False)
        self.assert_unconsumed()
        self.assertTrue(is_eligible(self.stored()))

        result = self.after_a_restart()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        first, second = self.engine.contexts
        self.assertEqual(first.execution_id, pending.report.execution_id)
        self.assertEqual((first.run_token, second.run_token), (0, 0))
        self.assertEqual(result.report.execution_id, second.execution_id)
        self.assert_failure_recorded(result, TerminationReason.FAILED_FAST)

    def test_an_unconfirmed_result_already_written_runs_nothing_after_a_restart(self):
        pending = self.pending_failure(landed=True)
        self.assert_failure_recorded(pending, TerminationReason.FAILED_FAST)

        result = self.after_a_restart()

        self.assertEqual(result.status, ExecutionStatus.NOT_ELIGIBLE, result.message)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 3)
        self.assert_failure_recorded(pending, TerminationReason.FAILED_FAST)

    def test_a_newer_token_runs_after_a_restart_if_the_result_was_not_written(self):
        self.pending_failure(landed=False)
        self.request_rerun()

        result = self.after_a_restart()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertEqual(
            [context.run_token for context in self.engine.contexts], [0, 1]
        )
        self.assert_failure_recorded(result, TerminationReason.FAILED_FAST, run_token=1)

    def test_a_newer_token_runs_after_a_restart_if_the_result_was_written(self):
        pending = self.pending_failure(landed=True)
        self.request_rerun()
        behind = self.stored()
        self.assertEqual((behind["run_token"], behind["executed_run_token"]), (1, 0))
        self.assertEqual(
            behind["last_finalized_execution"]["execution_id"],
            pending.report.execution_id,
        )
        self.assertTrue(is_eligible(behind))

        result = self.after_a_restart()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertEqual(
            [context.run_token for context in self.engine.contexts], [0, 1]
        )
        self.assert_failure_recorded(result, TerminationReason.FAILED_FAST, run_token=1)

    # ----- a result refused for good -----

    def test_a_failure_of_a_plan_planned_again_meanwhile_is_not_recorded(self):
        # Planning again replaces the plan with a new generation, whatever the
        # old request's state. The old generation's result is refused for
        # good; the new one waits for its own approval.
        regenerated = make_plan(spec("a", sample="regenerated"), spec("b", "a"))

        def plan_again_then_fail(ctx):
            self.backend.plans.save_plan(
                regenerated, REALM, dict(SCOPE), auto_run=False
            )
            raise RuntimeError("boom")

        self.steps.behaviors["a"] = plan_again_then_fail
        planned = self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.SUPERSEDED, result.message)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.FAILED_FAST
        )
        self.assertEqual(
            result.finalization.reason, SupersessionReason.GENERATION_CHANGED
        )
        self.assertEqual(self.store.calls["finalize"], 1)
        self.assertEqual(self.delays, [])
        self.assertIsNone(self.coordinator.pending_finalization(PLAN_ID))
        stored = self.stored()
        self.assertNotEqual(stored["plan_generation"], planned["plan_generation"])
        self.assertNotIn("last_finalized_execution", stored)
        self.assertEqual(stored["executed_run_token"], -1)
        self.assertEqual(stored["status"], "draft")
        self.assertFalse(is_eligible(stored))

        # Handed over again, it runs nothing: it is not approved.
        self.assertEqual(self.execute().status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(len(self.engine.contexts), 1)

        # Once approved, the new generation runs as its own request.
        del self.steps.behaviors["a"]
        self.update(status="approved")
        approved = self.execute()

        self.assertTrue(approved.succeeded, approved.message)
        self.assertEqual(approved.report.plan_generation, stored["plan_generation"])
        self.assertEqual(self.steps.params["a"], {"sample": "regenerated"})
        self.assert_recorded(approved)


class TestFinishedFailureSQLite(FinishedFailureScenarios, ExecutionTestCase):
    """A finished fail_fast failure, against the SQLite plan store."""


class TestFinishedFailureCouch(FinishedFailureScenarios, ExecutionTestCase):
    """A finished fail_fast failure, against the CouchDB plan store."""

    backend_type = CouchBackend


class NoRerunScenarios:
    """A recorded failure starts nothing until a new request is made.

    Mixed into one ``ControlTestCase`` per plan-store backend, so that the
    daemon's PlanWatcher can evaluate the stored document as a change.
    """

    def test_handing_a_failed_plan_over_again_starts_nothing(self):
        gate = Gate()

        def fail_at_gate(ctx):
            gate.pass_through()
            raise RuntimeError("boom")

        self.steps.behaviors["a"] = fail_at_gate
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            meanwhile = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            gate.release()
            return await first, await meanwhile

        first, meanwhile = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.FINALIZED, first.message)
        # Rechecked from a fresh read once the failure was recorded: the
        # request it asked for is finished.
        self.assertEqual(meanwhile.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(self.journal, ["read", "attempt:0", "finalize:0", "read"])

        again = self.execute()

        self.assertEqual(again.status, ExecutionStatus.NOT_ELIGIBLE, again.message)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assert_failure_recorded(first, TerminationReason.FAILED_FAST)

    def test_changing_a_failed_plan_without_a_new_request_starts_nothing(self):
        self.steps.fail("a", RuntimeError("boom"))
        self.save()
        failed = self.execute()
        self.assertEqual(failed.status, ExecutionStatus.FINALIZED, failed.message)

        for change, fields in (
            ("an extension field written", {"x_ops_ticket": "OPS-1234"}),
            (
                "the approval written again",
                {
                    "status": "approved",
                    "approved_at": "2026-12-01T12:00:00Z",
                    "approved_by": "alice",
                    "updated_at": "2026-12-01T12:00:00Z",
                },
            ),
        ):
            with self.subTest(change):
                self.update(**fields)
                self.assertEqual(self.stored()["run_token"], 0)

                with self.nothing_changes(PLAN_ID):
                    handed_over = self.observe()

                self.assertEqual(handed_over, [])
        self.assertEqual(len(self.engine.contexts), 1)
        self.assert_failure_recorded(failed, TerminationReason.FAILED_FAST)


class TestNoRerunSQLite(NoRerunScenarios, ControlTestCase):
    """No rerun without a new request, against the SQLite plan store."""


class TestNoRerunCouch(NoRerunScenarios, ControlTestCase):
    """No rerun without a new request, against the CouchDB plan store."""

    backend_type = CouchBackend


class TestAdmission(ExecutionTestCase):
    """Everything about a request is captured from one current snapshot."""

    def test_current_version_is_executed_with_its_own_generation(self):
        stale = self.save(make_plan(spec("a", sample="old")))
        # Regenerated after whatever prompted this execution was observed.
        current = self.save(make_plan(spec("a", sample="new")))
        self.assertNotEqual(stale["plan_generation"], current["plan_generation"])

        result = self.execute()

        self.assertEqual(self.steps.params["a"], {"sample": "new"})
        self.assertEqual(result.report.plan_generation, current["plan_generation"])
        self.assert_recorded(result)

    def test_unapproved_plan_is_not_executed(self):
        self.save(auto_run=False)

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(self.engine.contexts, [])

    def test_served_request_is_not_executed_again(self):
        self.save()
        self.assertEqual(self.execute().status, ExecutionStatus.FINALIZED)

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(len(self.engine.contexts), 1)

    def test_plan_under_another_authority_or_owner_is_not_executed(self):
        self.save(authority="run_once", owner="run_once:session-a")

        for claim in (
            DAEMON_CLAIM,
            ExecutionClaim(authority="run_once", owner="run_once:session-b"),
        ):
            with self.subTest(claim=claim):
                result = self.execute(claim=claim)
                self.assertEqual(result.status, ExecutionStatus.NOT_AUTHORIZED)
        self.assertEqual(self.engine.contexts, [])

        owned = self.execute(
            claim=ExecutionClaim(authority="run_once", owner="run_once:session-a")
        )
        self.assertEqual(owned.status, ExecutionStatus.FINALIZED)
        self.assertEqual(self.engine.contexts[0].execution_owner, "run_once:session-a")

    def test_missing_plan_is_not_found(self):
        result = self.execute("pln_missing")

        self.assertEqual(result.status, ExecutionStatus.NOT_FOUND)
        self.assertEqual(self.engine.contexts, [])

    def test_document_without_an_executable_plan_is_not_executed(self):
        # A document under one ID embedding another plan would be finalized
        # into the embedded plan's document.
        misfiled = build_plan_document(chain_plan(), REALM, dict(SCOPE), auto_run=True)
        misfiled["_id"] = "pln_misfiled"
        planless = build_plan_document(chain_plan(), REALM, dict(SCOPE), auto_run=True)
        planless["_id"] = "pln_planless"
        planless["plan"] = {}
        for doc in (misfiled, planless):
            self.backend.raw_put(doc)
            with self.subTest(doc_id=doc["_id"]):
                result = self.execute(doc["_id"])
                self.assertEqual(result.status, ExecutionStatus.INVALID_DOCUMENT)
                self.assertTrue(is_eligible(self.stored(doc["_id"])))
        self.assertEqual(self.engine.contexts, [])

    def test_failed_admission_read_leaves_the_plan_eligible(self):
        self.save()

        def fail(doc_id):
            raise PlanStoreError("database is locked", retryable=True)

        self.store.read_actions.append(fail)

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.ADMISSION_FAILED)
        self.assertEqual(self.engine.contexts, [])
        self.assert_unconsumed()

    def test_claim_rejects_an_unknown_authority(self):
        with self.assertRaises(ValueError):
            ExecutionClaim(authority="cron")


class TestExclusion(ExecutionTestCase):
    """One attempt per plan in flight; requests arriving meanwhile are kept."""

    def test_duplicate_requests_run_once_and_the_second_is_rechecked_after(self):
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            second = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            return await first, await second

        first, second = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.FINALIZED)
        # Rechecked from a fresh read once the first was recorded: not lost,
        # and not run a second time.
        self.assertEqual(second.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(self.journal, ["read", "attempt:0", "finalize:0", "read"])
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))

    def test_newer_request_arriving_during_an_attempt_runs_after_it(self):
        gate = self.steps.block("a")
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            await asyncio.to_thread(self.request_rerun)
            second = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            gate.release()
            return await first, await second

        first, second = run_bounded(scenario())

        self.assertEqual(first.report.run_token, 0)
        self.assertEqual(second.status, ExecutionStatus.FINALIZED)
        self.assertEqual(second.report.run_token, 1)
        self.assertEqual(
            self.journal,
            ["read", "attempt:0", "finalize:0", "read", "attempt:1", "finalize:1"],
        )
        self.assertEqual(self.steps.max_running, 1)
        self.assert_recorded(second, run_token=1)

    def test_distinct_plans_are_not_serialized(self):
        gate = self.steps.block("a")
        self.save()
        self.save(make_plan(spec("x"), plan_id="pln_other"))

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            # Completes while the first plan is still executing.
            other = await self.coordinator.execute("pln_other", DAEMON_CLAIM)
            self.assertTrue(self.coordinator.is_in_flight(PLAN_ID))
            gate.release()
            return await first, other

        first, other = run_bounded(scenario())

        self.assertTrue(first.succeeded)
        self.assertTrue(other.succeeded)

    def test_plan_stays_excluded_until_its_result_is_recorded(self):
        self.save()
        paused = self.store.pause_finalize()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await paused.reached()
            # The worker is done; the result is not yet recorded.
            self.assertTrue(self.coordinator.is_in_flight(PLAN_ID))
            second = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            self.assertEqual(len(self.engine.contexts), 1)
            paused.release()
            return await first, await second

        first, second = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.FINALIZED)
        self.assertEqual(second.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertEqual(len(self.engine.contexts), 1)

    def test_duplicate_of_an_unfinished_attempt_is_not_run_again(self):
        # The duplicate arrived while the attempt was running, so it asks for
        # the very request that attempt ran. Running it again would retry a
        # failure nobody asked to retry; a later request still retries it.
        # An infrastructure failure leaves the request unfinished: the engine
        # never takes it for the step's own failure.
        gate = Gate()

        def fail_at_gate(ctx):
            gate.pass_through()
            raise OrchestrationError("the work root is unwritable")

        self.steps.behaviors["a"] = fail_at_gate
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            duplicate = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            gate.release()
            return await first, await duplicate

        first, duplicate = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.UNFINISHED)
        self.assertEqual(
            first.report.termination_reason, TerminationReason.ORCHESTRATION_ERROR
        )
        self.assertEqual(duplicate.status, ExecutionStatus.DUPLICATE)
        self.assertEqual(self.journal, ["read", "attempt:0", "read"])
        self.assert_unconsumed()
        self.assertEqual(self.execute().status, ExecutionStatus.UNFINISHED)
        self.assertEqual(len(self.engine.contexts), 2)

    def test_newer_request_after_an_unfinished_attempt_still_runs(self):
        gate = Gate()
        attempts = []

        def fail_first_attempt_at_gate(ctx):
            attempts.append(ctx.run_id)
            if len(attempts) == 1:
                gate.pass_through()
                raise OrchestrationError("the work root is unwritable")

        self.steps.behaviors["a"] = fail_first_attempt_at_gate
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            await asyncio.to_thread(self.request_rerun)
            newer = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            gate.release()
            return await first, await newer

        first, newer = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.UNFINISHED)
        self.assertEqual(
            first.report.termination_reason, TerminationReason.ORCHESTRATION_ERROR
        )
        self.assertTrue(newer.succeeded)
        self.assertEqual(newer.report.run_token, 1)
        self.assert_recorded(newer, run_token=1)


class TestCancellation(ExecutionTestCase):
    """Cancellation stops new steps; it never abandons a worker or a result."""

    def test_cancelled_caller_keeps_the_plan_excluded_until_the_worker_ends(self):
        # An interrupted attempt is not a finished request under either policy;
        # under continue_independent it must not pass for a drained failure.
        for policy in POLICIES:
            plan_id = f"{PLAN_ID}_{policy}"
            with self.subTest(policy=policy):
                gate = self.steps.block("a")
                self.save(chain_plan(policy, plan_id=plan_id))
                del self.steps.calls[:]

                async def scenario():
                    caller = asyncio.create_task(
                        self.coordinator.execute(plan_id, DAEMON_CLAIM)
                    )
                    await gate.reached()
                    caller.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await caller
                    # Step a is still running, so the plan must stay excluded.
                    self.assertTrue(self.coordinator.is_in_flight(plan_id))
                    duplicate = self.coordinator.submit(plan_id, DAEMON_CLAIM)
                    self.assertEqual(len(self.engine.contexts), 1)
                    self.assertTrue(self.engine.contexts[0].cancellation_requested)
                    gate.release()
                    return await duplicate

                duplicate = run_bounded(scenario())

                self.assertEqual(duplicate.status, ExecutionStatus.CANCELLED)
                self.assertEqual(self.steps.calls, ["a"])  # b never began
                context = self.engine.contexts.pop()
                self.assertEqual(
                    context.report.termination_reason, TerminationReason.CANCELLED
                )
                self.assertEqual(context.report.unreached_step_ids, ["b"])
                self.assertFalse(self.coordinator.is_in_flight(plan_id))
                self.assert_unconsumed(plan_id)
                self.assertTrue(is_eligible(self.stored(plan_id)))
        self.assertEqual(self.store.calls["finalize"], 0)

    def test_shutdown_cancelling_the_coordination_waits_for_the_worker(self):
        # asyncio.run cancels every task still pending when its main coroutine
        # returns - the coordination task included.
        gate = self.steps.block("a")
        self.save()
        submitted = []

        def release_once_cancellation_is_requested():
            if gate.entered.wait(WAIT):
                self.engine.contexts[0].cancel_event.wait(WAIT)
            gate.release()

        releaser = threading.Thread(target=release_once_cancellation_is_requested)
        releaser.start()

        async def main():
            submitted.append(self.coordinator.submit(PLAN_ID, DAEMON_CLAIM))
            await gate.reached()

        run_bounded(main())
        releaser.join(WAIT)

        result = submitted[0].result()
        self.assertEqual(result.status, ExecutionStatus.CANCELLED)
        self.assertTrue(self.engine.contexts[0].cancellation_requested)
        self.assertEqual(self.steps.calls, ["a"])
        self.assertEqual(self.steps.running, 0)
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))
        self.assert_unconsumed()

    def test_cancellation_before_the_attempt_starts_runs_nothing(self):
        self.save()
        paused = self.store.pause_read()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await paused.reached()
            self.coordinator.request_cancellation(PLAN_ID)
            paused.release()
            return await first

        result = run_bounded(scenario())

        self.assertEqual(result.status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.engine.contexts, [])
        self.assert_unconsumed()

    def test_drained_result_is_recorded_after_its_caller_is_cancelled(self):
        self.save()
        paused = self.store.pause_finalize()

        async def scenario():
            caller = asyncio.create_task(
                self.coordinator.execute(PLAN_ID, DAEMON_CLAIM)
            )
            await paused.reached()
            caller.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await caller
            duplicate = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            self.assertTrue(self.coordinator.is_in_flight(PLAN_ID))
            paused.release()
            return await duplicate

        run_bounded(scenario())

        self.assertEqual(len(self.engine.contexts), 1)
        record = self.stored()["last_finalized_execution"]
        self.assertEqual(record["execution_id"], self.engine.contexts[0].execution_id)
        self.assertEqual(self.stored()["executed_run_token"], 0)

    def test_drained_result_is_retained_after_its_caller_is_cancelled(self):
        self.save()
        paused = self.store.pause_finalize(RETRYABLE)
        self.store.fail_finalize(RETRYABLE, RETRYABLE)

        async def scenario():
            caller = asyncio.create_task(
                self.coordinator.execute(PLAN_ID, DAEMON_CLAIM)
            )
            await paused.reached()
            caller.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await caller
            duplicate = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            paused.release()
            return await duplicate

        run_bounded(scenario())

        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 3)
        pending = self.coordinator.pending_finalization(PLAN_ID)
        self.assertEqual(pending.execution_id, self.engine.contexts[0].execution_id)
        self.assert_unconsumed()

    def test_shutdown_during_a_finalization_backoff_still_records_the_result(self):
        self.save()
        self.store.fail_finalize(RETRYABLE)
        backing_off = threading.Event()

        async def stalled(delay: float) -> None:
            self.delays.append(delay)
            backing_off.set()
            await asyncio.get_running_loop().create_future()  # never completes

        coordinator = PlanExecutionCoordinator(
            engine=self.engine, plan_store=self.store, sleep=stalled
        )
        submitted = []

        async def main():
            submitted.append(coordinator.submit(PLAN_ID, DAEMON_CLAIM))
            await asyncio.to_thread(backing_off.wait, WAIT)

        run_bounded(main())

        result = submitted[0].result()
        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(self.delays, [0.5])
        self.assertEqual(self.store.calls["finalize"], 2)
        self.assert_recorded(result)

    def test_step_raising_cancelled_error_neither_stalls_nor_holds_the_plan(self):
        # A step's own asyncio.CancelledError, say from asynchronous subwork it
        # ran and cancelled, ends that attempt as cancelled. It is not a
        # cancellation of the coordination: nothing else may stop because of
        # it, least of all the event loop every other plan runs on.
        self.steps.fail("a", asyncio.CancelledError("subwork was cancelled"))
        self.save()
        self.save(make_plan(spec("x"), plan_id="pln_other"))

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            other = self.coordinator.submit("pln_other", DAEMON_CLAIM)
            return await first, await other

        first, other = run_bounded(scenario(), limit=WAIT)

        self.assertEqual(first.status, ExecutionStatus.CANCELLED)
        self.assertEqual(first.report.termination_reason, TerminationReason.CANCELLED)
        self.assertTrue(other.succeeded)
        context = next(c for c in self.engine.contexts if c.plan_id == PLAN_ID)
        self.assertFalse(context.cancellation_requested)
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))
        self.assert_unconsumed()

    def test_coordination_cancelled_before_it_starts_releases_the_plan(self):
        # Anything that cancels the coordination task before its first step,
        # such as an explicit cancel right after submission, skips its body
        # and with it the cleanup that body would do.
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            duplicate = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            coordination = next(
                task
                for task in asyncio.all_tasks()
                if task.get_name() == f"plan-execution:{PLAN_ID}"
            )
            coordination.cancel()
            await self.coordinator.drain()
            self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))
            return await first, await duplicate

        first, duplicate = run_bounded(scenario(), limit=WAIT)

        self.assertEqual(first.status, ExecutionStatus.CANCELLED)
        self.assertEqual(duplicate.status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.journal, [])
        self.assert_unconsumed()
        # The plan is free again: a later request runs normally.
        self.assertTrue(self.execute().succeeded)


class TestFinalizationRetries(ExecutionTestCase):
    """Bounded finalization: retry what can succeed, keep what cannot."""

    def test_lost_race_is_retried_after_the_first_backoff(self):
        self.save()
        self.store.conflict_finalize()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(self.store.calls["finalize"], 2)
        self.assertEqual(self.delays, [0.5])
        self.assert_recorded(result)

    def test_transient_failures_are_retried_and_success_is_reported_once(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE)

        with self.assertLogs(COORDINATOR_LOGGER, level=logging.INFO) as logs:
            result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(self.store.calls["finalize"], 3)
        self.assertEqual(self.delays, [0.5, 1.0])
        self.assert_recorded(result)
        successes = [line for line in logs.output if "execution succeeded" in line]
        self.assertEqual(len(successes), 1)

    def test_write_that_landed_before_a_failure_is_recognized_on_retry(self):
        self.save()
        self.store.commit_then_fail_finalize(RETRYABLE)

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(
            result.finalization.status, FinalizationStatus.ALREADY_COMMITTED
        )
        self.assertEqual(self.store.calls["finalize"], 2)
        self.assert_recorded(result)

    def test_supersession_is_not_retried(self):
        def regenerate(ctx):
            self.backend.plans.save_plan(
                make_plan(spec("a", sample="regenerated")),
                REALM,
                dict(SCOPE),
                auto_run=True,
            )

        self.steps.behaviors["a"] = regenerate
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.SUPERSEDED)
        self.assertEqual(
            result.finalization.reason, SupersessionReason.GENERATION_CHANGED
        )
        self.assertEqual(self.store.calls["finalize"], 1)
        self.assertEqual(self.delays, [])
        self.assertIsNone(self.coordinator.pending_finalization(PLAN_ID))
        # The regenerated plan is a new request, still waiting to run.
        self.assert_unconsumed()
        self.assertTrue(is_eligible(self.stored()))

    def test_non_retryable_failure_is_not_retried(self):
        self.save()
        self.store.fail_finalize(PlanStoreError("permission denied"))

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(self.store.calls["finalize"], 1)
        self.assertEqual(self.delays, [])
        self.assertIsNotNone(self.coordinator.pending_finalization(PLAN_ID))

    def test_exhausted_result_is_retained_and_the_plan_never_reexecuted(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE)

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(self.store.calls["finalize"], 3)
        self.assertEqual(self.delays, [0.5, 1.0])
        pending = self.coordinator.pending_finalization(PLAN_ID)
        self.assertEqual(pending.execution_id, result.report.execution_id)
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))
        # Still eligible in storage, yet a duplicate request neither runs the
        # plan nor starts another retry cycle.
        self.assertTrue(is_eligible(self.stored()))

        duplicate = self.execute()

        self.assertEqual(duplicate.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 3)
        self.assertEqual(self.delays, [0.5, 1.0])

    def test_pending_result_is_established_before_the_plan_is_released(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE)
        last_attempt = self.store.pause_finalize(RETRYABLE)

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await last_attempt.reached()
            duplicate = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            last_attempt.release()
            return await first, await duplicate

        first, duplicate = run_bounded(scenario())

        self.assertEqual(first.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(duplicate.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 3)

    def test_other_plans_progress_while_one_retries(self):
        self.save()
        self.save(make_plan(spec("x"), plan_id="pln_other"))
        self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE, plan_id=PLAN_ID)
        backing_off = threading.Event()

        async def scenario():
            resume = asyncio.Event()

            async def held_backoff(delay: float) -> None:
                self.delays.append(delay)
                backing_off.set()
                await resume.wait()

            coordinator = PlanExecutionCoordinator(
                engine=self.engine, plan_store=self.store, sleep=held_backoff
            )
            first = coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await asyncio.to_thread(backing_off.wait, WAIT)
            other = await coordinator.execute("pln_other", DAEMON_CLAIM)
            self.assertTrue(coordinator.is_in_flight(PLAN_ID))
            resume.set()
            return await first, other

        first, other = run_bounded(scenario())

        self.assertTrue(other.succeeded)
        self.assert_recorded(other)
        self.assertEqual(first.status, ExecutionStatus.FINALIZATION_PENDING)

    def test_newer_request_records_the_pending_result_before_running(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE)
        pending = self.execute()
        self.request_rerun()
        del self.journal[:]

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(result.report.run_token, 1)
        self.assertEqual(
            self.journal, ["read", "finalize:0", "read", "attempt:1", "finalize:1"]
        )
        old, new = self.store.finalizations
        self.assertEqual(old.status, FinalizationStatus.COMMITTED)
        self.assertIn(pending.report.execution_id, old.message)
        self.assertIsNone(self.coordinator.pending_finalization(PLAN_ID))
        self.assert_recorded(result, run_token=1)

    def test_newer_request_waits_while_the_pending_result_cannot_be_recorded(self):
        self.save()
        self.store.fail_finalize(*[RETRYABLE] * 9)
        pending = self.execute()
        self.request_rerun()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 6)
        self.assertEqual(
            self.coordinator.pending_finalization(PLAN_ID).execution_id,
            pending.report.execution_id,
        )
        self.assertEqual(self.stored()["run_token"], 1)
        self.assertEqual(self.stored()["executed_run_token"], -1)

        # Run token 1 has had its retry cycle; duplicates of it get none.
        for _ in range(3):
            duplicate = self.execute()
            self.assertEqual(duplicate.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(self.store.calls["finalize"], 6)
        self.assertEqual(len(self.engine.contexts), 1)

        # Only a newer request authorizes one more bounded cycle.
        self.request_rerun()
        self.assertEqual(self.execute().status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(self.store.calls["finalize"], 9)
        self.execute()
        self.assertEqual(self.store.calls["finalize"], 9)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(
            self.coordinator.pending_finalization(PLAN_ID).execution_id,
            pending.report.execution_id,
        )

    def test_regenerated_plan_settles_the_pending_result_without_writing(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE)
        self.execute()
        regenerated = self.save(make_plan(spec("a", sample="regenerated")))
        del self.journal[:]

        result = self.execute()

        self.assertEqual(self.journal, ["read", "read", "attempt:0", "finalize:0"])
        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(result.report.plan_generation, regenerated["plan_generation"])
        self.assertIsNone(self.coordinator.pending_finalization(PLAN_ID))

    def test_pending_result_found_recorded_is_settled_without_writing(self):
        self.save()
        self.store.fail_finalize(RETRYABLE, RETRYABLE)
        self.store.commit_then_fail_finalize(RETRYABLE)
        pending = self.execute()
        self.assertEqual(pending.status, ExecutionStatus.FINALIZATION_PENDING)

        result = self.execute()

        # The last failed call had landed after all: nothing left to record,
        # and the served request is not run again.
        self.assertEqual(result.status, ExecutionStatus.NOT_ELIGIBLE)
        self.assertIsNone(self.coordinator.pending_finalization(PLAN_ID))
        self.assertEqual(self.store.calls["finalize"], 3)
        self.assertEqual(len(self.engine.contexts), 1)
        self.assert_recorded(pending)


class TestSummaryLogLevel(ExecutionTestCase):
    """A resolved request is logged at the level its ending calls for.

    A continuation attempt that drains its graph and finishes failed is a
    normal, truthfully recorded ending, so its summary is a warning. A
    recorded first failure under ``fail_fast``, which stopped the plan before
    its work was done, and a recorded preflight rejection, under either
    policy, are errors. So are an orchestration failure and an unrecorded
    result, and how each request is resolved and recorded does not change.
    """

    def execute_logged(self) -> tuple[ExecutionResult, int]:
        """Execute the plan; return the result and its summary's log level."""
        with self.assertLogs(COORDINATOR_LOGGER, level=logging.DEBUG) as logs:
            result = self.execute()
        (summary,) = [r for r in logs.records if r.getMessage() == result.message]
        return result, summary.levelno

    def test_completed_failed_workflow_is_a_warning(self):
        self.steps.fail("lane1_demux", RuntimeError("bad sample sheet"))
        self.save(lanes_plan(CONTINUE))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.WARNING)
        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(result.report.termination_reason, TerminationReason.COMPLETED)
        self.assertEqual(result.report.outcome, ExecutionOutcome.FAILED)
        self.assertFalse(result.succeeded)
        self.assert_recorded(result)

    def test_successful_workflow_is_info(self):
        self.save(lanes_plan(CONTINUE))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.INFO)
        self.assertTrue(result.succeeded)

    def test_finalized_preflight_rejection_stays_an_error(self):
        # Its outcome is failed too, but the graph never ran.
        self.save(cyclic_plan(CONTINUE))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.ERROR)
        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.PREFLIGHT_REJECTED
        )
        self.assert_recorded(result)

    def test_recorded_fail_fast_failure_is_an_error(self):
        # It stopped the plan before its work was done: a person has to act.
        self.steps.fail("a", RuntimeError("boom"))
        self.save(chain_plan(FAIL_FAST))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.ERROR)
        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.FAILED_FAST
        )
        self.assert_failure_recorded(result, TerminationReason.FAILED_FAST)

    def test_recorded_fail_fast_preflight_rejection_is_an_error(self):
        self.save(cyclic_plan(FAIL_FAST))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.ERROR)
        self.assertEqual(result.status, ExecutionStatus.FINALIZED, result.message)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.PREFLIGHT_REJECTED
        )
        self.assert_failure_recorded(result, TerminationReason.PREFLIGHT_REJECTED)

    def test_orchestration_failure_stays_an_error(self):
        self.emitter.fail_on.add("step.started")
        self.save(lanes_plan(CONTINUE))

        result, level = self.execute_logged()

        self.assertEqual(level, logging.ERROR)
        self.assertEqual(result.status, ExecutionStatus.UNFINISHED)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.ORCHESTRATION_ERROR
        )
        self.assert_unconsumed()

    def test_pending_finalization_stays_an_error(self):
        # The same completed failed workflow, whose result cannot be recorded.
        self.steps.fail("lane1_demux", RuntimeError("bad sample sheet"))
        self.save(lanes_plan(CONTINUE))
        self.store.fail_finalize(RETRYABLE, RETRYABLE, RETRYABLE)

        result, level = self.execute_logged()

        self.assertEqual(level, logging.ERROR)
        self.assertEqual(result.status, ExecutionStatus.FINALIZATION_PENDING)
        self.assertEqual(result.report.termination_reason, TerminationReason.COMPLETED)
        self.assert_unconsumed()

    def test_finalized_result_without_an_adequate_report_is_not_downgraded(self):
        unfinished = AttemptContext.for_plan(chain_plan(), execution_id="x").report
        for report in (None, unfinished):
            with self.subTest(report=report):
                result = ExecutionResult(
                    PLAN_ID, ExecutionStatus.FINALIZED, "finalized", report=report
                )
                self.assertEqual(_log_level(result), logging.ERROR)


@dataclass(frozen=True)
class Ending:
    """How the tests of the resolving line produce one ending of an attempt.

    Attributes:
        plan: Builds the plan, given its ID.
        failing: The step that fails, if one does.
        held: The step that can be held at a gate before it acts; None for an
            ending that runs no step, whose first finalization call is held
            instead.
        reason: How the attempt ends.
        succeeds: Whether the attempt succeeds.
        level: The level of the line that resolves it once it is recorded.
    """

    plan: Callable[[str], Plan]
    failing: str | None
    held: str | None
    reason: TerminationReason
    succeeds: bool
    level: int


# Every ending that finishes its request.
ENDINGS = {
    "a success": Ending(
        lambda plan_id: chain_plan(FAIL_FAST, plan_id=plan_id),
        None,
        "a",
        TerminationReason.COMPLETED,
        True,
        logging.INFO,
    ),
    "a drained failure": Ending(
        lambda plan_id: lanes_plan(CONTINUE, plan_id=plan_id),
        "lane1_demux",
        "lane2_demux",
        TerminationReason.COMPLETED,
        False,
        logging.WARNING,
    ),
    "a first failure": Ending(
        lambda plan_id: chain_plan(FAIL_FAST, plan_id=plan_id),
        "a",
        "a",
        TerminationReason.FAILED_FAST,
        False,
        logging.ERROR,
    ),
    "a preflight rejection": Ending(
        lambda plan_id: cyclic_plan(FAIL_FAST, plan_id=plan_id),
        None,
        None,
        TerminationReason.PREFLIGHT_REJECTED,
        False,
        logging.ERROR,
    ),
}

# Every run token a line names, executed or requested.
TOKENS = re.compile(r"run_token[ =](-?\d+)")

# The resolving line's words once recording could not be confirmed.
NOT_CONFIRMED = (
    "finished, but recording its result could not be confirmed; keeping it "
    "pending, and not executing the plan again while it is pending"
)


def acting(gate: Gate | None, fails: bool) -> Callable[[StepContext], None]:
    """A step behavior: wait at gate, if given, then fail if fails."""

    def act(ctx: StepContext) -> None:
        if gate is not None:
            gate.pass_through()
        if fails:
            raise RuntimeError(f"step {ctx.step_id} found a bad input")

    return act


class ResolvingLineScenarios:
    """The line that resolves a finished request says what is known of its result.

    After an attempt that finished its request, the coordinator knows one of
    four things: the result is recorded and no newer request is open; it is
    recorded and a newer request is already open; recording could not be
    confirmed; recording was refused for good. Each has one wording,
    whatever the ending. A result refused over the plan's tokens has a line
    that says so; the refused call wrote nothing, but an earlier try may
    have, so that line says nothing about the document either. No line calls
    an unconfirmed result unrecorded, and none asks for a new run token
    because a write was not confirmed. Mixed into one ``ControlTestCase`` per
    plan-store backend.
    """

    def prepare(self, ending, plan_id, *, hold=False):
        """Save a plan that ends as ending; with hold, return a gate holding it.

        The gate holds a step before it acts or, for an ending that runs no
        step, the first finalization call before it reaches the store.

        Args:
            ending: The Ending to produce.
            plan_id: The plan's ID.
            hold: Whether to hold the attempt at a gate.

        Returns:
            Gate | None: The gate, with hold; None otherwise.
        """
        self.steps.behaviors.clear()
        self.save(ending.plan(plan_id))
        gate = Gate() if hold else None
        for step_id in {ending.failing, ending.held} - {None}:
            waits = gate if step_id == ending.held else None
            self.steps.behaviors[step_id] = acting(waits, step_id == ending.failing)
        if hold and ending.held is None:
            gate = self.store.pause_finalize()
        return gate

    def logged(self, run):
        """Run run under the coordinator's logger.

        Returns:
            tuple[ExecutionResult, logging.LogRecord, list[str]]: run's result,
            the record of the line that resolved it, and every message logged.
        """
        with self.assertLogs(COORDINATOR_LOGGER, level=logging.DEBUG) as logs:
            result = run()
        (line,) = [r for r in logs.records if r.getMessage() == result.message]
        return result, line, [r.getMessage() for r in logs.records]

    # ----- recorded -----

    def test_a_result_recorded_for_the_open_request_says_so(self):
        for index, (name, ending) in enumerate(ENDINGS.items()):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(name):
                self.prepare(ending, plan_id)

                result, line, _ = self.logged(
                    lambda plan_id=plan_id: self.execute(plan_id)
                )

                self.assertEqual(
                    result.status, ExecutionStatus.FINALIZED, result.message
                )
                report = result.report
                self.assertEqual(report.termination_reason, ending.reason)
                self.assertEqual(line.levelno, ending.level)
                message = line.getMessage()
                self.assertIn(
                    f"execution '{report.execution_id}' (outcome={report.outcome.value}, "
                    f"termination={ending.reason.value}, ",
                    message,
                )
                self.assertIn("; recorded executed_run_token=0", message)
                self.assertEqual(TOKENS.findall(message), ["0"])
                self.assertEqual(
                    message.endswith("; the plan runs again only on a new run request"),
                    not ending.succeeds,
                )
                self.assertNotIn("already requested", message)
                self.assertEqual(result.finalization.stored_run_token, 0)

    def test_a_result_recorded_behind_a_newer_request_names_it_as_open(self):
        # The run token is raised after the attempt was admitted and before
        # its result is recorded. The older request's result is recorded
        # behind it, and the line names the newer one as already open: it
        # asks for nothing, and does not say that the newer one runs.
        for index, (name, ending) in enumerate(ENDINGS.items()):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(name):
                gate = self.prepare(ending, plan_id, hold=True)

                async def scenario(plan_id=plan_id, gate=gate):
                    running = self.coordinator.submit(plan_id, DAEMON_CLAIM)
                    await gate.reached()
                    await asyncio.to_thread(self.request_rerun, plan_id)
                    gate.release()
                    return await running

                result, line, _ = self.logged(
                    lambda scenario=scenario: run_bounded(scenario())
                )

                self.assertEqual(
                    result.status, ExecutionStatus.FINALIZED, result.message
                )
                self.assertEqual(result.report.termination_reason, ending.reason)
                self.assertEqual(result.succeeded, ending.succeeds)
                self.assertEqual(line.levelno, ending.level)
                message = line.getMessage()
                self.assertTrue(message.startswith("✓ " if ending.succeeds else "✗ "))
                self.assertTrue(
                    message.endswith(
                        "; recorded executed_run_token=0; run_token 1 is already "
                        "requested and still open"
                    ),
                    message,
                )
                self.assertNotIn("new run request", message)
                self.assertEqual(TOKENS.findall(message), ["0", "1"])
                self.assertEqual(result.finalization.stored_run_token, 1)
                stored = self.stored(plan_id)
                self.assertEqual(
                    (stored["run_token"], stored["executed_run_token"]), (1, 0)
                )
                self.assertTrue(is_eligible(stored))

    # ----- kept pending -----

    def test_a_result_whose_recording_is_not_confirmed_says_so(self):
        # A store error on the last try does not show that the write is
        # absent, so the line says only that recording was not confirmed.
        failures = {
            "three retryable errors": (RETRYABLE, RETRYABLE, RETRYABLE),
            "a non-retryable error": (PlanStoreError("permission denied"),),
        }
        cases = [
            (name, ending, failure, errors)
            for name, ending in ENDINGS.items()
            for failure, errors in failures.items()
        ]
        for index, (name, ending, failure, errors) in enumerate(cases):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(ending=name, failure=failure):
                self.prepare(ending, plan_id)
                self.store.fail_finalize(*errors, plan_id=plan_id)

                result, line, _ = self.logged(
                    lambda plan_id=plan_id: self.execute(plan_id)
                )

                self.assertEqual(
                    result.status, ExecutionStatus.FINALIZATION_PENDING, result.message
                )
                self.assertEqual(result.report.termination_reason, ending.reason)
                self.assertIsNone(result.finalization)
                self.assertEqual(line.levelno, logging.ERROR)
                message = line.getMessage()
                self.assertTrue(message.endswith(NOT_CONFIRMED), message)
                self.assertNotIn("could not be recorded", message)
                self.assertNotIn("not recorded", message)
                pending = self.coordinator.pending_finalization(plan_id)
                assert pending is not None, "no pending finalization"
                self.assertEqual(pending.execution_id, result.report.execution_id)
                self.assertNotIn("last_finalized_execution", self.stored(plan_id))

    def test_a_result_refused_over_the_tokens_says_so(self):
        # The finalizer refused before writing. The line says that recording
        # was refused over the tokens and gives the refusal; the refused call
        # shows nothing about an earlier try, so the line says nothing about
        # the document.
        self.steps.fail("b", RuntimeError("bad sample sheet"))
        self.save()
        self.update(run_token=5)

        result, line, _ = self.logged(
            lambda: self.finish_after(lambda: self.update(run_token=4))
        )

        self.assert_pending(result, run_token=5)
        self.assertEqual(
            result.report.termination_reason, TerminationReason.FAILED_FAST
        )
        final = result.finalization
        self.assertEqual(final.status, FinalizationStatus.INVALID_CONTROL_STATE)
        self.assertEqual(line.levelno, logging.ERROR)
        self.assertEqual(
            line.getMessage(),
            f"Plan '{PLAN_ID}' {_describe_attempt(result.report)} finished, but "
            "recording its result was refused over the plan's tokens "
            f"({final.message}); keeping it pending, and not executing the plan "
            "again while it is pending",
        )

    def test_a_refusal_after_a_landed_write_does_not_call_the_result_unrecorded(
        self,
    ):
        # The first try writes the result and loses its acknowledgement. Then
        # another writer breaks the tokens, and the second try is refused,
        # because the finalizer checks the tokens before it looks for the
        # result. The document holds the result, so neither the resolving line
        # nor the line of the next handover, which is refused again without a
        # write, may say that it does not.
        self.steps.fail("a", RuntimeError("bad sample sheet"))
        self.save()

        def write_then_break_the_tokens(request):
            self.store.inner.finalize_execution(request)
            self.update(run_token="0")
            raise RETRYABLE

        self.store.finalize_actions.append((None, write_then_break_the_tokens))

        result, line, messages = self.logged(self.execute)

        self.assert_pending(result, run_token=0)
        final = result.finalization
        self.assertEqual(final.status, FinalizationStatus.INVALID_CONTROL_STATE)
        self.assertEqual(self.store.calls["finalize"], 2)
        self.assertEqual(line.levelno, logging.ERROR)
        self.assertEqual(
            line.getMessage(),
            f"Plan '{PLAN_ID}' {_describe_attempt(result.report)} finished, but "
            "recording its result was refused over the plan's tokens "
            f"({final.message}); keeping it pending, and not executing the plan "
            "again while it is pending",
        )
        execution_id = result.report.execution_id
        pending = self.coordinator.pending_finalization(PLAN_ID)
        assert pending is not None, "no pending finalization"
        self.assertEqual(pending.execution_id, execution_id)
        stored = self.raw()
        self.assertEqual(stored["executed_run_token"], 0)
        self.assertEqual(
            stored["last_finalized_execution"]["execution_id"], execution_id
        )

        again, again_line, again_messages = self.logged(self.execute)

        self.assertEqual(
            again.status, ExecutionStatus.FINALIZATION_PENDING, again.message
        )
        self.assertEqual(again_line.levelno, logging.ERROR)
        self.assertIn(
            f"has a pending finalization of execution '{execution_id}' (run_token "
            "0); recording it is refused over the plan's tokens (",
            again.message,
        )
        self.assertTrue(
            again.message.endswith("; not executing the plan while it is pending"),
            again.message,
        )
        self.assertEqual(self.store.calls["finalize"], 2)
        self.assertEqual(len(self.engine.contexts), 1)
        for message in messages + again_messages:
            for claim in ("not recorded", "could not be recorded", "until it is"):
                self.assertNotIn(claim, message)

    # ----- refused for good -----

    def test_a_result_refused_for_good_says_so_and_keeps_nothing_pending(self):
        def plan_again(plan_id):
            regenerated = make_plan(
                spec("a", sample="regenerated"), spec("b", "a"), plan_id=plan_id
            )
            self.backend.plans.save_plan(
                regenerated, REALM, dict(SCOPE), auto_run=False
            )

        def delete(plan_id):
            self.backend.plans.delete_plan(plan_id)

        cases = {
            "planned again": (
                plan_again,
                SupersessionReason.GENERATION_CHANGED,
                "the plan's generation is now",
            ),
            "deleted": (
                delete,
                SupersessionReason.PLAN_MISSING,
                "the plan no longer exists",
            ),
        }
        for index, (case, (change, reason, detail)) in enumerate(cases.items()):
            plan_id = f"{PLAN_ID}_{index}"
            with self.subTest(case):
                planned = self.save(chain_plan(FAIL_FAST, plan_id=plan_id))

                def change_then_fail(ctx, change=change, plan_id=plan_id):
                    change(plan_id)
                    raise RuntimeError("bad sample sheet")

                self.steps.behaviors["a"] = change_then_fail
                finalizations = self.store.calls["finalize"]

                result, line, _ = self.logged(
                    lambda plan_id=plan_id: self.execute(plan_id)
                )

                self.assertEqual(
                    result.status, ExecutionStatus.SUPERSEDED, result.message
                )
                self.assertEqual(
                    result.report.termination_reason, TerminationReason.FAILED_FAST
                )
                self.assertEqual(result.finalization.reason, reason)
                self.assertEqual(line.levelno, logging.WARNING)
                message = line.getMessage()
                self.assertIn(
                    "finished, but recording its result was refused for good: "
                    f"{result.finalization.message}; nothing is kept pending",
                    message,
                )
                self.assertIn(
                    f"(generation '{planned['plan_generation']}', run_token 0)", message
                )
                self.assertIn(detail, message)
                for promise in ("later", "retry", "runs again"):
                    self.assertNotIn(promise, message.lower())
                self.assertIsNone(self.coordinator.pending_finalization(plan_id))
                self.assertEqual(self.store.calls["finalize"], finalizations + 1)

    # ----- what no line says -----

    def test_no_line_says_more_than_is_known_while_a_result_is_pending(self):
        # Every situation in which a result stays unconfirmed: kept pending
        # after three tries; the same token handed over again; a newer token
        # whose round of tries cannot confirm it either; that token again,
        # its round spent; a second newer token, whose round cannot confirm
        # it either.
        self.steps.fail("a", RuntimeError("bad sample sheet"))
        self.save()
        self.store.fail_finalize(*[RETRYABLE] * 9)

        def situations():
            first = self.execute()
            repeated = self.execute()
            self.request_rerun()
            newer = self.execute()
            spent = self.execute()
            self.request_rerun()
            second_newer = self.execute()
            return first, repeated, newer, spent, second_newer

        with self.assertLogs(COORDINATOR_LOGGER, level=logging.DEBUG) as logs:
            results = situations()

        self.assertEqual(
            [result.status for result in results],
            [ExecutionStatus.FINALIZATION_PENDING] * 5,
        )
        self.assertEqual(len(self.engine.contexts), 1)
        self.assertEqual(self.store.calls["finalize"], 9)
        # Each line is checked as the coordinator logged it: one ERROR record
        # per result.
        lines = []
        for result in results:
            records = [r for r in logs.records if r.getMessage() == result.message]
            self.assertEqual(len(records), 1, result.message)
            self.assertEqual(records[0].levelno, logging.ERROR, result.message)
            lines.append(records[0].getMessage())
        first, repeated, newer, spent, second_newer = lines

        # What each line has to say.
        self.assertTrue(first.endswith(NOT_CONFIRMED), first)
        self.assertIn("a newer run request retries the finalization first", repeated)
        self.assertIn(
            "; recording it could not be confirmed on retry, so run_token 1 waits",
            newer,
        )
        self.assertIn(
            "; run_token 1 already had its retry, which could not confirm the "
            "recording",
            spent,
        )
        self.assertIn(
            "; recording it could not be confirmed on retry, so run_token 2 waits",
            second_newer,
        )

        # What people search for.
        for still_pending in (repeated, newer, spent, second_newer):
            self.assertIn("pending finalization", still_pending)
            self.assertNotIn("which failed", still_pending)
            self.assertNotIn("failed again", still_pending)

        # What no line may say, at any level.
        messages = [record.getMessage() for record in logs.records]
        for message in messages:
            for claim in ("not recorded", "could not be recorded", "absent", "missing"):
                self.assertNotIn(claim, message)
            self.assertNotIn("raise", message.lower())

    def test_a_spent_round_names_the_token_that_had_it(self):
        # Another writer can lower the tokens. A token below the one whose
        # round is spent never had a round of its own, so the line names the
        # token that had it and the token that waits. That holds for the
        # pending request's own token too: after run_token 2's round, a
        # return to run_token 0 waits for a request newer than 2, not merely
        # newer than 0.
        self.steps.fail("a", RuntimeError("bad sample sheet"))
        self.save()
        self.store.fail_finalize(*[RETRYABLE] * 6)
        first = self.execute()
        self.update(run_token=2)
        newer = self.execute()
        self.assertEqual(
            [r.status for r in (first, newer)],
            [ExecutionStatus.FINALIZATION_PENDING] * 2,
        )
        self.assertIn("so run_token 2 waits", newer.message)
        execution_id = first.report.execution_id

        for lowered in (1, 0):
            with self.subTest(run_token=lowered):
                self.update(run_token=lowered)
                del self.journal[:]

                result, line, _ = self.logged(self.execute)

                self.assertEqual(
                    result.status, ExecutionStatus.FINALIZATION_PENDING, result.message
                )
                self.assertEqual(line.levelno, logging.ERROR)
                self.assertEqual(
                    line.getMessage(),
                    f"Plan '{PLAN_ID}' has a pending finalization of execution "
                    f"'{execution_id}' (run_token 0); run_token 2 already had its "
                    "retry, which could not confirm the recording, so run_token "
                    f"{lowered} waits; only a run request newer than run_token 2 "
                    "retries it again",
                )
                # Read once; no finalization call, no attempt.
                self.assertEqual(self.journal, ["read"])
                self.assertEqual(len(self.engine.contexts), 1)
                pending = self.coordinator.pending_finalization(PLAN_ID)
                assert pending is not None, "no pending finalization"
                self.assertEqual(pending.execution_id, execution_id)

        # As the lines say: run_token 2 retries nothing, run_token 3 does.
        del self.journal[:]
        self.update(run_token=2)
        self.execute()
        self.assertEqual(self.journal, ["read"])
        self.update(run_token=3)
        self.execute()
        self.assertEqual(self.journal[1:3], ["read", "finalize:0"])


class TestResolvingLineSQLite(ResolvingLineScenarios, ControlTestCase):
    """The resolving line, against the SQLite plan store."""


class TestResolvingLineCouch(ResolvingLineScenarios, ControlTestCase):
    """The resolving line, against the CouchDB plan store."""

    backend_type = CouchBackend


class TestAttemptReporting(ExecutionTestCase):
    """Each coordinated attempt is identified by the engine and reported once."""

    def events_of_type(self, event_type: str) -> list[dict]:
        """Published events of one type."""
        return [e for e in self.emitter.events if e.get("type") == event_type]

    def test_execution_id_is_allocated_off_the_event_loop(self):
        threads: list[int] = []

        class RecordingThread:
            def recorded_execution_ids(self, realm: str, plan_id: str) -> list[str]:
                threads.append(threading.get_ident())
                return []

        self.engine.execution_ids = ExecutionIdAllocator(RecordingThread())
        self.save()

        async def scenario():
            loop_thread = threading.get_ident()
            return loop_thread, await self.coordinator.execute(PLAN_ID, DAEMON_CLAIM)

        loop_thread, result = run_bounded(scenario())

        self.assertTrue(result.succeeded)
        self.assertEqual(len(threads), 1)
        self.assertNotEqual(threads[0], loop_thread)

    def test_the_coordinator_has_no_allocator_of_its_own(self):
        with self.assertRaises(TypeError):
            PlanExecutionCoordinator(  # type: ignore[call-arg]
                engine=self.engine,
                plan_store=self.store,  # type: ignore[arg-type]
                execution_ids=ExecutionIdAllocator(),
            )

    def test_coordinated_and_direct_attempts_share_the_engines_allocator(self):
        # Replaced after the coordinator was built: it still follows the
        # engine. With the clock held still, only one shared allocator can
        # keep the two attempts apart and in order.
        self.engine.execution_ids = ExecutionIdAllocator(clock=Clock(T0))
        self.save()

        coordinated = self.execute()
        direct = self.engine.run(chain_plan())

        assert coordinated.report is not None
        self.assertIsNone(direct)
        (direct_start,) = self.events_of_type(ATTEMPT_STARTED_EVENT)[1:]
        self.assertEqual(execution_timestamp(coordinated.report.execution_id), T0)
        self.assertGreater(
            direct_start["execution_id"], coordinated.report.execution_id
        )

    def test_failed_allocation_runs_nothing_and_leaves_the_plan_eligible(self):
        class Unreadable:
            def recorded_execution_ids(self, realm: str, plan_id: str) -> list[str]:
                raise PermissionError("spool unreadable")

        self.engine.execution_ids = ExecutionIdAllocator(Unreadable())
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.ADMISSION_FAILED)
        self.assertIn("PermissionError", result.message)
        self.assertEqual(self.engine.contexts, [])
        self.assertEqual(self.emitter.events, [])
        self.assert_unconsumed()
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))

    def held_allocation(self) -> tuple[Gate, PlanExecutionCoordinator]:
        """The coordinator, with execution-ID allocation waiting at a gate."""
        gate = Gate()

        class Held:
            def recorded_execution_ids(self, realm: str, plan_id: str) -> list[str]:
                gate.pass_through()
                return []

        self.engine.execution_ids = ExecutionIdAllocator(Held())
        return gate, self.coordinator

    def test_cancellation_during_allocation_starts_no_attempt(self):
        gate, coordinator = self.held_allocation()
        self.save()

        async def scenario():
            first = coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await gate.reached()
            coordinator.request_cancellation(PLAN_ID)
            gate.release()
            return await first

        result = run_bounded(scenario())

        self.assertEqual(result.status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.engine.contexts, [])
        self.assertEqual(self.emitter.events, [])
        self.assert_unconsumed()

    def test_shutdown_during_allocation_waits_for_it_and_starts_nothing(self):
        # asyncio.run cancels the coordination task while the allocation's
        # worker thread is still reading the plan's history.
        gate, coordinator = self.held_allocation()
        self.save()
        submitted = []

        def release_once_cancellation_is_requested():
            if gate.entered.wait(WAIT):
                coordinator._slots[PLAN_ID].cancel_event.wait(WAIT)
            gate.release()

        releaser = threading.Thread(target=release_once_cancellation_is_requested)
        releaser.start()

        async def main():
            submitted.append(coordinator.submit(PLAN_ID, DAEMON_CLAIM))
            await gate.reached()

        run_bounded(main())
        releaser.join(WAIT)

        self.assertEqual(submitted[0].result().status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.engine.contexts, [])
        self.assertEqual(self.emitter.events, [])
        self.assertFalse(coordinator.is_in_flight(PLAN_ID))
        self.assert_unconsumed()

    def test_each_attempt_publishes_exactly_one_report(self):
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        assert result.report is not None
        (started,) = self.events_of_type(ATTEMPT_STARTED_EVENT)
        (published,) = self.events_of_type(ATTEMPT_REPORT_EVENT)
        self.assertEqual(published["report"], result.report.to_dict())
        self.assertEqual(
            {key: started[key] for key in ("plan_generation", "run_token")},
            {
                "plan_generation": self.stored()["plan_generation"],
                "run_token": 0,
            },
        )

    def test_duplicate_request_leaves_no_trace_in_reporting(self):
        with TemporaryDirectory() as temp_dir:
            spool = Path(temp_dir) / "spool"
            engine = CapturingEngine(
                work_root=Path(temp_dir) / "work",
                emitter=FileSpoolEmitter(spool),
                journal=self.journal,
            )
            coordinator = PlanExecutionCoordinator(
                engine=engine,
                plan_store=self.store,  # type: ignore[arg-type]
                sleep=self.record_delay,
            )
            gate = Gate()

            # An infrastructure failure: the request stays unfinished, so the
            # request that arrived meanwhile is a duplicate of it.
            def fail_at_gate(ctx):
                gate.pass_through()
                raise OrchestrationError("the work root is unwritable")

            self.steps.behaviors["a"] = fail_at_gate
            self.save()

            async def scenario():
                first = coordinator.submit(PLAN_ID, DAEMON_CLAIM)
                await gate.reached()
                duplicate = coordinator.submit(PLAN_ID, DAEMON_CLAIM)
                gate.release()
                return await first, await duplicate

            first, duplicate = run_bounded(scenario())

            self.assertEqual(first.status, ExecutionStatus.UNFINISHED)
            self.assertEqual(duplicate.status, ExecutionStatus.DUPLICATE)
            assert first.report is not None
            plan_dir = spool / REALM / PLAN_ID
            # One attempt directory, holding the first attempt's two records.
            (attempt_dir,) = (plan_dir / ATTEMPTS_DIR).iterdir()
            self.assertEqual(attempt_dir.name, first.report.execution_id)
            self.assertEqual(
                sorted(p.name for p in attempt_dir.glob("*.json")),
                ["plan_attempt_report.json", "plan_attempt_started.json"],
            )
            snapshot = build_plan_snapshot(plan_dir, REALM, PLAN_ID)
            self.assertEqual(
                snapshot["attempt"]["execution_id"], first.report.execution_id
            )
            self.assertEqual(
                snapshot["attempt"]["termination_reason"], "orchestration_error"
            )
            # Reached, and cut off by the infrastructure failure.
            self.assertEqual(snapshot["steps"]["a"]["state"], "interrupted")


class _SpyReserver:
    """Reserves in a real spool, recording each call; can hold, refuse or fail."""

    def __init__(self, spool: Path) -> None:
        self.inner = SpoolAttemptDirectories(spool)
        self.calls: list[str] = []
        self.refuse = False
        self.error: Exception | None = None
        self.gate: Gate | None = None

    def reserve(self, realm: str, plan_id: str, execution_id: str) -> bool:
        self.calls.append(execution_id)
        if self.error is not None:
            raise self.error
        if self.refuse:
            return False
        reserved = self.inner.reserve(realm, plan_id, execution_id)
        if self.gate is not None:
            self.gate.pass_through()
        return reserved


class TestAttemptReservation(ExecutionTestCase):
    """A coordinated attempt's ID is reserved once, before anything runs.

    Reservation belongs to admission: a failure to reserve, or cancellation
    around it, starts no work, consumes no request and releases the plan only
    once the reservation's worker is done.
    """

    def setUp(self) -> None:
        super().setUp()
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.spool = Path(temp_dir.name) / "spool"
        self.reserver = _SpyReserver(self.spool)
        self.engine = CapturingEngine(
            work_root=Path(temp_dir.name) / "work",
            emitter=FileSpoolEmitter(self.spool),
            journal=self.journal,
            execution_ids=ExecutionIdAllocator(
                SpoolAttemptHistory(self.spool), clock=Clock(T0)
            ),
            attempt_reserver=self.reserver,
        )
        self.coordinator = PlanExecutionCoordinator(
            engine=self.engine,
            plan_store=self.store,  # type: ignore[arg-type]
            sleep=self.record_delay,
        )
        self.attempts = self.spool / REALM / PLAN_ID / ATTEMPTS_DIR

    def test_coordinated_attempt_reserves_its_directory_once(self):
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        (context,) = self.engine.contexts
        self.assertEqual(self.reserver.calls, [context.execution_id])
        self.assertTrue(context.execution_id_reserved)
        self.assertEqual(
            [p.name for p in self.attempts.iterdir()], [context.execution_id]
        )
        self.assert_recorded(result)

    def test_exhausted_reservation_runs_nothing_and_leaves_the_plan_eligible(self):
        self.reserver.refuse = True
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.ADMISSION_FAILED)
        self.assertIn("ReservationExhaustedError", result.message)
        self.assertEqual(len(self.reserver.calls), 3)
        self.assertEqual(self.engine.contexts, [])
        self.assertFalse(self.attempts.exists())
        self.assert_unconsumed()
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))

    def test_failed_reservation_is_not_retried_and_runs_nothing(self):
        self.reserver.error = PermissionError("spool read-only")
        self.save()

        result = self.execute()

        self.assertEqual(result.status, ExecutionStatus.ADMISSION_FAILED)
        self.assertIn("PermissionError", result.message)
        self.assertEqual(len(self.reserver.calls), 1)
        self.assertEqual(self.engine.contexts, [])
        self.assert_unconsumed()

    def test_cancellation_after_reservation_leaves_an_unused_reservation(self):
        self.reserver.gate = Gate()
        self.save()

        async def scenario():
            first = self.coordinator.submit(PLAN_ID, DAEMON_CLAIM)
            await self.reserver.gate.reached()
            in_flight = self.coordinator.is_in_flight(PLAN_ID)
            self.coordinator.request_cancellation(PLAN_ID)
            self.reserver.gate.release()
            return in_flight, await first

        in_flight, result = run_bounded(scenario())

        self.assertTrue(in_flight, "released while its reservation was running")
        self.assertEqual(result.status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.engine.contexts, [])
        self.assert_unconsumed()
        self.assertFalse(self.coordinator.is_in_flight(PLAN_ID))
        # The reservation stays, empty: it shows nothing ...
        (unused,) = self.attempts.iterdir()
        self.assertEqual(list(unused.iterdir()), [])
        plan_dir = self.spool / REALM / PLAN_ID
        self.assertIsNone(build_plan_snapshot(plan_dir, REALM, PLAN_ID)["attempt"])
        # ... but keeps its place: the next attempt is ordered after it.
        self.reserver.gate = None
        retried = self.execute()
        self.assertEqual(retried.status, ExecutionStatus.FINALIZED)
        self.assertGreater(retried.report.execution_id, unused.name)
        shown = build_plan_snapshot(plan_dir, REALM, PLAN_ID)["attempt"]
        self.assertEqual(shown["execution_id"], retried.report.execution_id)


class UnusableNameScenarios:
    """A stored plan whose realm or ID cannot name a directory never starts.

    The engine refuses such a plan before it allocates an execution ID, so
    the coordinator stops at admission: nothing is reserved, run, published,
    written or finalized, the plan is released, and it stays eligible. Mixed
    into one ExecutionTestCase per plan-store backend.
    """

    def setUp(self):
        super().setUp()
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.sandbox = Path(temp_dir.name)
        self.spool = self.sandbox / "spool"
        self.reserver = _SpyReserver(self.spool)
        self.engine = CapturingEngine(
            work_root=self.sandbox / "work",
            emitter=FileSpoolEmitter(self.spool),
            journal=self.journal,
            attempt_reserver=self.reserver,
        )
        self.coordinator = PlanExecutionCoordinator(
            engine=self.engine,
            plan_store=self.store,
            sleep=self.record_delay,
        )

    def plan_seq(self):
        """The SQLite store's plan-change sequence; None on CouchDB."""
        if isinstance(self.backend, SQLiteBackend):
            return self.backend.internal.current_plan_seq()
        return None

    def test_an_unusable_realm_or_plan_id_is_refused_at_admission(self):
        refused = {}
        for field, plan_id in (
            ("plan.realm", PLAN_ID),
            ("plan.plan_id", "pln_exec/nested"),
        ):
            with self.subTest(field=field):
                self.save(chain_plan(plan_id=plan_id))
                if field == "plan.realm":
                    stored_plan = self.stored(plan_id)["plan"]
                    self.update(plan_id, plan={**stored_plan, "realm": ".."})
                before = self.stored(plan_id)
                seq = self.plan_seq()
                files = directory_tree(self.sandbox)
                allocator = self.engine.execution_ids

                with (
                    patch.object(
                        allocator, "allocate", wraps=allocator.allocate
                    ) as allocate,
                    self.assertLogs(COORDINATOR_LOGGER, level=logging.ERROR) as logs,
                ):
                    result = self.execute(plan_id)

                self.assertEqual(result.status, ExecutionStatus.ADMISSION_FAILED)
                rule = f"ValueError: {field} must name one directory component"
                self.assertIn(rule, result.message)
                self.assertTrue(any(rule in line for line in logs.output), logs.output)
                allocate.assert_not_called()
                self.assertEqual(self.reserver.calls, [])
                self.assertEqual(self.engine.contexts, [])
                self.assertEqual(self.steps.calls, [])
                self.assertEqual(self.store.calls["finalize"], 0)
                self.assertEqual(directory_tree(self.sandbox), files)
                self.assertEqual(self.stored(plan_id), before)
                self.assertEqual(self.plan_seq(), seq)
                self.assertFalse(self.coordinator.is_in_flight(plan_id))
                self.assertIsNone(self.coordinator.pending_finalization(plan_id))
                refused[plan_id] = before

        valid = chain_plan(plan_id="pln_exec_valid")
        self.save(valid)
        result = self.execute(valid.plan_id)

        self.assertEqual(result.status, ExecutionStatus.FINALIZED)
        self.assert_recorded(result)
        for plan_id, document in refused.items():
            with self.subTest(still_eligible=plan_id):
                self.assertEqual(self.stored(plan_id), document)
                self.assertEqual(document["executed_run_token"], -1)
                self.assertTrue(is_eligible(document))


class TestUnusableNamesSQLite(UnusableNameScenarios, ExecutionTestCase):
    """The refusal against the SQLite plan store."""


class TestUnusableNamesCouch(UnusableNameScenarios, ExecutionTestCase):
    """The refusal against the CouchDB plan store."""

    backend_type = CouchBackend


class _ReturnsNothingEngine:
    """Runs the real attempt, then returns None instead of its report."""

    def __init__(self, engine):
        self.engine = engine
        self.reserve_execution_id = engine.reserve_execution_id

    def _run_attempt(self, plan: Plan, *, context: AttemptContext) -> None:
        self.engine._run_attempt(plan, context=context)


class _RefusingEngine:
    """Raises before recording anything, leaving the report open."""

    def reserve_execution_id(self, plan: Plan) -> tuple[str, bool]:
        return ExecutionIdAllocator().allocate(plan.realm, plan.plan_id), False

    def _run_attempt(self, plan: Plan, *, context: AttemptContext) -> AttemptReport:
        raise OrchestrationError("attempt context refused")


class TestEngineContract(ExecutionTestCase):
    """An attempt the engine did not report properly is never recorded."""

    def test_attempt_not_returned_as_its_report_is_not_recorded(self):
        # Even under fail_fast, _run_attempt returns the report; a None here is
        # the public run() convention leaking into the operational path.
        for engine in (_ReturnsNothingEngine(self.engine), _RefusingEngine()):
            with self.subTest(engine=type(engine).__name__):
                self.save()
                coordinator = PlanExecutionCoordinator(
                    engine=engine, plan_store=self.store, sleep=self.record_delay
                )

                result = run_bounded(coordinator.execute(PLAN_ID, DAEMON_CLAIM))

                self.assertEqual(result.status, ExecutionStatus.UNFINISHED)
                self.assert_unconsumed()
        self.assertEqual(self.store.calls["finalize"], 0)

    def test_invalid_configuration_is_rejected(self):
        with self.assertRaises(ValueError):
            PlanExecutionCoordinator(
                engine=self.engine, plan_store=self.store, finalization_attempts=0
            )
        with self.assertRaises(ValueError):
            PlanExecutionCoordinator(
                engine=self.engine,
                plan_store=self.store,
                finalization_attempts=3,
                finalization_backoff=(0.5,),
            )


if __name__ == "__main__":
    unittest.main()
