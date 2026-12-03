"""The release check, and the two workflow files that GitHub alone executes.

The check (:mod:`tests.contract.release_check`) is run here on notes written
to a temporary directory, with the families planning writes passed in. The
repository's own note is only read, never checked: while it records a change
the check must fail on that commit, and this suite must still pass there. One
test ties that note to the rule it is about, so the note cannot be lost while
the change of rule is in.

The workflows are read as plain text, because no YAML parser is a declared
dependency.
"""

from __future__ import annotations

import io
import re
import unittest
from collections.abc import Mapping
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.contract.release_check import (
    NOTE,
    ROOT,
    Change,
    display,
    held,
    main,
    read_note,
)
from yggdrasil.contract import CURRENT_FAMILIES, PLAN_DOCUMENT, PLAN_STATUS
from yggdrasil.contract.fields import (
    FAIL_FAST,
    FAILED,
    FAILED_FAST,
    PREFLIGHT_REJECTED,
)
from yggdrasil.contract.read import finishes_request

WORKFLOWS = ROOT / ".github" / "workflows"

# The plan-document family v0.6.0 released, and the two endings its rule did
# not finish that this code's rule finishes: a failed attempt under fail_fast,
# stopped at its first step failure or rejected by preflight.
RELEASED_PLAN_FAMILY = 1
CHANGED_ENDINGS = (
    (FAILED, FAILED_FAST, FAIL_FAST),
    (FAILED, PREFLIGHT_REJECTED, FAIL_FAST),
)

# Planning writes family 1 of both kinds.
BOTH_AT_ONE = {PLAN_DOCUMENT: 1, PLAN_STATUS: 1}
# A made-up later state: planning writes a newer family of plan documents
# than the one the note names, and still family 1 of plan_status.
DOCUMENT_MOVED = {PLAN_DOCUMENT: 2, PLAN_STATUS: 1}

DOCUMENT_SUMMARY = "A plan document change for people who rely on family 1."
STATUS_SUMMARY = "A plan_status change for people who rely on family 1."

# Words that would claim the check stopped something. It reports only.
CLAIMS_OF_A_STOP = ("blocked", "prevented", "refused", "cannot be merged")

# What an unreadable note asks of a person, without claiming a change was found.
UNREADABLE_ADVICE = (
    "Do not merge this commit into dev or main, tag it, or publish its pages "
    "until the note is fixed and the check passes."
)


def entry(**values: str | None) -> str:
    """One ``[[change]]`` table of plan_status / 1, as TOML text.

    Args:
        **values: TOML values that replace the defaults, by key; None leaves
            the key out.

    Returns:
        str: The table, with a blank line before it.
    """
    fields: dict[str, str | None] = {
        "kind": f'"{PLAN_STATUS}"',
        "released_family": "1",
        "summary": f'"{STATUS_SUMMARY}"',
    }
    fields.update(values)
    lines = [f"{key} = {value}" for key, value in fields.items() if value is not None]
    return "\n[[change]]\n" + "\n".join(lines) + "\n"


DOCUMENT_ENTRY = entry(kind=f'"{PLAN_DOCUMENT}"', summary=f'"{DOCUMENT_SUMMARY}"')
STATUS_ENTRY = entry()

# Notes that cannot be read, each with the words its message must hold. Every
# entry-level problem is in the second entry, after a valid one, so that the
# message is seen to name the entry.
UNREADABLE: dict[str, tuple[str, tuple[str, ...]]] = {
    "invalid TOML": ('[[change]\nkind = "plan_document"\n', ("not valid TOML",)),
    "[[changes]] in place of [[change]]": (
        DOCUMENT_ENTRY.replace("[[change]]", "[[changes]]"),
        ("'changes'",),
    ),
    "change as a plain table": (
        DOCUMENT_ENTRY.replace("[[change]]", "[change]"),
        ("'change'", "array of tables"),
    ),
    "missing kind": (
        DOCUMENT_ENTRY + entry(kind=None),
        ("change 2", "missing", "'kind'"),
    ),
    "missing released_family": (
        DOCUMENT_ENTRY + entry(released_family=None),
        ("change 2", "missing", "'released_family'"),
    ),
    "missing summary": (
        DOCUMENT_ENTRY + entry(summary=None),
        ("change 2", "missing", "'summary'"),
    ),
    "unknown key": (
        DOCUMENT_ENTRY + entry(owner='"someone"'),
        ("change 2", "unknown", "'owner'"),
    ),
    "unknown kind": (
        DOCUMENT_ENTRY + entry(kind='"attempt_report"'),
        ("change 2", "'kind'", "attempt_report"),
    ),
    "released_family 0": (
        DOCUMENT_ENTRY + entry(released_family="0"),
        ("change 2", "'released_family'"),
    ),
    "released_family -1": (
        DOCUMENT_ENTRY + entry(released_family="-1"),
        ("change 2", "'released_family'"),
    ),
    "released_family true": (
        DOCUMENT_ENTRY + entry(released_family="true"),
        ("change 2", "'released_family'"),
    ),
    "released_family 1.0": (
        DOCUMENT_ENTRY + entry(released_family="1.0"),
        ("change 2", "'released_family'"),
    ),
    'released_family "1"': (
        DOCUMENT_ENTRY + entry(released_family='"1"'),
        ("change 2", "'released_family'"),
    ),
    "empty summary": (
        DOCUMENT_ENTRY + entry(summary='""'),
        ("change 2", "'summary'"),
    ),
    "blank summary": (
        DOCUMENT_ENTRY + entry(summary='"   "'),
        ("change 2", "'summary'"),
    ),
    "summary not a string": (
        DOCUMENT_ENTRY + entry(summary="1"),
        ("change 2", "'summary'"),
    ),
}


class ReleaseCheckTestCase(unittest.TestCase):
    """A note in a temporary directory, and the check run on it."""

    def setUp(self) -> None:
        """Give each test a note path that does not exist yet."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.note = Path(directory.name) / "unreleased_breaking_changes.toml"

    def write(self, text: str) -> None:
        """Write the note.

        Args:
            text: Its content.
        """
        self.note.write_text(text, encoding="utf-8")

    def check(self, families: Mapping[str, int]) -> tuple[int, str, str]:
        """Run the check on the note, as the command would.

        Args:
            families: The family planning writes, per kind.

        Returns:
            tuple[int, str, str]: The exit code, and what was printed to
            stdout and to stderr.
        """
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main([], note=self.note, families=families)
        return code, out.getvalue(), err.getvalue()

    def assert_unreadable(self, *words: str) -> None:
        """Run the check, and see it fail because the note cannot be read.

        The message names the note and the problem, and says what must not
        happen to the commit. It does not say that a change was found.

        Args:
            *words: Words the message must hold, which name the problem.
        """
        code, out, err = self.check(BOTH_AT_ONE)
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("cannot be read, so the check could not run", err)
        self.assertIn(str(self.note), err)
        for word in words:
            self.assertIn(word, err)
        self.assertIn(UNREADABLE_ADVICE, err)
        self.assertNotIn("incompatible", err)
        self.assertNotIn("would release", err)


class TestTheCheck(ReleaseCheckTestCase):
    """What the check answers, for each state of the note."""

    def test_no_note_passes(self) -> None:
        """An absent note lists no change, and the check passes."""
        self.assertEqual(read_note(self.note, BOTH_AT_ONE), ())
        code, out, err = self.check(BOTH_AT_ONE)
        self.assertEqual(code, 0)
        self.assertIn("no unreleased breaking change is recorded", out)
        self.assertEqual(err, "")

    def test_a_held_change_fails(self) -> None:
        """A change under the family planning writes fails, and is shown."""
        self.write(DOCUMENT_ENTRY)
        code, out, _ = self.check(BOTH_AT_ONE)
        self.assertEqual(code, 1)
        self.assertIn("FAILED", out)
        self.assertIn(f"- {PLAN_DOCUMENT}: incompatible with released family 1", out)
        self.assertIn(DOCUMENT_SUMMARY, out)
        self.assertIn(str(self.note), out)
        self.assertIn("Do not merge this commit into dev or main, tag it", out)

    def test_every_held_change_is_reported(self) -> None:
        """Two changes, both held: the report shows each of them."""
        self.write(DOCUMENT_ENTRY + STATUS_ENTRY)
        code, out, _ = self.check(BOTH_AT_ONE)
        self.assertEqual(code, 1)
        self.assertIn("records 2 breaking change(s)", out)
        for kind, summary in (
            (PLAN_DOCUMENT, DOCUMENT_SUMMARY),
            (PLAN_STATUS, STATUS_SUMMARY),
        ):
            with self.subTest(kind):
                self.assertIn(
                    f"- {kind}: incompatible with released family 1; "
                    "planning writes family 1",
                    out,
                )
                self.assertIn(f"  {summary}", out)

    def test_the_same_note_passes_once_planning_writes_another_family(self) -> None:
        """A change no longer counts once planning writes a new family."""
        self.write(DOCUMENT_ENTRY)
        code, out, _ = self.check(DOCUMENT_MOVED)
        self.assertEqual(code, 0)
        self.assertIn("planning no longer writes the released family", out)
        self.assertIn(DOCUMENT_SUMMARY, out)
        self.assertIn("planning writes family 2", out)

    def test_each_kind_is_judged_on_its_own(self) -> None:
        """Only the change whose own kind is still at its family is held."""
        self.write(DOCUMENT_ENTRY + STATUS_ENTRY)
        changes = read_note(self.note, DOCUMENT_MOVED)
        self.assertEqual(
            held(changes, DOCUMENT_MOVED),
            (Change(kind=PLAN_STATUS, released_family=1, summary=STATUS_SUMMARY),),
        )
        code, out, _ = self.check(DOCUMENT_MOVED)
        self.assertEqual(code, 1)
        self.assertIn(STATUS_SUMMARY, out)
        self.assertNotIn(DOCUMENT_SUMMARY, out)

    def test_a_note_without_entries_passes(self) -> None:
        """An empty note, and one of comments only, list no change."""
        for text in ("", "# No unreleased breaking change.\n\n# None at all.\n"):
            with self.subTest(text=text):
                self.write(text)
                self.assertEqual(read_note(self.note, BOTH_AT_ONE), ())
                code, out, _ = self.check(BOTH_AT_ONE)
                self.assertEqual(code, 0)
                self.assertIn("no unreleased breaking change is recorded", out)

    def test_every_unreadable_note_fails_with_its_reason(self) -> None:
        """A note that is not one fails with exit code 2, and says why."""
        for name, (text, words) in UNREADABLE.items():
            with self.subTest(name):
                self.write(text)
                self.assert_unreadable(*words)

    def test_a_directory_at_the_note_path_fails(self) -> None:
        """A directory at the note's path cannot be opened: exit code 2."""
        self.note.mkdir()
        self.assert_unreadable("cannot be opened")

    def test_a_note_that_is_not_utf8_fails(self) -> None:
        """A note that is not UTF-8 cannot be opened: exit code 2."""
        self.note.write_bytes(b'summary = "\xff"\n')
        self.assert_unreadable("cannot be opened")

    def test_a_link_to_a_missing_file_fails(self) -> None:
        """A link at the note's path whose target is missing fails with code 2.

        The link is something at the path, unlike an absent note, which
        passes.
        """
        self.note.symlink_to(self.note.with_name("missing.toml"))
        self.assert_unreadable("cannot be opened", "a link whose target does not exist")

    def test_a_note_that_is_a_link_is_shown_by_its_own_path(self) -> None:
        """A message names a linked note by its own path, not its target's."""
        self.note.symlink_to(ROOT / "tests" / "contract" / "no_such_note.toml")
        self.assertEqual(display(self.note), str(self.note))

    def test_the_output_never_claims_a_stop(self) -> None:
        """No failing report says that anything was stopped."""
        failing = {
            "a held change": (DOCUMENT_ENTRY, BOTH_AT_ONE),
            "one of two held": (DOCUMENT_ENTRY + STATUS_ENTRY, DOCUMENT_MOVED),
            **{name: (text, BOTH_AT_ONE) for name, (text, _) in UNREADABLE.items()},
        }
        for name, (text, families) in failing.items():
            with self.subTest(name):
                self.write(text)
                code, out, err = self.check(families)
                self.assertNotEqual(code, 0)
                printed = (out + err).lower()
                for claim in CLAIMS_OF_A_STOP:
                    self.assertNotIn(claim, printed)


class TestTheRepositorysNote(unittest.TestCase):
    """The note this repository keeps."""

    def test_the_repositorys_note_if_any_is_readable(self) -> None:
        """Reading the real note raises nothing.

        Whether the check passes on it is not asserted: while the note
        records a change, the check must fail on that commit.
        """
        self.assertEqual(
            display(NOTE), "tests/contract/unreleased_breaking_changes.toml"
        )
        read_note(NOTE, CURRENT_FAMILIES)

    def test_the_note_records_the_change_of_rule_while_it_is_unreleased(self) -> None:
        """While the rule finishes a changed ending, the note lists the change.

        Under the rule that v0.6.0 released for plan documents, a first
        failure and a preflight rejection under ``fail_fast`` finished
        nothing. While the rule finishes either of them and planning still
        writes that release's plan-document family, the note must list a
        ``plan_document`` change against that family: either ending alone
        changes what the family means. This runs no check, and it asks
        nothing once planning writes another family.
        """
        breaking = [ending for ending in CHANGED_ENDINGS if finishes_request(*ending)]
        if not breaking or CURRENT_FAMILIES[PLAN_DOCUMENT] != RELEASED_PLAN_FAMILY:
            self.skipTest("no changed ending finishes under the released family")
        recorded = {
            (change.kind, change.released_family)
            for change in read_note(NOTE, CURRENT_FAMILIES)
        }
        self.assertIn(
            (PLAN_DOCUMENT, RELEASED_PLAN_FAMILY),
            recorded,
            f"finishes_request finishes {breaking}, which the released family "
            f"did not, and {display(NOTE)} does not list the change",
        )


def job_lines(text: str, job: str) -> list[str]:
    """The lines of one job of a workflow, after its header.

    Args:
        text: The workflow file.
        job: The job's ID.

    Returns:
        list[str]: Every line after the job's header, up to the next line
        (not blank, not a comment) at the header's indentation or less, or
        to the end of the file.

    Raises:
        AssertionError: The workflow has no such job.
    """
    lines = text.splitlines()
    header = re.compile(rf"^( *){re.escape(job)}:\s*$")
    for index, line in enumerate(lines):
        match = header.match(line)
        if match:
            indent = len(match.group(1))
            break
    else:
        raise AssertionError(f"no job {job!r} in the workflow")
    body: list[str] = []
    for line in lines[index + 1 :]:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and _indent(line) <= indent:
            break
        body.append(line)
    return body


def _indent(line: str) -> int:
    """The number of spaces a line starts with."""
    return len(line) - len(line.lstrip(" "))


class TestTheWorkflows(unittest.TestCase):
    """The two workflow files, which only GitHub runs."""

    def test_the_docs_deploy_job_publishes_from_main_only(self) -> None:
        """The deploy job's condition, in force, requires both repository and main.

        The line is compared whole, so a condition that keeps both halves
        but no longer requires both (``||`` in place of ``&&``, or ``#``
        before it) fails.
        """
        lines = job_lines(
            (WORKFLOWS / "docs.yml").read_text(encoding="utf-8"), "deploy"
        )
        keys = [
            line for line in lines if line.strip() and not line.strip().startswith("#")
        ]
        level = min(_indent(line) for line in keys)
        conditions = [
            line.strip()
            for line in keys
            if _indent(line) == level and line.strip().startswith("if:")
        ]
        self.assertEqual(
            conditions,
            [
                "if: github.repository == 'NationalGenomicsInfrastructure/Yggdrasil'"
                " && github.ref == 'refs/heads/main'"
            ],
        )

    def test_the_release_check_workflow_runs_the_check_for_its_events(self) -> None:
        """Pull requests into dev and main, and tags, run this module."""
        text = (WORKFLOWS / "release-check.yml").read_text(encoding="utf-8")
        self.assertRegex(
            text,
            re.compile(
                r"^\s*- run: python -m tests\.contract\.release_check\s*$", re.M
            ),
        )
        self.assertRegex(
            text,
            re.compile(
                r"^  pull_request:\n    branches: \[\s*dev\s*,\s*main\s*\]\s*$", re.M
            ),
        )
        self.assertRegex(
            text, re.compile(r"^  push:\n    tags: \[\"\*\*\"\]\s*$", re.M)
        )


if __name__ == "__main__":
    unittest.main()
