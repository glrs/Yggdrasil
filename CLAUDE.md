# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Environment & Commands

Activate the conda environment before running any tooling: `conda activate ygg` (it has pytest, ruff, black, mypy installed).

```bash
pytest                                        # full suite
pytest tests/watchers/test_manager.py         # single file
pytest tests/watchers/test_manager.py -k name # single test
ruff check .                                  # lint (rules: E4/E7/E9, F, I, UP)
black . --check                               # formatting
mypy .                                        # type checking (config in pyproject.toml)
```

Tests are unittest-style with `unittest.mock`; async code is tested via `asyncio.run(...)` inside sync test methods (pytest-asyncio is installed but tests don't use `@pytest.mark.asyncio`).

Plan documents in tests come from the builders (`build_plan_document`, `save_plan`). A hand-built plan document that reaches the execution coordinator must carry `schema_version: 1` and every required field, or it is refused like any other document outside the contract (`docs/reference/document_contract.md`).

Pre-commit hooks: ruff/black/mypy at commit time, full mypy + full pytest at push time (`pre-commit install` and `pre-commit install --hook-type pre-push`). Locked deps are regenerated with `pip-compile --strip-extras -o requirements/lock.txt`.

PRs go against the `dev` branch. While a release branch (`release/<name>`, such as `release/next`) is open, that release's PRs go to it instead. Version comes from git tags via setuptools-scm.

## Architecture

Yggdrasil is an event-driven orchestration framework: watchers observe external sources (CouchDB `_changes`, filesystem), route change events to **realm** modules, which produce **plans** that the **Engine** executes.

Event flow, end to end:

1. **`YggdrasilCore`** (`yggdrasil/daemon/core.py`) is the central orchestrator. It discovers realms, collects their WatchSpecs, wires watchers, and routes events to handlers via a `dict[EventType, list[BaseHandler]]` subscription model.
2. **Realms** are the plugin extension point. Each provides a `RealmDescriptor` (`realm_id`, `handler_classes`, `watchspecs`) registered through the `ygg.realm` entry-point group. Production realms are external packages; `yggdrasil/realms/` holds only the dev-only `test_realm`.
3. **WatcherManager** (`yggdrasil/watchers/manager.py`) consumes BoundWatchSpecs, resolves connection config, deduplicates backends per `(backend, connection)`, evaluates each spec's `filter_expr`, builds payload/scope, and fans out `YggdrasilEvent`s to core. Startup wiring is validated by `yggdrasil/watchers/config_validation.py` (raises `WatcherConfigurationError`).
4. **Watcher backends** (`yggdrasil/watchers/backends/`) produce backend-agnostic `RawWatchEvent`s and persist resume positions via `CheckpointStore` (`InMemoryCheckpointStore` available for tests). Realm logic stays out of backends; the architecture is one-way — no ack/return path from realms back to backends.
5. **Handlers** (subclass `yggdrasil.flow.base_handler.BaseHandler`) declare `event_type: ClassVar[EventType]`, implement `derive_scope()` and async `generate_plan_drafts()`. Handlers generate plan *intent* (`PlanDraft`), never execute work directly.
6. Core persists plans through the injected `InternalStorageBundle` (CouchDB in production; SQLite only when explicitly configured and running in dev mode or tests). **PlanWatcher** consumes the bundle's backend-neutral change source, and the **Engine** (`yggdrasil.flow`) runs plans with per-step workdirs, fingerprint-based caching, `@step`-decorated functions receiving a `StepContext`, and event emission to `$YGG_EVENT_SPOOL`.

Namespacing: Yggdrasil is one package, `yggdrasil`. The realm-facing API is `yggdrasil.flow`, `yggdrasil.watchers` (`EventType`, `WatchSpec`) and `yggdrasil.core.realm`. `yggdrasil.contract` is the published document contract (families, version and control checks, JSON Schemas, `validate`, and the shared reader `contract.read`), used by the programs that read or write plan documents and snapshots; it is neither the realm-facing API nor internal. The rest (`daemon`, `storage`, `couchdb`, `ops`, `config`, `toolkit`) is internal implementation. Layering, bottom to top: `config`, `logging_utils`, `errors`, `contract`; `flow`, `watchers`, `couchdb`; `storage`, `ops`; `daemon`, `cli`. `contract` imports only the standard library; `jsonschema` (a `dev` extra, never a runtime dependency) is imported only when `contract.schema.validate` runs. Importing `yggdrasil.flow` or `yggdrasil.watchers` must not import the CouchDB client or `logging_utils`, and importing `yggdrasil.contract` loads nothing beyond the standard library (`tests/test_import_lightness.py`).

### Configuration

- `ConfigLoader` resolves config files from `yggdrasil_workspace/common/configurations/` or the current dir; the daemon loads `main.json`.
- Watcher/connection wiring lives under `main.json → external_systems` (endpoints + connections), resolved by `yggdrasil/config/external_systems.py`.
- `main.json → internal_storage` selects internal persistence; explicit CouchDB roles reference named `external_systems` connections.
- DB managers get CouchDB params through `resolve_couchdb_params` (`yggdrasil/couchdb/defaults.py`).
- `YggSession` singleton tracks dev-mode / manual-submission flags set by CLI flags.

### CouchDB layer

- `CouchDBHandler` (`yggdrasil/couchdb/connection.py`) is the sync base wrapper; async consumers call it via `asyncio.to_thread`. `_changes` polling policy is centralized in `ChangesFetcher`.
- `YggdrasilDBManager` (`yggdrasil/storage/couchdb/`) / `ProjectDBManager` (`yggdrasil/couchdb/`) extend it as bare handlers bound to the `yggdrasil` coordination database and the external `projects` database.
- The CouchDB internal-storage backend (plan store, checkpoint store, ops sink, bundle builder) lives in `yggdrasil/storage/couchdb/`; the SQLite backend is `yggdrasil/storage/sqlite.py`.

### CLI

Entry point is `yggdrasil.cli:main` (`yggdrasil` console script). `yggdrasil daemon` runs watchers indefinitely (guarded by a `DaemonLock`); `yggdrasil run-doc <DOC_ID>` processes one document (`-m` forces manual HPC submission); `--dev` enables dev mode and debug logging.

## Conventions

- **Docstrings**: Google style, consistently applied — classes with several fields get an `Attributes:` section; methods document `Args:` / `Returns:` / `Raises:`; even private helpers get at least a one-liner. See `yggdrasil/daemon/lock.py` or `yggdrasil/watchers/backends/base.py` for the canonical shape.
- **Logging**: `custom_logger(name)` from `yggdrasil.logging_utils`; in classes: `self._logger = logger or custom_logger(f"{__name__}.{type(self).__name__}")`. Process-wide logging setup (level names, third-party logger levels, handlers) happens only in `configure_logging()`, which the CLI calls; importing a module must not change logging state.
- Prefer explicit construction + dependency injection over singletons (especially DB handlers/managers).
- Python ≥3.11: use `X | Y` unions, including in `isinstance` (ruff UP rules enforce this).
- Adding a watcher = adding a `WatchSpec` to a realm descriptor (with `filter_expr`, `build_scope()`, `build_payload()`); no registration in core setup code needed.
- **Doc references**: docstrings, comments and docs never cite "the PRD", "PRD §N", plan phases or acceptance-criterion numbers, since several PRDs exist. Explain the behavior itself, or name the source by path (`docs/design/prds/<name>.md`). Write it as an explanation of how something works, what needs doing, or what was done, not as instructions to the reader.
- **Known gaps**: a docstring, comment or doc that mentions a known limitation describes the limitation itself: what is missing and what a fix has to do. The tech-debt ledger (`docs/TECH_DEBT_LEDGER.md`) is a local, untracked file, so tracked files do not cite it or its entry numbers, except where the entry is needed to carry out a fix. When a gap is resolved, the same change updates every docstring, comment and doc that describes it, so none still describes a limitation that no longer exists.
