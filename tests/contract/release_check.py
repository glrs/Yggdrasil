"""The release check: no unreleased breaking change under a released family.

A breaking change of a document can be in the code before the release that
makes it public, while planning still writes the family that an earlier
release published. Released under that family, the change would give an old
family number a new meaning. This check reports such a change on its way into
``dev`` or ``main``, or under a tag.

**The note.** ``tests/contract/unreleased_breaking_changes.toml`` lists those
changes, one ``[[change]]`` table each::

    [[change]]
    kind = "plan_document"
    released_family = 1
    summary = "What changes for a person who relies on that family."

``kind`` is a document kind of ``CURRENT_FAMILIES``; ``released_family`` is
the released family of that kind the change is incompatible with, an integer
of at least 1; ``summary`` is a non-empty string. An absent file, or one with
no ``[[change]]`` table, lists no change. The reader is strict: anything else
in the file makes the note unreadable, and so does a link at the note's path
whose target is missing, so a mistyped or misplaced note can never pass as an
absent or empty one.

**The rule.** A change is *held* while planning still writes its released
family, that is, while ``CURRENT_FAMILIES[kind] == released_family``. The
check fails while any change is held. Once planning writes a new family of
that kind, the change no longer counts, whether or not its entry has been
removed by then.

Run it from the repository root::

    python -m tests.contract.release_check

It exits 0 when no change is held, 1 when at least one is, and 2 when the
check could not run: the note is unreadable, or the command line is wrong.

**Where it runs.** ``.github/workflows/release-check.yml`` runs it for a pull
request into ``dev`` or ``main``, and for every tag pushed. It does not run
for a pull request into a release branch, where an unreleased breaking change
belongs. Two facts about GitHub bound what that workflow shows:

- For a pull request, GitHub takes the workflow file from the pull request's
  merge commit. A pull request between two branches that both lack the file
  runs no release check at all, and shows neither red nor green. One whose
  head has the file does run it.
- For a tag, the file is taken from the tagged commit, and the run starts
  after the tag exists.

The check reports and prevents nothing: a red check leaves a pull request as
mergeable as before, and a tag is checked only once it exists. What a red
check asks of a person is in ``tests/contract/documents/README.md``,
"Releasing a baseline".
"""

from __future__ import annotations

import argparse
import sys
import tomllib
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from yggdrasil.contract import CURRENT_FAMILIES

# The repository's root, against which paths are shown.
ROOT = Path(__file__).resolve().parents[2]

# The note of unreleased breaking changes.
NOTE = Path(__file__).resolve().parent / "unreleased_breaking_changes.toml"

# The keys of one [[change]] table, all required.
KEYS = ("kind", "released_family", "summary")


@dataclass(frozen=True)
class Change:
    """One unreleased breaking change, as the note records it.

    Attributes:
        kind: The document kind the change concerns.
        released_family: The released family of that kind that the change is
            incompatible with.
        summary: What changes for a person who relies on that family.
    """

    kind: str
    released_family: int
    summary: str


class NoteError(Exception):
    """The note cannot be read as a list of changes."""


def read_note(path: Path, kinds: Collection[str]) -> tuple[Change, ...]:
    """Read the note's changes, in the order the note lists them.

    Args:
        path: The note.
        kinds: The document kinds a change may concern.

    Returns:
        tuple[Change, ...]: The changes; none when nothing is at the path, or
        the file has no ``[[change]]`` table.

    Raises:
        NoteError: Something is at the path and is not a note: a link whose
            target does not exist, or a file that cannot be opened, is not
            valid TOML, has a top-level key other than ``change``, has a
            ``change`` that is not an array of tables, or has an entry that
            is incomplete, has an unknown key or a value of the wrong kind.
    """
    shown = display(path)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as error:
        if not path.is_symlink():
            return ()
        raise NoteError(
            f"{shown} cannot be opened: it is a link whose target does not exist"
        ) from error
    except (OSError, UnicodeDecodeError) as error:
        raise NoteError(f"{shown} cannot be opened: {error}") from error
    try:
        content = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise NoteError(f"{shown} is not valid TOML: {error}") from error
    unknown = sorted(set(content) - {"change"})
    if unknown:
        raise NoteError(
            f"{shown} has the top-level key(s) {', '.join(map(repr, unknown))}; "
            "the only one allowed is 'change', written as [[change]] tables"
        )
    entries = content.get("change", [])
    if not isinstance(entries, list) or not all(
        isinstance(entry, dict) for entry in entries
    ):
        raise NoteError(
            f"{shown}: 'change' must be an array of tables, each written as "
            "[[change]]"
        )
    return tuple(
        _change(f"{shown}, change {number}", entry, kinds)
        for number, entry in enumerate(entries, start=1)
    )


def _change(where: str, entry: dict[str, object], kinds: Collection[str]) -> Change:
    """Check one ``[[change]]`` table and make it a change.

    Args:
        where: The note and the entry's number, for a message.
        entry: The table as TOML parsed it.
        kinds: The document kinds a change may concern.

    Returns:
        Change: The entry.

    Raises:
        NoteError: A key is missing or unknown, or a value is of the wrong
            kind.
    """
    missing = [key for key in KEYS if key not in entry]
    if missing:
        raise NoteError(f"{where}: missing key(s) {', '.join(map(repr, missing))}")
    unknown = sorted(set(entry) - set(KEYS))
    if unknown:
        raise NoteError(f"{where}: unknown key(s) {', '.join(map(repr, unknown))}")
    kind = entry["kind"]
    if not isinstance(kind, str) or kind not in kinds:
        raise NoteError(
            f"{where}: 'kind' is {kind!r}; it must be one of "
            f"{', '.join(map(repr, sorted(kinds)))}"
        )
    family = entry["released_family"]
    if isinstance(family, bool) or not isinstance(family, int) or family < 1:
        raise NoteError(
            f"{where}: 'released_family' is {family!r}; it must be an integer "
            "of at least 1"
        )
    summary = entry["summary"]
    if not isinstance(summary, str) or not summary.strip():
        raise NoteError(
            f"{where}: 'summary' is {summary!r}; it must be a non-empty string"
        )
    return Change(kind=kind, released_family=family, summary=summary)


def held(changes: Sequence[Change], families: Mapping[str, int]) -> tuple[Change, ...]:
    """The changes whose released family planning still writes.

    Args:
        changes: The note's changes.
        families: The family planning writes, per kind.

    Returns:
        tuple[Change, ...]: Each change with
        ``families[change.kind] == change.released_family``, in note order.
    """
    return tuple(
        change for change in changes if families[change.kind] == change.released_family
    )


def report(
    note: Path,
    changes: Sequence[Change],
    held_changes: Sequence[Change],
    families: Mapping[str, int],
) -> str:
    """Say what the check found, for a person reading a CI log.

    Args:
        note: The note's path.
        changes: Every change the note lists.
        held_changes: The changes among them that are held.
        families: The family planning writes, per kind.

    Returns:
        str: The report, without a final newline.
    """
    shown = display(note)
    if not changes:
        return f"Release check passed: no unreleased breaking change is recorded in {shown}."
    if not held_changes:
        lines = [
            f"Release check passed: {shown} records {len(changes)} breaking "
            "change(s), and planning no longer writes the released family of any:",
            "",
        ]
        for change in changes:
            lines += _described(change, families)
        return "\n".join(lines).rstrip("\n")
    lines = [
        f"Release check FAILED: {shown} records {len(held_changes)} breaking "
        "change(s) under a family that planning still writes and that is "
        "already released:",
        "",
    ]
    for change in held_changes:
        lines += _described(change, families)
    lines += [
        "Do not merge this commit into dev or main, tag it, or publish its "
        "pages: that would release the change(s) under a family that is "
        "already released.",
        "The check passes once planning writes a new family for each kind "
        "listed (CURRENT_FAMILIES in yggdrasil/contract/__init__.py).",
    ]
    return "\n".join(lines)


def _described(change: Change, families: Mapping[str, int]) -> list[str]:
    """The lines that show one change in a report.

    Args:
        change: The change.
        families: The family planning writes, per kind.

    Returns:
        list[str]: Its kind and families, its summary, and a blank line.
    """
    return [
        f"- {change.kind}: incompatible with released family "
        f"{change.released_family}; planning writes family {families[change.kind]}",
        f"  {change.summary}",
        "",
    ]


def display(path: Path) -> str:
    """Show a path relative to the repository's root when it is inside it.

    Only the directories are resolved. A path that is a link is shown by its
    own name, not by its target's.

    Args:
        path: The path.

    Returns:
        str: The path, relative to the root where it can be.
    """
    try:
        return str((path.parent.resolve() / path.name).relative_to(ROOT))
    except ValueError:
        return str(path)


def main(
    argv: Sequence[str] | None = None,
    *,
    note: Path = NOTE,
    families: Mapping[str, int] = CURRENT_FAMILIES,
) -> int:
    """Run the check and print its report.

    Args:
        argv: The command-line arguments; ``sys.argv[1:]`` when None. The
            command takes none but ``--help``.
        note: The note to read.
        families: The family planning writes, per kind.

    Returns:
        int: 0 when no change is held, 1 when at least one is, 2 when the
        note cannot be read.

    Raises:
        SystemExit: For ``--help`` (code 0), and for an argument the command
            does not take (code 2).
    """
    parser = argparse.ArgumentParser(
        prog="python -m tests.contract.release_check",
        description=(
            f"Fail while {display(note)} records a breaking change under a "
            "family that planning still writes. Reports only."
        ),
    )
    parser.parse_args(argv)
    try:
        changes = read_note(note, families.keys())
    except NoteError as error:
        print(
            "Release check FAILED: the note of unreleased breaking changes "
            f"cannot be read, so the check could not run.\n{error}\n"
            "Do not merge this commit into dev or main, tag it, or publish its "
            "pages until the note is fixed and the check passes.",
            file=sys.stderr,
        )
        return 2
    held_changes = held(changes, families)
    print(report(note, changes, held_changes, families))
    return 1 if held_changes else 0


if __name__ == "__main__":
    sys.exit(main())
