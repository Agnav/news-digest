#!/usr/bin/env python3
"""Seed (and keep in sync) the `sources` table from source.yaml.

Idempotent: YAML entries are matched to rows by `key`. New keys are inserted,
changed fields are updated, identical rows are left alone. Rows whose key is
no longer in the YAML are never deleted -- only reported.

`district_from`, `has_summary` and `etag` are YAML-only metadata; the Source
model has no columns for them, so they are ignored here. (The ETag *value*
itself lives in `sources.etag` and is written by ingestion, not seeding.)

Usage:
    uv run python scripts/seed_sources.py
    uv run python scripts/seed_sources.py --source source.yaml --dry-run
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from sqlalchemy import select

from newsdigest.config import DEFAULT_SOURCE, load_sources
from newsdigest.db import get_session, init_db
from newsdigest.models import Source

REQUIRED_FIELDS = ("key", "name", "url", "language", "scope")
# source.yaml keys that map onto Source columns.
MAPPED_FIELDS = ("name", "url", "language", "scope", "district", "id_field")
YAML_ONLY_FIELDS = frozenset({"district_from", "has_summary", "etag"})
VALID_SCOPES = ("state", "district")


def validate(sources: list[dict[str, Any]]) -> list[str]:
    """Return human-readable problems; an empty list means the file is usable."""
    problems: list[str] = []
    seen: set[str] = set()

    for index, source in enumerate(sources, start=1):
        label = source.get("key") or source.get("name") or f"entry #{index}"

        missing = [field for field in REQUIRED_FIELDS if not source.get(field)]
        if missing:
            problems.append(f"{label}: missing {', '.join(missing)}")

        key = source.get("key")
        if key:
            if key in seen:
                problems.append(f"{label}: duplicate key {key!r}")
            seen.add(key)

        scope = source.get("scope")
        if scope is not None and scope not in VALID_SCOPES:
            problems.append(f"{label}: scope must be one of {VALID_SCOPES}, got {scope!r}")
        elif scope == "district" and not source.get("district"):
            problems.append(f"{label}: scope is 'district' but no district given")

        unknown = set(source) - set(REQUIRED_FIELDS) - set(MAPPED_FIELDS) - YAML_ONLY_FIELDS
        if unknown:
            problems.append(f"{label}: unknown fields {sorted(unknown)}")

    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=DEFAULT_SOURCE,
        help=f"source registry file (default: {DEFAULT_SOURCE})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="show what would change without writing to the database",
    )
    args = parser.parse_args()

    sources = load_sources(args.source)
    problems = validate(sources)
    if problems:
        for problem in problems:
            print(f"ERROR: {problem}", file=sys.stderr)
        return 1

    init_db()

    created: list[str] = []
    updated: list[tuple[str, dict[str, tuple[Any, Any]]]] = []
    unchanged: list[str] = []

    with get_session() as session:
        existing = {row.key: row for row in session.execute(select(Source)).scalars()}

        for source in sources:
            key = source["key"]
            values = {field: source.get(field) for field in MAPPED_FIELDS}
            row = existing.get(key)

            if row is None:
                created.append(key)
                if not args.dry_run:
                    session.add(Source(key=key, **values))
                continue

            changes = {
                field: (getattr(row, field), new)
                for field, new in values.items()
                if getattr(row, field) != new
            }
            if changes:
                updated.append((key, changes))
                if not args.dry_run:
                    for field, (_old, new) in changes.items():
                        setattr(row, field, new)
            else:
                unchanged.append(key)

        stale = sorted(set(existing) - {source["key"] for source in sources})

    for key in created:
        print(f"insert  {key}")
    for key, changes in updated:
        detail = ", ".join(f"{field}: {old!r} -> {new!r}" for field, (old, new) in changes.items())
        print(f"update  {key}: {detail}")
    for key in unchanged:
        print(f"keep    {key}")
    for key in stale:
        print(f"skip    {key} (not in {args.source.name}; left untouched in the DB)")

    verb = "Would write" if args.dry_run else "Wrote"
    print(
        f"{verb} {len(created)} new, {len(updated)} updated, "
        f"{len(unchanged)} unchanged, {len(stale)} untouched"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
