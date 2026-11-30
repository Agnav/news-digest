#!/usr/bin/env python3
"""Backfill articles that normal ingestion skipped as stale.

Normal ingestion drops entries published before ``now - max_age_days``
(three days by default; ``max_age_days`` lives on the ``sources`` row, not in
``source.yaml``). A backfill re-fetches the same feeds and imports whatever
they still carry, deduplicated exactly like normal ingestion: rows are matched
on ``(source_id, external_id)``, missing ones inserted, changed ones updated,
nothing deleted.

The request is always unconditional. A ``304 Not Modified`` would give us no
body, and that body is the whole point, so ``If-None-Match`` is not sent. The
ETag returned by the (200) response is still stored, so the next normal run
goes back to conditional fetching.

``max_age_days`` is left untouched: a backfill does not widen the window used
by future ingestion runs.

Usage:
    uv run python scripts/backfill.py                      # everything the feeds offer
    uv run python scripts/backfill.py --days 90
    uv run python scripts/backfill.py --since 2026-01-01
    uv run python scripts/backfill.py --only indian_express_tvm --dry-run
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path

from newsdigest.config import DEFAULT_SOURCE, load_sources
from newsdigest.db import get_session, init_db
from newsdigest.pipeline.ingestion.ingest import build_feeds, ingest_feed, now_utc


def cutoff_from(args: argparse.Namespace) -> datetime:
    """Lower bound for entry publication; ``datetime.min`` means 'everything'."""
    if args.since is not None:
        return datetime.combine(args.since, time.min)
    if args.days is not None:
        return now_utc() - timedelta(days=args.days)
    return datetime.min


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--source",
        type=Path,
        default=DEFAULT_SOURCE,
        help=f"source registry file (default: {DEFAULT_SOURCE})",
    )
    parser.add_argument(
        "--only",
        action="append",
        metavar="KEY",
        help="backfill only this source key (repeatable)",
    )
    window = parser.add_mutually_exclusive_group()
    window.add_argument(
        "--days",
        type=int,
        metavar="N",
        help="backfill entries published in the last N days (default: all of them)",
    )
    window.add_argument(
        "--since",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="backfill entries published on or after this date",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="fetch and report without writing to the database",
    )
    args = parser.parse_args()

    cutoff = cutoff_from(args)
    init_db()
    yaml_sources = load_sources(args.source)

    failures = 0
    with get_session() as session:
        feeds, problems, disabled = build_feeds(yaml_sources, session, set(args.only or []) or None)

        if problems:
            for problem in problems:
                print(f"ERROR: {problem}", file=sys.stderr)
            return 1
        if args.only and not feeds and not disabled:
            print(f"ERROR: none of {sorted(args.only)} matched a source", file=sys.stderr)
            return 1

        for key in disabled:
            print(f"skip    {key} (disabled in the sources table)")
        if not feeds:
            print("Nothing to backfill.")
            return 0

        print(
            "backfill window: "
            + ("all entries" if cutoff == datetime.min else f"published since {cutoff:%Y-%m-%d %H:%M} UTC")
        )

        for feed in feeds:
            stats, error = ingest_feed(
                session,
                feed,
                cutoff=cutoff,
                dry_run=args.dry_run,
                conditional=False,
            )
            if error:
                failures += 1
                print(f"error   {feed.key}: {error}")
                continue
            print(
                f"backfill {feed.key}: {stats.new} new, {stats.updated} updated, "
                f"{stats.unchanged} unchanged, {stats.stale} stale, "
                f"{stats.duplicate} duplicate, {stats.no_id} without id"
            )

    verb = "Would write" if args.dry_run else "Wrote"
    print(f"{verb} changes for {len(feeds)} feed(s); {failures} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
