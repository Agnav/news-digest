"""Ingest RSS feeds into the ``articles`` table.

Feed-only pass: entries contribute ``url``, ``title``, ``summary``,
``published_at``, ``topics`` and district metadata. ``text`` stays NULL and
``extraction_status`` stays ``pending`` for a later extraction step.

Feeds come from ``source.yaml`` (via :mod:`newsdigest.config`), joined with
their rows in the ``sources`` table -- run ``scripts/seed_sources.py`` first.
Articles are deduplicated on ``(source_id, external_id)`` and rows are never
deleted or aged out of the database.

Sources that set ``etag: true`` in ``source.yaml`` are fetched conditionally:
the last ETag seen for the feed is stored on its ``sources`` row and sent as
``If-None-Match``, so an unchanged feed answers 304 and costs one request.

Usage:
    uv run python -m newsdigest.pipeline.ingest
    uv run python -m newsdigest.pipeline.ingest --only kaumudi_tvm --dry-run
    uv run python -m newsdigest.pipeline.ingest --max-age-days 7
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import feedparser
from sqlalchemy import select
from sqlalchemy.orm import Session

from newsdigest.config import DEFAULT_SOURCE, load_sources
from newsdigest.db import get_session, init_db
from newsdigest.models import Article, Source

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
TIMEOUT = 30

# Canonical Kerala district keys, lowercase to match source.yaml `district`.
DISTRICTS = (
    "alappuzha",
    "ernakulam",
    "idukki",
    "kannur",
    "kasaragod",
    "kollam",
    "kottayam",
    "kozhikode",
    "malappuram",
    "palakkad",
    "pathanamthitta",
    "thiruvananthapuram",
    "thrissur",
    "wayanad",
)


@dataclass(frozen=True)
class Feed:
    """One feed ready to ingest: YAML config joined with its DB row."""

    key: str
    name: str
    url: str
    language: str
    scope: str
    district: str | None
    district_from: str | None
    id_field: str
    source_id: int
    max_age_days: int
    use_etag: bool
    etag: str | None


@dataclass
class Stats:
    new: int = 0
    updated: int = 0
    unchanged: int = 0
    stale: int = 0
    duplicate: int = 0
    no_id: int = 0
    not_modified: bool = False


@dataclass
class Fetched:
    """Result of one HTTP request: a body, an error, or a 304."""

    body: bytes | None = None
    etag: str | None = None
    not_modified: bool = False
    error: str | None = None


def now_utc() -> datetime:
    """Naive UTC timestamp, matching how datetimes are stored (SQLite drops tz)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def fetch(url: str, etag: str | None = None) -> Fetched:
    """Download a feed, sending ``If-None-Match`` when ``etag`` is given."""
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, */*",
    }
    if etag:
        headers["If-None-Match"] = etag

    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return Fetched(body=response.read(), etag=response.headers.get("ETag"))
    except urllib.error.HTTPError as exc:
        if exc.code == 304:
            return Fetched(not_modified=True)
        return Fetched(error=f"HTTP {exc.code} {exc.reason}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        return Fetched(error=f"{type(exc).__name__}: {reason}")


def external_id(entry: Any, id_field: str) -> str | None:
    """Stable per-feed identifier, falling back to guid then link."""
    value = entry.get(id_field) or entry.get("guid") or entry.get("link")
    return str(value) if value else None


def published_at(entry: Any) -> datetime | None:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if not parsed:
        return None
    try:
        return datetime(*parsed[:6])
    except (TypeError, ValueError):
        return None


def summary_text(entry: Any) -> str | None:
    """Prefer `summary`, fall back to the first `content` block."""
    summary = entry.get("summary")
    if summary:
        return summary
    for block in entry.get("content") or []:
        value = block.get("value")
        if value:
            return value
    return None


def topics(entry: Any) -> list[str] | None:
    terms = [tag.get("term") for tag in entry.get("tags") or [] if tag.get("term")]
    return terms or None


def match_district(term: str) -> str | None:
    """Map a free-form tag onto a canonical district key (conservative: exact)."""
    normalized = term.lower().strip().rstrip(".,")
    if normalized.endswith(" district"):
        normalized = normalized[: -len(" district")].strip()
    return normalized if normalized in DISTRICTS else None


def derive_district(entry: Any, feed: Feed) -> tuple[str | None, str | None]:
    """Return ``(district, district_source)`` for an entry."""
    if feed.scope == "district" and feed.district:
        return feed.district, "source"
    if feed.district_from != "tags":
        return None, None
    for tag in entry.get("tags") or []:
        district = match_district(tag.get("term") or "")
        if district:
            return district, "tags"
    return None, None


def build_feeds(
    yaml_sources: list[dict[str, Any]],
    session: Session,
    only: set[str] | None,
) -> tuple[list[Feed], list[str], list[str]]:
    """Join YAML config with DB rows. Returns (feeds, problems, disabled keys)."""
    rows = {row.key: row for row in session.execute(select(Source)).scalars()}

    feeds: list[Feed] = []
    problems: list[str] = []
    disabled: list[str] = []

    for source in yaml_sources:
        key = source.get("key")
        url = source.get("url")
        if not key or not url:
            problems.append(f"{source.get('name') or '<unnamed>'}: missing key or url in the YAML")
            continue
        if only and key not in only:
            continue

        row = rows.get(key)
        if row is None:
            problems.append(f"{key}: no row in the sources table (run scripts/seed_sources.py)")
            continue
        if not row.enabled:
            disabled.append(key)
            continue

        feeds.append(
            Feed(
                key=key,
                name=source.get("name") or key,
                url=url,
                language=source.get("language") or row.language,
                scope=source.get("scope") or row.scope,
                district=source.get("district") or row.district,
                district_from=source.get("district_from"),
                id_field=source.get("id_field") or row.id_field or "id",
                source_id=row.id,
                max_age_days=row.max_age_days,
                use_etag=bool(source.get("etag")),
                etag=row.etag,
            )
        )

    return feeds, problems, disabled


def ingest_feed(
    session: Session,
    feed: Feed,
    *,
    cutoff: datetime,
    dry_run: bool,
    conditional: bool = True,
) -> tuple[Stats, str | None]:
    """Fetch one feed and upsert its entries. Returns (stats, error).

    ``conditional=False`` skips ``If-None-Match`` so the body is always
    returned -- backfilling needs the entries, and a 304 would omit them.
    A fresh ETag is still stored when the source opts into ETags.
    """
    request_etag = feed.etag if (feed.use_etag and conditional) else None
    fetched = fetch(feed.url, request_etag)

    if fetched.not_modified:
        print(f"fetch   {feed.key}: 304 Not Modified (ETag {request_etag!r})")
        return Stats(not_modified=True), None
    if fetched.error or fetched.body is None:
        return Stats(), fetched.error or "empty response"

    body = fetched.body
    digest = hashlib.sha1(body).hexdigest()[:12]
    print(
        f"fetch   {feed.key}: {now_utc():%Y-%m-%d %H:%M:%S} UTC, "
        f"sha1={digest}, {len(body)} bytes"
    )

    parsed = feedparser.parse(body)
    if parsed.bozo and not parsed.entries:
        return Stats(), f"parse error: {parsed.get('bozo_exception') or 'unknown'}"

    if feed.use_etag and fetched.etag and fetched.etag != feed.etag:
        print(f"etag    {feed.key}: {feed.etag!r} -> {fetched.etag!r}")
        if not dry_run:
            row = session.get(Source, feed.source_id)
            if row is not None:
                row.etag = fetched.etag

    stats = Stats()
    seen: set[str] = set()

    for entry in parsed.entries:
        ext_id = external_id(entry, feed.id_field)
        if not ext_id:
            stats.no_id += 1
            continue
        if ext_id in seen:
            stats.duplicate += 1
            continue
        seen.add(ext_id)

        published = published_at(entry)
        if published is not None and published < cutoff:
            stats.stale += 1
            continue

        district, district_source = derive_district(entry, feed)
        values = {
            "url": entry.get("link") or "",
            "title": entry.get("title") or "",
            "summary": summary_text(entry),
            "published_at": published,
            "language": feed.language,
            "district": district,
            "district_source": district_source,
            "topics": topics(entry),
        }

        row = session.execute(
            select(Article).where(
                Article.source_id == feed.source_id,
                Article.external_id == ext_id,
            )
        ).scalar_one_or_none()

        if row is None:
            stats.new += 1
            if not dry_run:
                session.add(
                    Article(
                        source_id=feed.source_id,
                        external_id=ext_id,
                        fetched_at=now_utc(),
                        **values,
                    )
                )
            continue

        changes = {
            field: (getattr(row, field), new)
            for field, new in values.items()
            if getattr(row, field) != new
        }
        if changes:
            stats.updated += 1
            detail = ", ".join(
                f"{field}: {old!r} -> {new!r}" for field, (old, new) in changes.items()
            )
            print(f"update  {feed.key}: {ext_id}: {detail}")
            if not dry_run:
                for field, (_old, new) in changes.items():
                    setattr(row, field, new)
                row.fetched_at = now_utc()
        else:
            stats.unchanged += 1

    return stats, None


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
        help="ingest only this source key (repeatable)",
    )
    parser.add_argument(
        "--max-age-days",
        type=int,
        metavar="N",
        help="override every source's max_age_days for this run",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="fetch and report without writing to the database",
    )
    args = parser.parse_args()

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
            print("Nothing to ingest.")
            return 0

        for feed in feeds:
            days = args.max_age_days if args.max_age_days is not None else feed.max_age_days
            cutoff = now_utc() - timedelta(days=days)
            stats, error = ingest_feed(session, feed, cutoff=cutoff, dry_run=args.dry_run)
            if error:
                failures += 1
                print(f"error   {feed.key}: {error}")
                continue
            if stats.not_modified:
                print(f"ingest  {feed.key}: not modified, nothing to do")
                continue
            print(
                f"ingest  {feed.key}: {stats.new} new, {stats.updated} updated, "
                f"{stats.unchanged} unchanged, {stats.stale} stale, "
                f"{stats.duplicate} duplicate, {stats.no_id} without id"
            )

    verb = "Would write" if args.dry_run else "Wrote"
    print(f"{verb} changes for {len(feeds)} feed(s); {failures} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
