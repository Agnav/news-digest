#!/usr/bin/env python3
"""Inspect the structure of every feed listed in source.yaml.

For each feed this prints (and saves to a report file):

* the keys exposed by the first entry
* whether id, published_parsed, summary and content are present
* the summary length, with a rough teaser/full-article classification
* feed.version and feed.bozo (plus the bozo exception, if any)

Usage:
    uv run python scripts/rss_structure.py
    uv run python scripts/rss_structure.py --source source.yaml --output rss_structure.txt
"""

from __future__ import annotations

import argparse
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any

import feedparser
import yaml

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = ROOT / "source.yaml"
DEFAULT_OUTPUT = ROOT / "rss_structure.txt"

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
TIMEOUT = 30

# Rough cut-offs used only to label the summary length in the report.
TEASER_MAX = 300
FULL_ARTICLE_MIN = 1000


def load_sources(path: Path) -> list[dict[str, Any]]:
    """Return the source entries from source.yaml."""
    with path.open(encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}

    sources = data.get("sources") or []
    if not isinstance(sources, list):
        raise SystemExit(f"{path}: expected a 'sources' list")

    return [source for source in sources if isinstance(source, dict)]


def feed_url(source: dict[str, Any]) -> str | None:
    """Pull the feed URL out of a source entry."""
    ingestion = source.get("ingestion") or {}
    return ingestion.get("feed_url") or source.get("feed_url")


def fetch(url: str) -> tuple[bytes | None, str | None, str | None]:
    """Download a feed. Returns (body, error, http_status)."""
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, */*",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return response.read(), None, str(response.status)
    except urllib.error.HTTPError as exc:
        return None, f"HTTP {exc.code} {exc.reason}", str(exc.code)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        return None, f"{type(exc).__name__}: {reason}", None


def describe_summary(entry: Any) -> str:
    """Summarise the entry summary (length + rough teaser/full label)."""
    if "summary" not in entry or not entry.summary:
        return "MISSING"

    length = len(entry.summary)
    if length < TEASER_MAX:
        label = "short teaser"
    elif length < FULL_ARTICLE_MIN:
        label = "medium excerpt"
    else:
        label = "likely full article"

    detail = f"{length} chars ({label})"
    if entry.get("summary_detail"):
        detail += f", {entry.summary_detail.get('type', 'unknown type')}"
    return detail


def describe_content(entry: Any) -> str:
    """Summarise entry.content, which feedparser exposes as a list of blocks."""
    if "content" not in entry or not entry.content:
        return "MISSING"

    blocks = entry.content
    lengths = [len(block.get("value") or "") for block in blocks]
    types = ", ".join(block.get("type") or "unknown type" for block in blocks)
    total = sum(lengths)
    if total == 0:
        return f"present but empty ({len(blocks)} block(s), 0 chars, type={types})"
    return f"{len(blocks)} block(s), {total} chars total, type={types}"


def describe_date(entry: Any) -> str:
    """Human-readable published_parsed, when feedparser parsed one."""
    parsed = entry.get("published_parsed")
    if not parsed:
        return "MISSING"
    try:
        return datetime(*parsed[:6]).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return str(parsed)


def presence(entry: Any, key: str) -> str:
    """Report whether a field key exists, separately from being non-empty."""
    if key not in entry:
        return "no (key absent)"
    if not entry.get(key):
        return "yes (empty)"
    return "yes"


def analyse_feed(source: dict[str, Any]) -> list[str]:
    """Build the report lines for one source."""
    source_id = source.get("id") or source.get("name") or "<unnamed>"
    name = source.get("name") or ""
    url = feed_url(source)

    lines = [
        "=" * 78,
        f"{source_id} — {name}".rstrip(" —"),
        f"URL: {url or '<no feed_url>'}",
    ]

    if not url:
        lines.append("ERROR: no ingestion.feed_url for this source")
        return lines

    body, error, status = fetch(url)
    if error or body is None:
        lines.append(f"ERROR: {error}")
        return lines

    feed = feedparser.parse(body)

    lines.extend(
        [
            f"feed.version: {feed.version or '<unknown>'}",
            f"feed.bozo: {feed.bozo}",
        ]
    )
    if feed.bozo and feed.get("bozo_exception"):
        lines.append(f"bozo_exception: {feed.bozo_exception!r}")
    lines.append(f"HTTP status: {status or '<unknown>'}")
    lines.append(f"entries: {len(feed.entries)}")

    if not feed.entries:
        lines.append("No entries found; cannot inspect entry structure.")
        return lines

    entry = feed.entries[0]

    lines.extend(
        [
            "",
            f"First entry: {entry.get('title', '<untitled>')}",
            f"  entry.keys(): {list(entry.keys())}",
            "  Field presence:",
            f"    id               : {presence(entry, 'id')}",
            f"    published_parsed : {presence(entry, 'published_parsed')}"
            f" ({describe_date(entry)})",
            f"    summary          : {presence(entry, 'summary')}",
            f"    content          : {presence(entry, 'content')}",
            f"  summary length: {describe_summary(entry)}",
            f"  content       : {describe_content(entry)}",
        ]
    )

    summary_length = len(entry.get("summary") or "")
    content_length = sum(
        len(block.get("value") or "") for block in entry.get("content") or []
    )
    if summary_length and content_length:
        if content_length > summary_length:
            lines.append(
                f"  note: content is longer than summary "
                f"({content_length} vs {summary_length} chars)"
            )
        elif content_length == summary_length:
            lines.append("  note: content and summary have identical length")
        else:
            lines.append(
                f"  note: summary is longer than content "
                f"({summary_length} vs {content_length} chars)"
            )
    elif summary_length and not content_length:
        lines.append("  note: only summary is populated")
    elif content_length and not summary_length:
        lines.append("  note: only content is populated")
    else:
        lines.append("  note: summary and content are both empty or absent")

    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=DEFAULT_SOURCE,
        help=f"source registry file (default: {DEFAULT_SOURCE})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"report file (default: {DEFAULT_OUTPUT})",
    )
    args = parser.parse_args()

    sources = load_sources(args.source)
    report_lines: list[str] = [
        "RSS feed structure report",
        f"source file: {args.source}",
        f"feeds: {len(sources)}",
        "",
    ]

    failures = 0
    for source in sources:
        lines = analyse_feed(source)
        if any(line.startswith("ERROR:") for line in lines):
            failures += 1
        report_lines.extend(lines)
        report_lines.append("")

    report = "\n".join(report_lines).rstrip() + "\n"
    args.output.write_text(report, encoding="utf-8")
    print(report, end="")
    print(f"\nSaved report to {args.output}")

    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
