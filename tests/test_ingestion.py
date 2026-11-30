"""Ingestion behaviour, tested offline against canned feed bodies.

``newsdigest.db`` builds its engine at import time from
``NEWSDIGEST_DATABASE_URL``, so that variable is pointed at a throwaway SQLite
file before any ``newsdigest`` import. If it already points somewhere else, the
autouse fixture refuses to run rather than dropping real tables.

No network is used: ``ingest.fetch`` is replaced with canned bodies, while
``feedparser`` still parses real RSS, so the parsing path stays exercised.
"""

from __future__ import annotations

import os
import sys
import tempfile
import urllib.error
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from xml.sax.saxutils import escape

_TEMP_DB = Path(tempfile.mkdtemp(prefix="newsdigest-tests-")) / "test.db"
os.environ.setdefault("NEWSDIGEST_DATABASE_URL", f"sqlite:///{_TEMP_DB}")

import pytest
import yaml
from sqlalchemy import func, select

from newsdigest import db as newsdigest_db
from newsdigest.db import get_session, init_db
from newsdigest.models import Article, Source
from newsdigest.pipeline.ingestion import ingest


@pytest.fixture(autouse=True)
def temp_database():
    assert "newsdigest-tests-" in newsdigest_db.DATABASE_URL, (
        "refusing to run tests against a non-test database: " + newsdigest_db.DATABASE_URL
    )
    init_db(drop=True)
    yield
    init_db(drop=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def cutoff() -> datetime:
    """Same default window the CLI uses (``max_age_days = 3``)."""
    return now_utc() - timedelta(days=3)


def item(guid: str, title: str, *, summary: str | None = None) -> dict[str, str | None]:
    return {
        "guid": guid,
        "title": title,
        "link": f"https://example.test/{guid}",
        "summary": summary,
        "published": format_datetime(datetime.now(timezone.utc)),
    }


def rss(*items: dict[str, str | None]) -> bytes:
    """Build a minimal RSS 2.0 document from :func:`item` dicts."""
    entries = "".join(
        "<item>"
        f"<guid>{escape(entry['guid'])}</guid>"
        f"<title>{escape(entry['title'])}</title>"
        f"<link>{escape(entry['link'])}</link>"
        f"<pubDate>{escape(entry['published'])}</pubDate>"
        + (f"<description>{escape(entry['summary'])}</description>" if entry["summary"] else "")
        + "</item>"
        for entry in items
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<rss version="2.0"><channel><title>Test</title>{entries}</channel></rss>'
    ).encode()


def make_source(**overrides) -> Source:
    values: dict[str, object] = {
        "key": "test_feed",
        "name": "Test Feed",
        "url": "https://example.test/feed.xml",
        "language": "en",
        "scope": "state",
        "district": None,
    }
    values.update(overrides)
    with get_session() as session:
        row = Source(**values)
        session.add(row)
    return row


def make_feed(source: Source, *, use_etag: bool = False, etag: str | None = None) -> ingest.Feed:
    return ingest.Feed(
        key=source.key,
        name=source.name,
        url=source.url,
        language=source.language,
        scope=source.scope,
        district=source.district,
        district_from=None,
        id_field=source.id_field,
        source_id=source.id,
        max_age_days=source.max_age_days,
        use_etag=use_etag,
        etag=etag,
    )


def ingest_once(monkeypatch, feed: ingest.Feed, body: bytes) -> ingest.Stats:
    """Run one ingestion pass in its own session, like a separate CLI run."""
    monkeypatch.setattr(ingest, "fetch", lambda url, etag=None: ingest.Fetched(body=body))
    with get_session() as session:
        stats, error = ingest.ingest_feed(session, feed, cutoff=cutoff(), dry_run=False)
    assert error is None
    return stats


def article_count(source_id: int) -> int:
    with get_session() as session:
        return session.execute(
            select(func.count()).select_from(Article).where(Article.source_id == source_id)
        ).scalar_one()


def only_article(source_id: int) -> Article:
    with get_session() as session:
        return session.execute(select(Article).where(Article.source_id == source_id)).scalar_one()


def stored_etag(source_id: int) -> str | None:
    with get_session() as session:
        return session.get(Source, source_id).etag


def test_running_ingestion_twice_creates_no_duplicates(monkeypatch):
    source = make_source()
    feed = make_feed(source)
    body = rss(item("a1", "First story"), item("a2", "Second story"))

    first = ingest_once(monkeypatch, feed, body)
    second = ingest_once(monkeypatch, feed, body)

    assert (first.new, first.updated) == (2, 0)
    assert (second.new, second.updated, second.unchanged) == (0, 0, 2)
    assert article_count(source.id) == 2


def test_existing_article_is_updated_not_reinserted(monkeypatch):
    source = make_source()
    feed = make_feed(source)

    ingest_once(monkeypatch, feed, rss(item("a1", "Old title", summary="old summary")))
    stats = ingest_once(monkeypatch, feed, rss(item("a1", "New title", summary="new summary")))

    assert (stats.new, stats.updated) == (0, 1)
    assert article_count(source.id) == 1

    row = only_article(source.id)
    assert row.title == "New title"
    assert row.summary == "new summary"


def test_unchanged_feed_is_handled_correctly(monkeypatch):
    source = make_source()
    feed = make_feed(source)
    body = rss(item("a1", "One"), item("a2", "Two"))

    ingest_once(monkeypatch, feed, body)
    stats = ingest_once(monkeypatch, feed, body)

    assert (stats.new, stats.updated, stats.unchanged) == (0, 0, 2)
    assert article_count(source.id) == 2


def test_not_modified_response_is_skipped(monkeypatch):
    source = make_source(etag='"v1"')
    feed = make_feed(source, use_etag=True, etag=source.etag)
    monkeypatch.setattr(ingest, "fetch", lambda url, etag=None: ingest.Fetched(not_modified=True))

    with get_session() as session:
        stats, error = ingest.ingest_feed(session, feed, cutoff=cutoff(), dry_run=False)

    assert error is None
    assert stats.not_modified is True
    assert article_count(source.id) == 0
    assert stored_etag(source.id) == '"v1"'


def test_fetch_sends_if_none_match_and_reads_response_etag(monkeypatch):
    captured = {}

    class Response:
        headers = {"ETag": '"fresh"'}

        def read(self) -> bytes:
            return b"<rss/>"

        def __enter__(self):
            return self

        def __exit__(self, *exc_info) -> bool:
            return False

    def fake_urlopen(request, timeout):
        captured["request"] = request
        return Response()

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)

    result = ingest.fetch("https://example.test/feed.xml", '"stale"')

    assert result.body == b"<rss/>"
    assert result.etag == '"fresh"'
    assert captured["request"].get_header("If-none-match") == '"stale"'


def test_fetch_treats_304_as_not_modified(monkeypatch):
    def fake_urlopen(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 304, "Not Modified", None, None)

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)

    result = ingest.fetch("https://example.test/feed.xml", '"v1"')

    assert result.not_modified is True
    assert result.body is None
    assert result.error is None


def test_new_etag_is_stored_on_the_source(monkeypatch):
    source = make_source()
    feed = make_feed(source, use_etag=True)
    monkeypatch.setattr(
        ingest,
        "fetch",
        lambda url, etag=None: ingest.Fetched(body=rss(item("a1", "One")), etag='"fresh"'),
    )

    with get_session() as session:
        stats, error = ingest.ingest_feed(session, feed, cutoff=cutoff(), dry_run=False)

    assert error is None
    assert stats.new == 1
    assert stored_etag(source.id) == '"fresh"'


def test_malformed_feed_returns_an_error_instead_of_raising(monkeypatch):
    source = make_source()
    feed = make_feed(source)
    monkeypatch.setattr(ingest, "fetch", lambda url, etag=None: ingest.Fetched(body=b"not a feed"))

    with get_session() as session:
        stats, error = ingest.ingest_feed(session, feed, cutoff=cutoff(), dry_run=False)

    assert (stats.new, stats.updated) == (0, 0)
    assert error is not None and "parse error" in error
    assert article_count(source.id) == 0


def test_broken_feed_does_not_stop_the_ingestion_run(monkeypatch, tmp_path, capsys):
    good = make_source(key="good_feed", url="https://example.test/good.xml")
    broken = make_source(key="broken_feed", url="https://example.test/broken.xml")

    registry = tmp_path / "source.yaml"
    registry.write_text(
        yaml.safe_dump(
            {
                "sources": [
                    {
                        "key": "good_feed",
                        "name": "Good",
                        "url": "https://example.test/good.xml",
                        "language": "en",
                        "scope": "state",
                    },
                    {
                        "key": "broken_feed",
                        "name": "Broken",
                        "url": "https://example.test/broken.xml",
                        "language": "en",
                        "scope": "state",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    def fake_fetch(url, etag=None):
        if url.endswith("broken.xml"):
            return ingest.Fetched(body=b"<not-really-rss>")
        return ingest.Fetched(body=rss(item("g1", "A good story")))

    monkeypatch.setattr(ingest, "fetch", fake_fetch)
    monkeypatch.setattr(sys, "argv", ["ingest", "--source", str(registry)])

    exit_code = ingest.main()
    output = capsys.readouterr()
    printed = output.out + output.err

    assert exit_code == 1, "a failed feed must surface as a non-zero exit code"
    assert "broken_feed" in printed
    assert article_count(good.id) == 1, "the healthy feed must still be ingested"
    assert article_count(broken.id) == 0
