"""Extraction pipeline tests: batching, semaphore cap, failure isolation.

Same throwaway-database setup as ``test_ingestion.py``. HTTP is faked by
injecting a client, and ``extract_text`` is patched except in the one test that
exercises real Trafilatura parsing.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import tempfile
from datetime import datetime
from pathlib import Path

_TEMP_DB = Path(tempfile.mkdtemp(prefix="newsdigest-tests-")) / "test.db"
os.environ.setdefault("NEWSDIGEST_DATABASE_URL", f"sqlite:///{_TEMP_DB}")

import httpx
import pytest
from sqlalchemy import select

from newsdigest import db as newsdigest_db
from newsdigest.db import get_session, init_db
from newsdigest.models import Article, Source
from newsdigest.pipeline.extraction import extract_article as ex
from newsdigest.pipeline.extraction import fetch_status as fs


@pytest.fixture(autouse=True)
def temp_database():
    assert "newsdigest-tests-" in newsdigest_db.DATABASE_URL, (
        "refusing to run tests against a non-test database: " + newsdigest_db.DATABASE_URL
    )
    init_db(drop=True)
    yield
    init_db(drop=True)


SAMPLE_HTML = b"""<html><head><title>Kerala story</title></head><body><article>
<h1>Kerala story</h1>
<p>Officials in Thiruvananthapuram said on Friday that the state government would review the proposal before the next assembly session begins.</p>
<p>The minister added that a decision would be announced after consultations with district collectors and the concerned departments.</p>
<p>Opposition parties demanded a statement in the house and said the delay had left residents without clear answers.</p>
</article></body></html>"""


class FakeResponse:
    def __init__(
        self,
        content: bytes = SAMPLE_HTML,
        status: int = 200,
        headers: dict[str, str] | None = None,
    ):
        self.content = content
        self.status_code = status
        self.headers = headers if headers is not None else {"content-type": "text/html; charset=utf-8"}

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", "replace")


class FakeClient:
    """Duck-typed ``httpx.AsyncClient``: records calls, delegates to a handler."""

    def __init__(self, handler=None):
        self.handler = handler or (lambda url: FakeResponse())
        self.calls: list[str] = []

    async def get(self, url: str) -> FakeResponse:
        self.calls.append(url)
        result = self.handler(url)
        if asyncio.iscoroutine(result):
            result = await result
        return result


_EXTERNAL_IDS = itertools.count()


def make_articles(count: int, *, status: str = ex.STATUS_PENDING) -> list[int]:
    with get_session() as session:
        source = session.execute(
            select(Source).where(Source.key == "extract_feed")
        ).scalar_one_or_none()
        if source is None:
            source = Source(
                key="extract_feed",
                name="Extract Feed",
                url="https://example.test/feed.xml",
                language="en",
                scope="state",
                district=None,
            )
            session.add(source)
            session.flush()
        ids = []
        for index in range(count):
            article = Article(
                source_id=source.id,
                external_id=f"e{next(_EXTERNAL_IDS)}",
                url=f"https://example.test/article/{index}",
                title=f"Article {index}",
                fetched_at=datetime(2026, 11, 28),
                published_at=datetime(2026, 11, 20),
                language="en",
                extraction_status=status,
            )
            session.add(article)
            session.flush()
            ids.append(article.id)
    return ids


def rows() -> dict[int, tuple[str, str | None, str | None]]:
    """id -> (extraction_status, fetch_status, text)."""
    with get_session() as session:
        result = session.execute(
            select(Article.id, Article.extraction_status, Article.fetch_status, Article.text)
        ).all()
    return {row.id: (row.extraction_status, row.fetch_status, row.text) for row in result}


def run(client: FakeClient, **kwargs) -> ex.Stats:
    return asyncio.run(ex.extract_pending(client=client, **kwargs))


def test_processes_every_pending_article_in_batches(monkeypatch, capsys):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "extracted body")
    ids = make_articles(25)
    client = FakeClient()

    stats = run(client, batch_size=20, concurrency=2)

    output = capsys.readouterr().out
    assert stats.done == 25
    assert "batch   1: 20 pending article(s)" in output
    assert "batch   2: 5 pending article(s)" in output
    assert "HTTP 200" in output
    assert len(client.calls) == 25
    assert all(rows()[article_id] == ("done", fs.FETCH_SUCCESS, "extracted body") for article_id in ids)


def test_concurrency_is_capped_by_the_semaphore(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")

    class Probe:
        def __init__(self) -> None:
            self.active = 0
            self.peak = 0

        async def __call__(self, url: str) -> FakeResponse:
            self.active += 1
            self.peak = max(self.peak, self.active)
            await asyncio.sleep(0.01)
            self.active -= 1
            return FakeResponse()

    probe = Probe()
    make_articles(10)

    stats = run(FakeClient(probe), batch_size=20, concurrency=3)

    assert stats.done == 10
    assert probe.peak == 3, "the semaphore must allow exactly 3 requests in flight"


def test_one_failed_article_does_not_stop_the_batch(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")
    ids = make_articles(4)

    def handler(url: str):
        if url.endswith("/article/1"):
            raise httpx.ConnectError("boom", request=httpx.Request("GET", url))
        return FakeResponse()

    stats = run(FakeClient(handler), batch_size=20, concurrency=2)

    stored = rows()
    assert (stats.done, stats.failed) == (3, 1)
    assert stored[ids[1]] == ("failed", fs.FETCH_NETWORK_ERROR, None)
    assert all(stored[article_id][0] == "done" for article_id in (ids[0], ids[2], ids[3]))


def test_empty_extraction_marks_the_row_empty(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: None)
    ids = make_articles(2)

    stats = run(FakeClient())

    assert (stats.empty, stats.done) == (2, 0)
    assert all(rows()[article_id] == ("empty", fs.FETCH_SUCCESS, None) for article_id in ids)


def test_http_errors_are_marked_failed(monkeypatch, capsys):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")
    ids = make_articles(1)

    stats = run(FakeClient(lambda url: FakeResponse(status=404)))

    assert stats.failed == 1
    assert rows()[ids[0]] == ("failed", fs.FETCH_NOT_FOUND, None)
    assert "HTTP 404" in capsys.readouterr().out


def test_blocked_response_is_recorded(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")
    ids = make_articles(1)
    blocked = b"<html><head><title>Access Denied</title></head><body></body></html>"

    run(FakeClient(lambda url: FakeResponse(content=blocked, status=403)))

    assert rows()[ids[0]] == ("failed", fs.FETCH_BLOCKED, None)


def test_challenge_page_with_200_is_not_extracted(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "should not be used")
    ids = make_articles(1)
    challenge = b"<html><head><title>Just a moment...</title></head><body></body></html>"

    stats = run(FakeClient(lambda url: FakeResponse(content=challenge)))

    assert stats.failed == 1
    assert rows()[ids[0]] == ("failed", fs.FETCH_BLOCKED, None)


def test_only_pending_rows_are_processed(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "new text")
    done = make_articles(1, status=ex.STATUS_DONE)[0]
    failed = make_articles(1, status=ex.STATUS_FAILED)[0]
    pending = make_articles(1)[0]

    run(FakeClient())

    stored = rows()
    assert stored[pending] == ("done", fs.FETCH_SUCCESS, "new text")
    assert stored[done][0] == "done"
    assert stored[failed] == ("failed", None, None)


def test_terminal_failures_are_not_retried(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")
    make_articles(1)

    def handler(url: str):
        raise httpx.ConnectError("boom", request=httpx.Request("GET", url))

    client = FakeClient(handler)
    first = run(client)
    second = run(client)

    assert first.failed == 1
    assert second.processed == 0
    assert len(client.calls) == 1, "failed rows are terminal until a retry pass exists"


def test_failure_reasons_are_summarised(monkeypatch):
    monkeypatch.setattr(ex, "extract_text", lambda html, url: "text")
    make_articles(3)

    def handler(url: str):
        if url.endswith("/article/0"):
            return FakeResponse(status=403)
        if url.endswith("/article/1"):
            return FakeResponse(status=429)
        return FakeResponse()

    client = FakeClient(handler)
    stats = run(client)

    assert stats.failed == 2
    assert stats.reasons == {"blocked": 1, "rate_limited": 1}


def test_real_trafilatura_extraction():
    make_articles(1)

    stats = run(FakeClient())

    assert stats.done == 1
    text = next(iter(rows().values()))[2]
    assert text is not None and "Thiruvananthapuram" in text
