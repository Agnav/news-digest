"""Extract readable article text for pending rows with Trafilatura.

Works in batches of ``BATCH_SIZE`` pending articles. Inside a batch every
article is its own task; a semaphore caps concurrent HTTP requests at
``CONCURRENCY``, and a freed slot lets the next waiting article start at once.
Each outcome is committed on its own, so a crash mid-run keeps the work already
done.

Two columns are written per article:

``fetch_status`` -- how the request went, from
:mod:`newsdigest.pipeline.extraction.fetch_status`
    (``success``, ``blocked``, ``rate_limited``, ``not_found``, ``server_error``,
    ``network_error``, ``invalid_response``). ``NULL`` until a fetch is made.

``extraction_status`` -- what happened to the text::

    pending --+--> done    (text saved; fetch_status is success)
              +--> empty   (usable HTML, Trafilatura found no article body)
              +--> failed  (fetch_status is not success, or the extractor crashed)

Only ``pending`` rows are picked up, so the others are terminal. Failures are
recorded rather than retried; a retry pass can be added later without changing
the states.

Usage:
    uv run python -m newsdigest.pipeline.extraction.extract_article
    uv run python -m newsdigest.pipeline.extraction.extract_article --batch-size 50 --concurrency 8
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import dataclass, field

import httpx
import trafilatura
from sqlalchemy import select

from newsdigest.db import get_session, init_db
from newsdigest.models import Article
from newsdigest.pipeline import USER_AGENT
from newsdigest.pipeline.extraction.fetch_status import (
    FETCH_NETWORK_ERROR,
    FETCH_SUCCESS,
    classify_response,
)

BATCH_SIZE = 20
CONCURRENCY = 5
TIMEOUT = 30.0
ACCEPT = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"

STATUS_PENDING = "pending"
STATUS_DONE = "done"
STATUS_EMPTY = "empty"
STATUS_FAILED = "failed"


@dataclass
class Stats:
    done: int = 0
    empty: int = 0
    failed: int = 0
    reasons: Counter[str] = field(default_factory=Counter)

    @property
    def processed(self) -> int:
        return self.done + self.empty + self.failed

    def add(self, other: Stats) -> None:
        self.done += other.done
        self.empty += other.empty
        self.failed += other.failed
        self.reasons.update(other.reasons)


def pending_articles(limit: int) -> list[tuple[int, str]]:
    """Return ``(id, url)`` for the next batch, newest first."""
    with get_session() as session:
        rows = session.execute(
            select(Article.id, Article.url)
            .where(Article.extraction_status == STATUS_PENDING)
            .order_by(Article.published_at.desc(), Article.id)
            .limit(limit)
        ).all()
    return [(row.id, row.url) for row in rows]


def save(
    article_id: int,
    status: str,
    fetch_status: str,
    text: str | None = None,
) -> None:
    """Persist one article's outcome in its own transaction."""
    with get_session() as session:
        article = session.get(Article, article_id)
        if article is None:
            return
        article.extraction_status = status
        article.fetch_status = fetch_status
        article.text = text


def extract_text(html: bytes, url: str) -> str | None:
    """Trafilatura wrapper: readable body text, or ``None`` when nothing is found."""
    return trafilatura.extract(
        html,
        url=url,
        include_comments=False,
        include_tables=False,
        favor_precision=True,
    )


async def extract_one(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    article_id: int,
    url: str,
) -> tuple[str, str]:
    """Fetch and extract one article. Returns ``(extraction_status, fetch_status)``."""
    try:
        async with semaphore:
            response = await client.get(url)
    except httpx.RequestError as exc:  # connection, TLS, timeout, too many redirects
        save(article_id, STATUS_FAILED, FETCH_NETWORK_ERROR)
        print(f"extract  {article_id}: failed (network_error: {type(exc).__name__})")
        return STATUS_FAILED, FETCH_NETWORK_ERROR

    fetch_status = classify_response(response)
    if fetch_status != FETCH_SUCCESS:
        save(article_id, STATUS_FAILED, fetch_status)
        print(f"extract  {article_id}: failed (HTTP {response.status_code}, {fetch_status})")
        return STATUS_FAILED, fetch_status

    try:
        # Bytes, not text: Trafilatura detects the encoding itself, which matters
        # for Malayalam pages served as anything other than UTF-8.
        text = await asyncio.to_thread(extract_text, response.content, url)
    except Exception as exc:  # extractor crash should not take down the batch
        save(article_id, STATUS_FAILED, FETCH_SUCCESS)
        print(f"extract  {article_id}: failed (extractor: {type(exc).__name__})")
        return STATUS_FAILED, FETCH_SUCCESS

    if not text:
        save(article_id, STATUS_EMPTY, FETCH_SUCCESS)
        print(f"extract  {article_id}: empty (HTTP {response.status_code}, no readable body)")
        return STATUS_EMPTY, FETCH_SUCCESS

    save(article_id, STATUS_DONE, FETCH_SUCCESS, text)
    print(f"extract  {article_id}: done (HTTP {response.status_code}, {len(text)} chars)")
    return STATUS_DONE, FETCH_SUCCESS


async def process_batch(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    batch: list[tuple[int, str]],
) -> Stats:
    """Run one batch; the semaphore decides how many requests are in flight."""
    outcomes = await asyncio.gather(
        *(extract_one(client, semaphore, article_id, url) for article_id, url in batch)
    )

    stats = Stats()
    for status, fetch_status in outcomes:
        if status == STATUS_DONE:
            stats.done += 1
        elif status == STATUS_EMPTY:
            stats.empty += 1
        else:
            stats.failed += 1
            reason = fetch_status if fetch_status != FETCH_SUCCESS else "extractor"
            stats.reasons[reason] += 1
    return stats


async def extract_pending(
    *,
    batch_size: int = BATCH_SIZE,
    concurrency: int = CONCURRENCY,
    client: httpx.AsyncClient | None = None,
) -> Stats:
    """Process pending articles batch by batch until none are left."""
    semaphore = asyncio.Semaphore(concurrency)
    owns_client = client is None
    if client is None:
        client = httpx.AsyncClient(
            headers={"User-Agent": USER_AGENT, "Accept": ACCEPT},
            timeout=TIMEOUT,
            follow_redirects=True,
        )

    totals = Stats()
    try:
        batch_number = 0
        while True:
            batch = pending_articles(batch_size)
            if not batch:
                break
            batch_number += 1
            print(f"batch   {batch_number}: {len(batch)} pending article(s)")
            stats = await process_batch(client, semaphore, batch)
            totals.add(stats)
            if stats.processed == 0:
                break  # nothing changed, so re-reading the same rows would spin
    finally:
        if owns_client:
            await client.aclose()

    return totals


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
        metavar="N",
        help=f"pending articles per batch (default: {BATCH_SIZE})",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=CONCURRENCY,
        metavar="N",
        help=f"maximum concurrent HTTP requests (default: {CONCURRENCY})",
    )
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")

    init_db()
    totals = asyncio.run(
        extract_pending(batch_size=args.batch_size, concurrency=args.concurrency)
    )

    summary = f"extract: {totals.done} done, {totals.empty} empty, {totals.failed} failed"
    if totals.reasons:
        detail = ", ".join(f"{reason}={count}" for reason, count in totals.reasons.most_common())
        summary += f" ({detail})"
    print(summary)
    return 1 if totals.failed and not totals.done else 0


if __name__ == "__main__":
    raise SystemExit(main())
