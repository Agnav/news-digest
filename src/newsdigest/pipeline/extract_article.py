"""Extract readable article text for pending rows with Trafilatura.

Works in batches of ``BATCH_SIZE`` pending articles. Inside a batch every
article is its own task; a semaphore caps concurrent HTTP requests at
``CONCURRENCY``, and a freed slot lets the next waiting article start at once.
Each outcome is committed on its own, so a crash mid-run keeps the work already
done.

State machine (``articles.extraction_status``)::

    pending --+--> done    (text saved)
              +--> empty   (page fetched, Trafilatura found no article body)
              +--> failed  (network/HTTP error or extraction crash)

Only ``pending`` rows are picked up, so the other three are terminal. Failures
are recorded rather than retried; a retry pass can be added later without
changing the states.

Usage:
    uv run python -m newsdigest.pipeline.extract_article
    uv run python -m newsdigest.pipeline.extract_article --batch-size 50 --concurrency 8
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass

import httpx
import trafilatura
from sqlalchemy import select

from newsdigest.db import get_session, init_db
from newsdigest.models import Article
from newsdigest.pipeline.ingest import USER_AGENT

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

    @property
    def processed(self) -> int:
        return self.done + self.empty + self.failed

    def add(self, other: Stats) -> None:
        self.done += other.done
        self.empty += other.empty
        self.failed += other.failed


def pending_articles(limit: int) -> list[tuple[int, str]]:
    """Return ``(id, url)`` for the next batch, newest first."""
    with get_session() as session:
        rows = session.execute(
            select(Article.id, Article.url)
            .where(Article.extraction_status == STATUS_DONE)
            .order_by(Article.published_at.desc(), Article.id)
            .limit(limit)
        ).all()
    return [(row.id, row.url) for row in rows]


def save(article_id: int, status: str, text: str | None = None) -> None:
    """Persist one article's outcome in its own transaction."""
    with get_session() as session:
        article = session.get(Article, article_id)
        if article is None:
            return
        article.extraction_status = status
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
) -> str:
    """Fetch and extract one article. Returns its terminal status; never raises."""
    http_status: int | None = None
    try:
        async with semaphore:
            response = await client.get(url)
        http_status = response.status_code
        response.raise_for_status()
        # Bytes, not text: Trafilatura detects the encoding itself, which matters
        # for Malayalam pages served as anything other than UTF-8.
        text = await asyncio.to_thread(extract_text, response.content, url)
    except Exception as exc:  # HTTP, TLS, decoding and extractor errors alike
        save(article_id, STATUS_FAILED)
        reason = f"HTTP {http_status}" if http_status is not None else type(exc).__name__
        message = str(exc).splitlines()[0] if str(exc) else ""
        print(f"extract  {article_id}: failed ({reason}: {message})")
        return STATUS_FAILED

    if not text:
        save(article_id, STATUS_EMPTY)
        print(f"extract  {article_id}: empty (HTTP {http_status}, no readable body)")
        return STATUS_EMPTY

    save(article_id, STATUS_DONE, text)
    print(f"extract  {article_id}: done (HTTP {http_status}, {len(text)} chars)")
    return STATUS_DONE


async def process_batch(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    batch: list[tuple[int, str]],
) -> Stats:
    """Run one batch; the semaphore decides how many requests are in flight."""
    statuses = await asyncio.gather(
        *(extract_one(client, semaphore, article_id, url) for article_id, url in batch)
    )

    stats = Stats()
    for status in statuses:
        if status == STATUS_DONE:
            stats.done += 1
        elif status == STATUS_EMPTY:
            stats.empty += 1
        else:
            stats.failed += 1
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
    print(f"extract: {totals.done} done, {totals.empty} empty, {totals.failed} failed")
    return 1 if totals.failed and not totals.done else 0


if __name__ == "__main__":
    raise SystemExit(main())
