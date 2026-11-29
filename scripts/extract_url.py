#!/usr/bin/env python3
"""Fetch one URL, print its response headers and the Trafilatura text.

Debugging aid for a single article -- no database involved.

Usage:
    uv run python scripts/extract_url.py https://example.com/article
"""

from __future__ import annotations

import argparse
import sys

import httpx

from newsdigest.pipeline.extract_article import ACCEPT, TIMEOUT, extract_text
from newsdigest.pipeline.ingest import USER_AGENT


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("url", help="article URL to fetch")
    args = parser.parse_args()

    with httpx.Client(
        headers={"User-Agent": USER_AGENT, "Accept": ACCEPT},
        timeout=TIMEOUT,
        follow_redirects=True,
    ) as client:
        try:
            response = client.get(args.url)
        except httpx.HTTPError as exc:
            print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1

    print(f"URL      {args.url}")
    print(f"STATUS   {response.status_code}")
    for name, value in response.headers.items():
        print(f"  {name}: {value}")
    print()

    if response.status_code >= 400:
        print(f"ERROR: HTTP {response.status_code}", file=sys.stderr)
        return 1

    text = extract_text(response.content, str(response.url))
    if not text:
        print("(no readable text extracted)")
        return 1

    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
