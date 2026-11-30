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

from newsdigest.pipeline import USER_AGENT
from newsdigest.pipeline.extraction.extract_article import ACCEPT, TIMEOUT, extract_text
from newsdigest.pipeline.extraction.fetch_status import FETCH_SUCCESS, classify_response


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
    fetch_status = classify_response(response)
    print(f"FETCH    {fetch_status}")
    for name, value in response.headers.items():
        print(f"  {name}: {value}")
    print()

    if fetch_status != FETCH_SUCCESS:
        print(f"ERROR: fetch classified as {fetch_status}", file=sys.stderr)
        return 1

    text = extract_text(response.content, str(response.url))
    if not text:
        print("(no readable text extracted)")
        return 1

    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
