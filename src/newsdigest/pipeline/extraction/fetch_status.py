"""Classify how an article fetch went.

The result is stored in ``articles.fetch_status`` and explains *why* a fetch
failed. HTTP codes alone are not enough: sites return 200 for CAPTCHA walls,
serve JSON/XML where HTML is expected, or return a valid article-shaped page
that is actually a CDN block notice.

Statuses::

    success           usable HTML article page
    blocked           access denied, CDN restriction, CAPTCHA/challenge page
    rate_limited      request throttled (429, or a "too many requests" page)
    not_found         article gone (404/410)
    server_error      server-side HTTP error (5xx)
    network_error     connection, TLS or timeout failure (no response at all)
    invalid_response  a response, but not usable HTML/article content

Signatures are checked in this order: status code, content type, blocked and
rate-limit markers (title first, then body), body size, then whether the HTML
resembles an article at all.
"""

from __future__ import annotations

import re

import httpx

FETCH_SUCCESS = "success"
FETCH_BLOCKED = "blocked"
FETCH_RATE_LIMITED = "rate_limited"
FETCH_NOT_FOUND = "not_found"
FETCH_SERVER_ERROR = "server_error"
FETCH_NETWORK_ERROR = "network_error"
FETCH_INVALID_RESPONSE = "invalid_response"

HTML_TYPES = frozenset({"text/html", "application/xhtml+xml"})

# An article page is comfortably larger and wordier than a block notice or a
# redirect stub. Tuned against the sources in source.yaml rather than guessed
# from nothing: real article pages here are tens of KB.
MIN_BODY_BYTES = 500
MIN_TEXT_CHARS = 200
MIN_PARAGRAPHS = 2

TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_SCRIPT_STYLE_RE = re.compile(r"<(script|style)\b[^>]*>.*?</\1>", re.IGNORECASE | re.DOTALL)
_TAG_RE = re.compile(r"<[^>]+>")

# Matched against <title> only: article titles rarely read exactly like these,
# and a challenge/denial page almost always does.
BLOCKED_TITLE_MARKERS = (
    "access denied",
    "403 forbidden",
    "attention required",
    "just a moment",
    "request blocked",
    "you have been blocked",
    "security check",
    "are you a robot",
    "verify you are human",
    "pardon our interruption",
    "bot verification",
    "ddos-guard",
    "web application firewall",
)
RATE_LIMIT_TITLE_MARKERS = (
    "too many requests",
    "rate limit",
    "429",
)

# Matched against the whole document. Deliberately specific markers that only
# appear on block/challenge pages, so ordinary prose about CAPTCHAs or Cloudflare
# does not trip them.
BLOCKED_BODY_MARKERS = (
    "cf-error-details",
    "/cdn-cgi/challenge-platform",
    "cf_chl_opt",
    "g-recaptcha",
    "h-captcha",
    "cf-turnstile",
    "captcha-delivery.com",
    "_incapsula_resource",
    "incapsula incident id",
    "sucuri website firewall",
    "ddos-guard",
)


def _title(html: str) -> str:
    match = TITLE_RE.search(html)
    return " ".join(match.group(1).split()).lower() if match else ""


def visible_text(html: str) -> str:
    """Rough text content: comments, scripts and tags stripped, whitespace folded."""
    html = _COMMENT_RE.sub(" ", html)
    html = _SCRIPT_STYLE_RE.sub(" ", html)
    return " ".join(_TAG_RE.sub(" ", html).split())


def looks_like_article(html: str) -> bool:
    """Cheap sanity check: an HTML root, real prose, and paragraph structure."""
    lowered = html.lower()
    if "<html" not in lowered:
        return False
    if len(visible_text(html)) < MIN_TEXT_CHARS:
        return False
    paragraph_count = lowered.count("<p")
    return "<article" in lowered or "<main" in lowered or paragraph_count >= MIN_PARAGRAPHS


def _decode(response: httpx.Response) -> str | None:
    try:
        return response.text
    except (UnicodeDecodeError, LookupError):
        try:
            return response.content.decode("utf-8", "replace")
        except Exception:
            return None


def classify_response(response: httpx.Response) -> str:
    """Map a fetched response onto one of the ``FETCH_*`` statuses."""
    code = response.status_code

    if code in (401, 403, 451):
        return FETCH_BLOCKED
    if code == 429:
        return FETCH_RATE_LIMITED
    if code in (404, 410):
        return FETCH_NOT_FOUND
    if 500 <= code <= 599:
        return FETCH_SERVER_ERROR
    if code >= 400:
        return FETCH_INVALID_RESPONSE

    content_type = response.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()
    if media_type and media_type not in HTML_TYPES:
        return FETCH_INVALID_RESPONSE

    html = _decode(response)
    if html is None:
        return FETCH_INVALID_RESPONSE
    lowered = html.lower()

    title = _title(lowered)
    if any(marker in title for marker in BLOCKED_TITLE_MARKERS):
        return FETCH_BLOCKED
    if any(marker in title for marker in RATE_LIMIT_TITLE_MARKERS):
        return FETCH_RATE_LIMITED
    if any(marker in lowered for marker in BLOCKED_BODY_MARKERS):
        return FETCH_BLOCKED

    if not media_type and "<html" not in lowered:
        return FETCH_INVALID_RESPONSE
    if len(response.content) < MIN_BODY_BYTES:
        return FETCH_INVALID_RESPONSE
    if not looks_like_article(html):
        return FETCH_INVALID_RESPONSE

    return FETCH_SUCCESS
