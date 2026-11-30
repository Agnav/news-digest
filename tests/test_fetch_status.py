"""Fetch classification tests: codes plus content type, size and page markers."""

from __future__ import annotations

import httpx
import pytest

from newsdigest.pipeline.extraction import fetch_status as fs

ARTICLE = b"""<html><head><title>Kerala story</title></head><body><article>
<h1>Kerala story</h1>
<p>Officials in Thiruvananthapuram said on Friday that the state government would review the proposal before the next assembly session begins.</p>
<p>The minister added that a decision would be announced after consultations with district collectors and the concerned departments.</p>
<p>Opposition parties demanded a statement in the house and said the delay had left residents without clear answers.</p>
</article></body></html>"""


def response(status: int = 200, content: bytes = ARTICLE, content_type: str | None = "text/html; charset=utf-8"):
    headers = {"content-type": content_type} if content_type else {}
    return httpx.Response(status, content=content, headers=headers)


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (401, fs.FETCH_BLOCKED),
        (403, fs.FETCH_BLOCKED),
        (451, fs.FETCH_BLOCKED),
        (429, fs.FETCH_RATE_LIMITED),
        (404, fs.FETCH_NOT_FOUND),
        (410, fs.FETCH_NOT_FOUND),
        (500, fs.FETCH_SERVER_ERROR),
        (503, fs.FETCH_SERVER_ERROR),
        (400, fs.FETCH_INVALID_RESPONSE),
    ],
)
def test_http_code_mapping(code, expected):
    assert fs.classify_response(response(status=code)) == expected


def test_article_page_is_success():
    assert fs.classify_response(response()) == fs.FETCH_SUCCESS


def test_missing_content_type_is_sniffed():
    assert fs.classify_response(response(content_type=None)) == fs.FETCH_SUCCESS


def test_markup_words_in_prose_are_not_a_block_page():
    body = ARTICLE.replace(
        b"Kerala story</h1>",
        b"Kerala story</h1><p>Cloudflare captcha pages and access denied notices "
        b"are common, officials said, and readers should not confuse them with news.</p>",
        1,
    )
    assert fs.classify_response(response(content=body)) == fs.FETCH_SUCCESS


def test_non_html_content_type_is_invalid():
    assert (
        fs.classify_response(response(content=b'{"error": "nope"}', content_type="application/json"))
        == fs.FETCH_INVALID_RESPONSE
    )


def test_feed_xml_is_invalid():
    body = b"<?xml version='1.0'?><rss><channel><item/></channel></rss>"
    assert (
        fs.classify_response(response(content=body, content_type="application/xml"))
        == fs.FETCH_INVALID_RESPONSE
    )


def test_tiny_body_is_invalid():
    body = b"<html><body><p>hi</p></body></html>"
    assert fs.classify_response(response(content=body)) == fs.FETCH_INVALID_RESPONSE


def test_non_article_page_is_invalid():
    body = (
        b"<html><head><title>Menu</title></head><body><nav>"
        + b"<a href='/section'>link</a>" * 60
        + b"</nav></body></html>"
    )
    assert fs.classify_response(response(content=body)) == fs.FETCH_INVALID_RESPONSE


@pytest.mark.parametrize(
    "body",
    [
        b"<html><head><title>Access Denied</title></head><body><h1>Access Denied</h1></body></html>",
        b"<html><head><title>Just a moment...</title></head><body></body></html>",
        b"<html><head><title>Story</title></head><body>"
        b"<script src='/cdn-cgi/challenge-platform/h/b/orchestrate.js'></script></body></html>",
        b"<html><head><title>Checking your browser</title></head>"
        b"<body><div class='g-recaptcha'></div></body></html>",
    ],
)
def test_block_and_challenge_pages(body):
    assert fs.classify_response(response(content=body)) == fs.FETCH_BLOCKED


def test_rate_limit_title_page():
    body = b"<html><head><title>Too Many Requests</title></head><body></body></html>"
    assert fs.classify_response(response(content=body)) == fs.FETCH_RATE_LIMITED


def test_429_is_rate_limited_even_with_a_body():
    assert fs.classify_response(response(status=429, content=ARTICLE)) == fs.FETCH_RATE_LIMITED
