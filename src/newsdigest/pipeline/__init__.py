"""Pipeline stages.

Each stage lives in its own feature folder (``ingestion/``, ``extraction/``,
and future ``clustering/``, ``summarization/``, ``digest/``). A stage folder
holds one runnable CLI module plus its own helpers, and imports across stages
should go through their public modules, never by reaching into another stage's
internals.

Shared pipeline-wide constants (the HTTP user agent used by every stage that
fetches pages) live here so stages don't depend on each other.
"""

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)

__all__ = ["USER_AGENT"]
