# AGENTS.md

Early-stage Kerala news RSS digest, Python 3.13 + `uv` (src layout, `uv_build`).

## Commands

- `uv sync` — install/refresh deps into `.venv` (also updates `uv.lock` after `pyproject.toml` edits).
- `uv add <pkg>` — add a dependency; never hand-edit `uv.lock`.
- `uv run newsdigest` — CLI entrypoint, defined as `newsdigest = "newsdigest:main"` in `pyproject.toml`.
- `uv run python scripts/seed_sources.py` — sync the `sources` table with `source.yaml` (idempotent; `--dry-run` to preview; creates tables if missing; never deletes rows).
- `uv run python -m newsdigest.pipeline.ingestion.ingest` — fetch feeds into `articles` (`--dry-run`, `--only KEY`, `--max-age-days N`, `--source PATH`). Requires the `sources` table to be seeded first.
- `uv run python -m newsdigest.pipeline.extraction.extract_article` — extract text for `pending` articles with Trafilatura (batches of 20, 5 concurrent requests; `--batch-size N`, `--concurrency N`). Writes `text`, `fetch_status` and moves `extraction_status` to `done`/`empty`/`failed`.
- `uv run python scripts/backfill.py` — import entries older than the normal cutoff (default: everything the feed still carries; `--days N`, `--since YYYY-MM-DD`, `--only KEY`, `--dry-run`). Always fetches unconditionally, so a stored ETag can't turn it into a 304.
- `uv run python scripts/extract_url.py <URL>` — debug one article: prints response headers and the Trafilatura text (no database).
- `uv run pytest` — test suite in `tests/` (offline; temp SQLite DB; see below).
- `uv run python -c "..."` / `uv run python path/to/file.py` — there is no bare `python` on PATH; always go through `uv run`.
- No linter, formatter, typechecker, or CI is configured; pytest is the only check.

## Architecture

- **One feature, one folder.** Every pipeline stage is its own folder under `src/newsdigest/pipeline/`: `ingestion/`, `extraction/`, and future stages such as `clustering/`, `summarization/`, `digest/`.
- A stage folder owns its runnable CLI module (`uv run python -m newsdigest.pipeline.<stage>.<module>`) and its stage-specific helpers (e.g. `extraction/fetch_status.py`). Put new stage code in the stage folder instead of adding more top-level modules under `pipeline/`.
- Imports across stages go through the other stage's public module or shared code in `pipeline/__init__.py`; never reach into another stage's private helpers.
- Pipeline-wide constants and conventions (e.g. `USER_AGENT`) live in `src/newsdigest/pipeline/__init__.py`.

## Layout & current state

- `src/newsdigest/__init__.py` — CLI entrypoint (`main()` just prints a greeting).
- `src/newsdigest/models.py` — SQLAlchemy 2.0 ORM models (`Base`, `Source`, `Article`).
- `src/newsdigest/db.py` — engine + session wiring. Use `init_db()` to create tables and `with get_session() as session:` for all queries (commits on success, rolls back on error). DB access is **ORM-only**; don't write raw SQL. Default DB is `newsdigest.db` at the repo root; override with `NEWSDIGEST_DATABASE_URL`.
- `src/newsdigest/config.py` — loads the `source.yaml` registry (`load_sources`, `DEFAULT_SOURCE`); both seeding and ingestion read the registry through it.
- `src/newsdigest/pipeline/ingestion/ingest.py` — feed ingestion CLI. Joins `source.yaml` with `sources` rows, fetches enabled feeds, upserts `Article` rows deduped on `(source_id, external_id)`, never deletes. Feed-only: `text` stays NULL, `extraction_status` stays `pending`; districts come from `district_from` (`tags` matched against a canonical Kerala district list, or the fixed `district` for district-scope feeds).
- `src/newsdigest/pipeline/extraction/extract_article.py` — Trafilatura extraction CLI. Takes `pending` articles in batches of 20, runs each as an asyncio task with a semaphore capping concurrent HTTP requests at 5 (`httpx`), and commits one row at a time. Writes `text`, `fetch_status` (why the fetch did or didn't work) and `extraction_status` (`pending` → `done` | `empty` | `failed`). Only `pending` is selected, so the rest are terminal; failures are not retried yet.
- `src/newsdigest/pipeline/extraction/fetch_status.py` — fetch classification used by extraction: status code, content type, body size, access-denied/CAPTCHA/CDN markers, and an article-shape check. Returns `success`, `blocked`, `rate_limited`, `not_found`, `server_error`, `network_error` or `invalid_response`. Thresholds (`MIN_BODY_BYTES`, `MIN_TEXT_CHARS`, `MIN_PARAGRAPHS`) and marker lists live here; tune them with `scripts/extract_url.py`.
- `src/newsdigest/pipeline/__init__.py` — shared pipeline constants (`USER_AGENT`) and the stage-folder convention (see Architecture). Stages do not import each other's internals.
- `source.yaml` — **source of truth** for feed configuration. Fields: `key`, `name`, `url`, `language`, `scope` (`state`/`district`), `district` (when scope is district), `district_from` (`tags` or `null`), `has_summary`, `id_field`, `etag` (optional; `true` makes ingestion send `If-None-Match` from `sources.etag`).
- `scripts/rss_structure.py` + `rss_structure.txt` — legacy feed-survey tooling. The script is **outdated and unmaintained**, and its report was generated from an older `source.yaml` (different keys/names), so its contents are stale. Keep both on disk; don't delete them or use the script as a schema reference.
- `tests/test_ingestion.py` — ingestion behaviour (dedupe, updates, unchanged feeds, 304s, ETag headers, broken feeds). Replaces `ingest.fetch` with canned RSS; never touches the network.
- `tests/test_registry.py` — `source.yaml` loading/validation, seeding idempotency (never deletes), and the YAML→`Feed` join.
- `tests/test_extraction.py` — extraction batching, semaphore cap (peak concurrency), per-article failure isolation, `empty`/`failed` states, fetch-status persistence, and that terminal rows are not retried. Injects a fake `httpx` client; one test runs real Trafilatura on canned HTML.
- `tests/test_fetch_status.py` — fetch classification: HTTP codes, content type, body size, non-article pages, block/CAPTCHA/challenge markers, and that ordinary prose mentioning Cloudflare/CAPTCHA is not misclassified.
- Tests point `NEWSDIGEST_DATABASE_URL` at a temp SQLite file before importing `newsdigest.db`, and the autouse fixture refuses to run if the URL is not a test database (so `init_db(drop=True)` can't wipe `newsdigest.db`).

## Gotchas

- The legacy script reads `id` / `ingestion.feed_url`, which no longer exist in `source.yaml`; running it now reports "no ingestion.feed_url" for every source and exits non-zero. Do not "fix" `source.yaml` to match it.
- Feed shapes are heterogeneous. The old survey showed some feeds carry only a teaser `summary`, some have an empty `summary`, and some (e.g. Indian Express, Janmabhumi) can have both `summary` and `content` empty. Assume any per-feed field can be missing and re-verify against live feeds rather than trusting `rss_structure.txt`.
- Feed fetching requires network access; there are no live fixtures. The test suite is offline: it monkeypatches `ingest.fetch` with canned RSS bodies.
- Any feed whose `district_from` is null needs its `district` set explicitly when `scope: district`.
- `source.yaml` and the `Source` model do not map 1:1: the YAML has `district_from`/`has_summary`/`etag`, while `Source` has `max_age_days`/`enabled`/`etag` (the last-seen value, written by ingestion). Loading config into the DB must reconcile these explicitly.
- Fetch classification is heuristic, not authoritative: thresholds and marker lists in `pipeline/extraction/fetch_status.py` are tuned against current sources (real article pages are tens of KB). Re-check with `uv run python scripts/extract_url.py <URL>` before changing them.
- `init_db()` adds nullable columns to existing tables (DDL only) because `create_all` never alters them; non-nullable additions need a real migration.

## Workflow

- The repo has **no commits yet**. Ask the user before creating any commit.
- Don't delete existing files (including legacy scripts/reports) unless the user explicitly asks.
