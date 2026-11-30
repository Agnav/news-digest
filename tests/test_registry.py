"""Registry tests: ``source.yaml`` loading, validation, seeding, YAML->Feed join.

Same throwaway-database setup as ``test_ingestion.py`` (see its module docstring).
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

_TEMP_DB = Path(tempfile.mkdtemp(prefix="newsdigest-tests-")) / "test.db"
os.environ.setdefault("NEWSDIGEST_DATABASE_URL", f"sqlite:///{_TEMP_DB}")

import pytest
import yaml
from sqlalchemy import func, select

from newsdigest import db as newsdigest_db
from newsdigest.config import DEFAULT_SOURCE, load_sources
from newsdigest.db import get_session, init_db
from newsdigest.models import Source
from newsdigest.pipeline.ingestion import ingest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import seed_sources  # noqa: E402  (scripts/ is not a package)


@pytest.fixture(autouse=True)
def temp_database():
    assert "newsdigest-tests-" in newsdigest_db.DATABASE_URL, (
        "refusing to run tests against a non-test database: " + newsdigest_db.DATABASE_URL
    )
    init_db(drop=True)
    yield
    init_db(drop=True)


def entry(key: str, **overrides) -> dict:
    """A registry entry that passes validation unless overridden."""
    values: dict[str, object] = {
        "key": key,
        "name": f"{key} name",
        "url": f"https://example.test/{key}.xml",
        "language": "en",
        "scope": "state",
        "district_from": None,
        "has_summary": False,
        "id_field": "id",
    }
    values.update(overrides)
    return values


def write_registry(path: Path, *entries: dict) -> Path:
    path.write_text(yaml.safe_dump({"sources": list(entries)}, sort_keys=False), encoding="utf-8")
    return path


def seed(monkeypatch, path: Path) -> int:
    monkeypatch.setattr(sys, "argv", ["seed_sources.py", "--source", str(path)])
    return seed_sources.main()


def source_count() -> int:
    with get_session() as session:
        return session.execute(select(func.count()).select_from(Source)).scalar_one()


def source_keys() -> set[str]:
    with get_session() as session:
        return set(session.execute(select(Source.key)).scalars())


def test_load_sources_reads_entries(tmp_path):
    path = write_registry(tmp_path / "source.yaml", entry("alpha"), entry("beta"))

    sources = load_sources(path)

    assert [source["key"] for source in sources] == ["alpha", "beta"]


def test_load_sources_accepts_an_empty_file(tmp_path):
    path = tmp_path / "source.yaml"
    path.write_text("", encoding="utf-8")

    assert load_sources(path) == []


def test_load_sources_skips_non_mapping_entries(tmp_path):
    path = tmp_path / "source.yaml"
    path.write_text(yaml.safe_dump({"sources": ["nope", entry("alpha")]}), encoding="utf-8")

    assert [source["key"] for source in load_sources(path)] == ["alpha"]


def test_load_sources_requires_a_mapping(tmp_path):
    path = tmp_path / "source.yaml"
    path.write_text(yaml.safe_dump([entry("alpha")]), encoding="utf-8")

    with pytest.raises(SystemExit):
        load_sources(path)


def test_load_sources_requires_a_sources_list(tmp_path):
    path = tmp_path / "source.yaml"
    path.write_text(yaml.safe_dump({"sources": "nope"}), encoding="utf-8")

    with pytest.raises(SystemExit):
        load_sources(path)


def test_shipped_registry_is_valid():
    assert seed_sources.validate(load_sources(DEFAULT_SOURCE)) == []


def test_validate_flags_missing_and_unknown_fields():
    problems = seed_sources.validate([{"key": "broken", "scope": "state", "mystery": 1}])
    joined = " ".join(problems)

    assert "missing" in joined
    assert "mystery" in joined


def test_validate_flags_duplicate_keys_and_bad_scope():
    problems = seed_sources.validate([entry("dup"), entry("dup", scope="planet")])
    joined = " ".join(problems)

    assert "duplicate key" in joined
    assert "scope must be" in joined


def test_validate_flags_district_scope_without_district():
    problems = seed_sources.validate([entry("district_feed", scope="district")])

    assert any("no district" in problem for problem in problems)


def test_validate_accepts_the_etag_flag():
    assert seed_sources.validate([entry("etagged", etag=True)]) == []


def test_seed_inserts_sources(monkeypatch, tmp_path):
    path = write_registry(tmp_path / "source.yaml", entry("alpha"), entry("beta"))

    assert seed(monkeypatch, path) == 0
    assert source_keys() == {"alpha", "beta"}


def test_seed_is_idempotent(monkeypatch, tmp_path, capsys):
    path = write_registry(tmp_path / "source.yaml", entry("alpha"), entry("beta"))

    assert seed(monkeypatch, path) == 0
    assert seed(monkeypatch, path) == 0

    assert source_count() == 2
    assert "keep    alpha" in capsys.readouterr().out


def test_seed_never_deletes_entries_missing_from_the_yaml(monkeypatch, tmp_path, capsys):
    path = write_registry(tmp_path / "source.yaml", entry("alpha"), entry("beta"))
    seed(monkeypatch, path)

    write_registry(path, entry("alpha"))
    assert seed(monkeypatch, path) == 0

    assert source_keys() == {"alpha", "beta"}, "removed keys must be left untouched in the DB"
    assert "skip    beta" in capsys.readouterr().out


def test_seed_rejects_an_invalid_registry(monkeypatch, tmp_path):
    path = write_registry(tmp_path / "source.yaml", {"key": "broken"})

    assert seed(monkeypatch, path) == 1
    assert source_count() == 0


def test_build_feeds_joins_yaml_flags_with_db_rows():
    with get_session() as session:
        session.add(
            Source(
                key="etagged",
                name="Etagged",
                url="https://example.test/etagged.xml",
                language="en",
                scope="state",
                district=None,
                etag='"stored"',
            )
        )
        session.add(
            Source(
                key="plain",
                name="Plain",
                url="https://example.test/plain.xml",
                language="en",
                scope="state",
                district=None,
            )
        )

    yaml_sources = [entry("etagged", etag=True), entry("plain")]
    with get_session() as session:
        feeds, problems, disabled = ingest.build_feeds(yaml_sources, session, None)

    by_key = {feed.key: feed for feed in feeds}
    assert problems == [] and disabled == []
    assert by_key["etagged"].use_etag is True
    assert by_key["etagged"].etag == '"stored"'
    assert by_key["plain"].use_etag is False
    assert by_key["plain"].etag is None
