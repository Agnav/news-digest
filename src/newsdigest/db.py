"""Database engine and ORM session wiring.

All database access goes through the SQLAlchemy ORM (``Session``); do not
hand-roll SQL. Import the shared objects from here:

    from newsdigest.db import get_session, init_db

    init_db()
    with get_session() as session:
        session.add(article)          # commits on clean exit, rolls back on error

The database location defaults to ``newsdigest.db`` at the repository root and
can be overridden with the ``NEWSDIGEST_DATABASE_URL`` environment variable
(any SQLAlchemy URL, e.g. ``postgresql+psycopg://...``).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from newsdigest.models import Base

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATABASE_URL = f"sqlite:///{ROOT / 'newsdigest.db'}"

DATABASE_URL = os.getenv("NEWSDIGEST_DATABASE_URL", DEFAULT_DATABASE_URL)

engine: Engine = create_engine(
    DATABASE_URL,
    # SQLite needs this when sessions are used across threads (e.g. a dev server).
    connect_args={"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {},
)

if DATABASE_URL.startswith("sqlite"):

    @event.listens_for(engine, "connect")
    def _enable_sqlite_foreign_keys(dbapi_connection, _connection_record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()


SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def init_db(*, drop: bool = False) -> None:
    """Create all tables, or drop and recreate them when ``drop=True``."""
    if drop:
        Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    _add_missing_columns()


def _add_missing_columns() -> None:
    """Add nullable columns to existing tables; ``create_all`` never alters them.

    Columns added after the database was first created (``sources.etag``,
    ``articles.fetch_status``) need an ``ALTER TABLE`` on an existing DB. Only
    nullable columns are handled here; anything else needs a real migration.
    Only DDL lives here -- queries stay in the ORM.
    """
    inspector = inspect(engine)
    existing_tables = set(inspector.get_table_names())

    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            continue
        present = {column["name"] for column in inspector.get_columns(table.name)}
        for column in table.columns:
            if column.name in present or not column.nullable:
                continue
            column_type = column.type.compile(dialect=engine.dialect)
            with engine.begin() as connection:
                connection.execute(
                    text(f'ALTER TABLE {table.name} ADD COLUMN "{column.name}" {column_type}')
                )


@contextmanager
def get_session() -> Iterator[Session]:
    """Yield an ORM session: commit on success, roll back on exception."""
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_connection():
    """Yield a SQLAlchemy ``Connection`` for DDL/migrations, not ORM queries."""
    return engine.begin()


__all__ = [
    "DATABASE_URL",
    "DEFAULT_DATABASE_URL",
    "SessionLocal",
    "engine",
    "get_connection",
    "get_session",
    "init_db",
]
