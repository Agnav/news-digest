from __future__ import annotations

from datetime import datetime

from sqlalchemy import ForeignKey, JSON, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class Source(Base):
    __tablename__ = "sources"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String, unique=True)
    name: Mapped[str]
    url: Mapped[str]
    language: Mapped[str]
    scope: Mapped[str]
    district: Mapped[str | None]
    id_field: Mapped[str] = mapped_column(default="id")
    max_age_days: Mapped[int] = mapped_column(default=3)
    enabled: Mapped[bool] = mapped_column(default=True)
    # Last ETag seen for this feed; only used when source.yaml sets `etag: true`.
    etag: Mapped[str | None]

    articles: Mapped[list[Article]] = relationship(back_populates="source")


class Article(Base):
    __tablename__ = "articles"
    __table_args__ = (UniqueConstraint("source_id", "external_id"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    external_id: Mapped[str]
    url: Mapped[str]
    title: Mapped[str]
    summary: Mapped[str | None] = mapped_column(Text)
    published_at: Mapped[datetime | None] = mapped_column(index=True)
    fetched_at: Mapped[datetime]
    language: Mapped[str]
    district: Mapped[str | None]
    district_source: Mapped[str | None]
    topics: Mapped[list[str] | None] = mapped_column(JSON)
    text: Mapped[str | None] = mapped_column(Text)
    extraction_status: Mapped[str] = mapped_column(default="pending", index=True)
    # Why the page could not be read: success/blocked/rate_limited/not_found/
    # server_error/network_error/invalid_response. NULL until a fetch is made.
    fetch_status: Mapped[str | None]

    source: Mapped[Source] = relationship(back_populates="articles")
