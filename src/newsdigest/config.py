"""Configuration loading: the feed registry in ``source.yaml``.

``source.yaml`` is the source of truth for which feeds exist and how each one
is interpreted (see AGENTS.md). Everything that needs the registry -- seeding
and ingestion -- reads it through :func:`load_sources`.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SOURCE = ROOT / "source.yaml"


def load_sources(path: Path = DEFAULT_SOURCE) -> list[dict[str, Any]]:
    """Return the source entries from a YAML registry file.

    Raises ``SystemExit`` if the file is not a mapping with a ``sources`` list.
    """
    with path.open(encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}

    if not isinstance(data, dict):
        raise SystemExit(f"{path}: expected a mapping with a 'sources' list")

    sources = data.get("sources") or []
    if not isinstance(sources, list):
        raise SystemExit(f"{path}: expected a 'sources' list")

    return [source for source in sources if isinstance(source, dict)]
