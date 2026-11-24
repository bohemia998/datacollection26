"""Small helpers shared by several pipeline modules."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    """Current UTC time as an ISO-8601 string (seconds precision)."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _json_default(value: Any) -> Any:
    """Make numpy / pandas values JSON serialisable."""
    if hasattr(value, "item"):  # numpy scalar
        return value.item()
    if hasattr(value, "isoformat"):  # datetime / Timestamp
        return value.isoformat()
    return str(value)


def save_json(data: Any, path: Path) -> None:
    """Write `data` to `path` as pretty UTF-8 JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2, default=_json_default)


def load_json(path: Path) -> Any:
    """Read a JSON file; raises FileNotFoundError with a helpful message."""
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found. Run the previous pipeline stage first (see README)."
        )
    with open(path, encoding="utf-8") as file:
        return json.load(file)
