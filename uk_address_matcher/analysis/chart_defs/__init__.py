"""Packaged chart definitions for accuracy analysis."""

from __future__ import annotations

import json
from importlib.resources import files
from typing import Any


def _load_chart_definition(file_name: str) -> dict[str, Any]:
    return json.loads(files(__package__).joinpath(file_name).read_text(encoding="utf-8"))
