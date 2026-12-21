"""Tests of the online and anomaly modules: cd ml && uv run pytest. Docstrings as in tests/README.md."""
from __future__ import annotations

import inspect
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(autouse=True)
def _document(request, record_property):
    record_property("doc", inspect.getdoc(request.function) or "")


@pytest.fixture
def actual(record_property):
    def record(text) -> None:
        text = text if isinstance(text, str) else json.dumps(text, default=str)
        print(text)
        record_property("actual", text)
    return record
