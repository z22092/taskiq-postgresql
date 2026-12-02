"""
Unit tests for how the drivers shape bind parameters before a query.

asyncpg and psycopg share ``encode_params``; psqlpy's adapter has its own
``encode_psqlpy_value``. Both are plain functions, so these tests need no
database.
"""

import uuid

import pytest

from taskiq_postgresql.abc.query import Column
from taskiq_postgresql.core.sql import ParamType
from taskiq_postgresql.drivers._params import encode_params

LABELS = Column("labels", "JSONB")
TASK_ID = Column("task_id", "UUID")
NAME = Column("name", "VARCHAR")


def test_json_and_uuid_are_sent_as_text() -> None:
    task_id = uuid.uuid4()

    shaped = encode_params([LABELS, TASK_ID, NAME], [{"a": 1}, task_id, "x"])

    assert shaped == ['{"a":1}', task_id.hex, "x"]


def test_values_pass_through_without_columns() -> None:
    assert encode_params(None, None) == []
    assert encode_params(None, ["x"]) == ["x"]


def test_column_and_value_counts_must_match() -> None:
    with pytest.raises(ValueError, match="zip"):
        encode_params([NAME, NAME], ["only one"])


def test_psqlpy_wraps_json_and_parses_uuid() -> None:
    pytest.importorskip("psqlpy")
    from psqlpy.extra_types import JSONB  # noqa: PLC0415

    from taskiq_postgresql.drivers._psqlpy_port import (  # noqa: PLC0415
        encode_psqlpy_value,
    )

    task_id = uuid.uuid4()

    labels = encode_psqlpy_value('{"a": 1}', ParamType.JSONB)
    parsed = encode_psqlpy_value(str(task_id), ParamType.UUID)

    assert isinstance(labels, JSONB)
    assert parsed == task_id
