"""Encode and decode by parameter type, and the core helpers that apply them."""

import datetime as dt
import json
import uuid
from collections.abc import Callable

import pytest

from taskiq_postgresql.core.port.codec import binds, rows
from taskiq_postgresql.core.sql import ParamType, Statement
from taskiq_postgresql.drivers._params import decode_value, encode_value

NOW = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)
TASK_ID = uuid.uuid4()


def _psqlpy_encode() -> Callable[[object, ParamType], object]:
    pytest.importorskip("psqlpy")
    from taskiq_postgresql.drivers._psqlpy_port import (  # noqa: PLC0415
        encode_psqlpy_value,
    )

    return encode_psqlpy_value


@pytest.mark.parametrize(
    ("type_", "value"),
    [
        (ParamType.JSONB, '{"a": 1}'),
        (ParamType.UUID, "plain text"),
    ],
)
def test_a_text_for_a_json_or_uuid_column_passes_through(
    type_: ParamType,
    value: object,
) -> None:
    assert encode_value(value, type_) is value


def test_jsonb_dict_becomes_json_text() -> None:
    assert json.loads(str(encode_value({"a": 1}, ParamType.JSONB))) == {"a": 1}
    assert isinstance(encode_value({"a": 1}, ParamType.JSONB), str)


def test_uuid_becomes_hex_for_asyncpg_and_psycopg() -> None:
    assert encode_value(TASK_ID, ParamType.UUID) == TASK_ID.hex


ARRAYS = [
    # (type, given, asyncpg and psycopg bind, psqlpy binds)
    (
        ParamType.UUID_ARRAY,
        (TASK_ID, str(TASK_ID), None),
        [TASK_ID.hex, str(TASK_ID), None],
        [TASK_ID, TASK_ID, None],
    ),
    (ParamType.UUID_ARRAY, [], [], []),
    (ParamType.INT4_ARRAY, (1, 2), [1, 2], [1, 2]),
    (ParamType.INT4_ARRAY, (), [], []),
    (ParamType.TEXT_ARRAY, ("a", "b"), ["a", "b"], ["a", "b"]),
]


@pytest.mark.parametrize(("type_", "given", "default", "psqlpy"), ARRAYS)
def test_every_codec_binds_a_list_or_tuple_array_as_a_list(
    type_: ParamType,
    given: object,
    default: list[object],
    psqlpy: list[object],
) -> None:
    # psycopg binds a tuple as a record and refuses a list mixing UUID and str.
    encoded = encode_value(given, type_)
    assert type(encoded) is list
    assert encoded == default
    assert {type(item) for item in encoded} <= {str, int, type(None)}
    assert _psqlpy_encode()(given, type_) == psqlpy


@pytest.mark.parametrize(
    ("type_", "value"),
    [
        (ParamType.TEXT, "x"),
        (ParamType.INT8, 7),
        (ParamType.TIMESTAMPTZ, NOW),
        (ParamType.BYTEA, b"raw"),
    ],
)
def test_other_types_pass_raw_in_every_family(type_: ParamType, value: object) -> None:
    assert encode_value(value, type_) is value
    assert _psqlpy_encode()(value, type_) is value


def test_psqlpy_wraps_json_in_jsonb() -> None:
    _psqlpy_encode()
    from psqlpy.extra_types import JSONB  # noqa: PLC0415

    encode = _psqlpy_encode()

    assert isinstance(encode({"a": 1}, ParamType.JSONB), JSONB)
    assert isinstance(encode('{"a": 1}', ParamType.JSONB), JSONB)


def test_psqlpy_uuid_is_a_uuid() -> None:
    assert _psqlpy_encode()(str(TASK_ID), ParamType.UUID) == TASK_ID


@pytest.mark.parametrize("raw", [b"ab", memoryview(b"ab"), bytearray(b"ab")])
def test_bytea_decodes_to_bytes(raw: object) -> None:
    decoded = decode_value(raw, ParamType.BYTEA)

    assert type(decoded) is bytes
    assert decoded == b"ab"


def test_jsonb_str_decodes_to_a_dict() -> None:
    assert decode_value('{"a": 1}', ParamType.JSONB) == {"a": 1}


def test_jsonb_dict_is_the_same_object() -> None:
    value = {"a": 1}

    assert decode_value(value, ParamType.JSONB) is value


@pytest.mark.parametrize(
    ("type_", "value"),
    [
        (ParamType.TEXT, "x"),
        (ParamType.INT8, 7),
        (ParamType.UUID, TASK_ID),
        (ParamType.TIMESTAMPTZ, NOW),
        (ParamType.BOOL, True),
    ],
)
def test_other_types_decode_untouched(type_: ParamType, value: object) -> None:
    assert decode_value(value, type_) is value


@pytest.mark.parametrize("type_", [ParamType.BYTEA, ParamType.JSONB])
def test_none_stays_none(type_: ParamType) -> None:
    assert decode_value(None, type_) is None


class _Recorder:
    """A codec that records each call and tags what it returns."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, object, ParamType]] = []

    def encode(self, value: object, type_: ParamType) -> object:
        self.calls.append(("encode", value, type_))
        return ("enc", value)

    def decode(self, value: object, type_: ParamType) -> object:
        self.calls.append(("decode", value, type_))
        return ("dec", value)


def test_binds_encodes_by_position_with_the_bind_types() -> None:
    codec = _Recorder()
    statement = Statement("SELECT $1, $2", (ParamType.TEXT, ParamType.JSONB))

    result = binds(codec, statement, ["a", {"b": 1}])

    assert result == [("enc", "a"), ("enc", {"b": 1})]
    assert codec.calls == [
        ("encode", "a", ParamType.TEXT),
        ("encode", {"b": 1}, ParamType.JSONB),
    ]


def test_binds_of_a_statement_without_parameters_is_empty() -> None:
    assert binds(_Recorder(), Statement("SELECT 1"), []) == []


@pytest.mark.parametrize(
    "values",
    [[], ["only-one-secret"], ["first-secret", "second-secret", "third-secret"]],
)
def test_binds_refuses_a_count_mismatch_naming_counts_only(
    values: list[str],
) -> None:
    statement = Statement("SELECT $1, $2", (ParamType.TEXT, ParamType.TEXT))
    codec = _Recorder()

    with pytest.raises(ValueError, match="2") as caught:
        binds(codec, statement, values)

    for value in values:
        assert value not in str(caught.value)
        assert value not in repr(caught.value)
    assert codec.calls == []


def test_a_secret_value_is_not_in_the_mismatch_error() -> None:
    statement = Statement("SELECT $1", (ParamType.TEXT,))

    with pytest.raises(ValueError, match="1") as caught:
        binds(_Recorder(), statement, ["hunter2", "hunter3"])

    assert "hunter" not in str(caught.value) + repr(caught.value)


def test_rows_decodes_by_column_with_the_result_types() -> None:
    codec = _Recorder()
    statement = Statement(
        "SELECT a, b FROM t",
        columns=(("a", ParamType.BYTEA), ("b", ParamType.JSONB)),
    )

    result = rows(codec, statement, [{"a": b"1", "b": "x"}, {"a": b"2", "b": "y"}])

    assert result == [
        {"a": ("dec", b"1"), "b": ("dec", "x")},
        {"a": ("dec", b"2"), "b": ("dec", "y")},
    ]
    assert codec.calls[:2] == [
        ("decode", b"1", ParamType.BYTEA),
        ("decode", "x", ParamType.JSONB),
    ]


def test_rows_of_no_rows_is_empty() -> None:
    assert rows(_Recorder(), Statement("SELECT 1"), []) == []
