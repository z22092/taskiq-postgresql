"""The core port's connection error: no DSN and no password, and no cause."""

import asyncio
from collections.abc import Awaitable
from typing import Any
from urllib.parse import quote

import pytest

from taskiq_postgresql.core.port.errors import (
    connection_error,
    first_listen_timeout,
    guarded,
    passwords,
    redacting,
    without_dsn,
)
from taskiq_postgresql.exceptions import DatabaseConnectionError
from tests.helpers import word

# Made up at run time, so that no literal looks like a credential.
SECRET = word()
URL = f"postgresql://user:{SECRET}@db.example:5432/app"
# "@" and "/", which a URL must percent-encode.
DECODED_SECRET = f"{word()}@{word()}/{word()}"
ENCODED_SECRET = quote(DECODED_SECRET, safe="")
ENCODED_URL = f"postgresql://user:{ENCODED_SECRET}@db.example:5432/app"
KEY_VALUE_BARE = f"host=db.example dbname=app user=user password={SECRET}"
# A quote and a space, which a key=value string must quote and escape.
QUOTED_SECRET = f"{word()}'s a {word()}"
ESCAPED_SECRET = QUOTED_SECRET.replace("'", "\\'")
KEY_VALUE_QUOTED = f"host=db.example user=user password='{ESCAPED_SECRET}'"


@pytest.mark.parametrize(
    ("dsn", "secrets"),
    [
        (URL, {SECRET}),
        (ENCODED_URL, {ENCODED_SECRET, DECODED_SECRET}),
        (KEY_VALUE_BARE, {SECRET}),
        (KEY_VALUE_QUOTED, {QUOTED_SECRET}),
        ("host=db.example dbname=app", set()),
    ],
)
def test_passwords_lists_each_form_of_the_password(
    dsn: str,
    secrets: set[str],
) -> None:
    assert passwords(dsn) == secrets


@pytest.mark.parametrize(
    ("dsn", "secret"),
    [
        (URL, SECRET),
        (ENCODED_URL, ENCODED_SECRET),
        (ENCODED_URL, DECODED_SECRET),
        (KEY_VALUE_BARE, SECRET),
        (KEY_VALUE_QUOTED, QUOTED_SECRET),
    ],
)
def test_when_the_driver_text_quotes_the_dsn__then_neither_it_nor_the_password_is_kept(
    dsn: str,
    secret: str,
) -> None:
    text = f"could not connect with {dsn!r}: password {secret} refused ({dsn})"

    error = connection_error(RuntimeError(text), dsn)

    for shown in (str(error), repr(error), repr(error.args)):
        assert dsn not in shown
        assert secret not in shown
    assert "refused" in str(error)
    assert isinstance(error, DatabaseConnectionError)


def test_when_there_is_nothing_to_remove__then_the_text_is_the_drivers() -> None:
    error = connection_error(OSError("connection refused"), "host=db.example")

    assert str(error) == "connection refused"
    assert without_dsn("plain text", "host=db.example") == "plain text"


def test_when_the_dsn_is_empty__then_the_text_is_unchanged() -> None:
    assert without_dsn("plain text", "") == "plain text"


def test_when_raised_outside_the_except__then_it_has_no_cause_or_context() -> None:
    caught: list[DatabaseConnectionError] = []
    failure: BaseException | None = None
    try:
        raise RuntimeError(f"bad {URL}")
    except RuntimeError as error:
        failure = error
    assert failure is not None

    try:
        raise connection_error(failure, URL)
    except DatabaseConnectionError as raised:
        caught.append(raised)

    # The positive signal: the error was raised and caught.
    assert len(caught) == 1
    assert caught[0].__cause__ is None
    assert caught[0].__context__ is None
    assert SECRET not in str(caught[0])


async def fails_with(error: BaseException) -> None:
    raise error


async def returns(value: int) -> int:
    return value


def redact(error: Exception) -> DatabaseConnectionError:
    return connection_error(error, URL)


@pytest.mark.anyio
async def test_guarded_returns_what_the_answer_returns() -> None:
    assert await guarded(returns(7), redact) == 7  # noqa: PLR2004


@pytest.mark.anyio
async def test_when_the_answer_fails__then_guarded_raises_a_redacted_error_alone() -> (
    None
):
    with pytest.raises(DatabaseConnectionError) as raised:
        await guarded(fails_with(RuntimeError(f"bad {URL}")), redact)

    assert str(raised.value) == "bad <connection string>"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert SECRET not in str(raised.value)


@pytest.mark.anyio
@pytest.mark.parametrize("error", [ValueError("x"), asyncio.TimeoutError()])
async def test_an_error_in_passthrough__propagates_as_it_is(error: Exception) -> None:
    answer: Awaitable[Any] = fails_with(error)

    with pytest.raises(type(error)) as raised:
        await guarded(answer, redact, passthrough=(type(error),))

    assert raised.value is error


@pytest.mark.anyio
async def test_a_cancellation_is_not_redacted() -> None:
    with pytest.raises(asyncio.CancelledError):
        await guarded(fails_with(asyncio.CancelledError()), redact)


def test_the_first_listen_timeout_names_the_deadline_and_nothing_else() -> None:
    error = first_listen_timeout(0.05)

    assert type(error) is DatabaseConnectionError
    assert str(error) == "the first LISTEN got no answer within 0.05 s"


@pytest.mark.anyio
async def test_an_error_of_the_block__is_redacted_and_its_context_is_hidden() -> None:
    with pytest.raises(DatabaseConnectionError) as raised:
        async with redacting(redact):
            raise RuntimeError(f"bad {URL}")

    assert str(raised.value) == "bad <connection string>"
    assert raised.value.__cause__ is None
    # Set by the generator that received the original, and hidden.
    assert raised.value.__suppress_context__ is True
    assert SECRET not in str(raised.value)


@pytest.mark.anyio
async def test_a_block_that_ends_well__is_left_alone() -> None:
    async with redacting(redact):
        done = True

    assert done


@pytest.mark.anyio
@pytest.mark.parametrize("error", [DatabaseConnectionError("redacted"), TimeoutError()])
async def test_an_error_already_redacted_or_in_passthrough__propagates_as_it_is(
    error: Exception,
) -> None:
    with pytest.raises(type(error)) as raised:
        async with redacting(redact, passthrough=(TimeoutError,)):
            raise error

    assert raised.value is error


@pytest.mark.parametrize("error", [asyncio.TimeoutError(), OSError(), ValueError("  ")])
def test_when_the_driver_gives_no_text__then_the_error_names_its_type(
    error: Exception,
) -> None:
    result = connection_error(error, URL)

    assert str(result) == f"{type(error).__name__} with no message"
    assert SECRET not in str(result)
    assert URL not in str(result)
    assert result.__cause__ is None
    assert result.__context__ is None


def test_when_the_text_is_only_the_dsn__then_the_redacted_text_stays() -> None:
    # Once the DSN is replaced the text is not empty, so it is kept as it is.
    result = connection_error(RuntimeError(URL), URL)

    assert str(result) == "<connection string>"


@pytest.mark.anyio
async def test_when_the_answer_times_out_bare__then_guarded_names_the_type() -> None:
    with pytest.raises(DatabaseConnectionError) as raised:
        await guarded(fails_with(asyncio.TimeoutError()), redact)

    assert str(raised.value) == "TimeoutError with no message"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.anyio
@pytest.mark.parametrize("side", ["listen", "query"])
async def test_when_asyncpg_times_out_without_text__then_the_error_names_the_type(
    side: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("asyncpg")
    from taskiq_postgresql.abc.query import PrimaryKeyColumn  # noqa: PLC0415
    from taskiq_postgresql.core.sql.identifier import Identifier  # noqa: PLC0415
    from taskiq_postgresql.drivers import _asyncpg, _asyncpg_port  # noqa: PLC0415

    async def timing_out(*_: object, **__: object) -> None:
        raise asyncio.TimeoutError

    monkeypatch.setattr(_asyncpg, "connect", timing_out)
    monkeypatch.setattr(_asyncpg, "create_pool", timing_out)

    with pytest.raises(DatabaseConnectionError) as raised:
        if side == "listen":
            handle = _asyncpg_port.AsyncpgPortDriver().acquire(URL)
            await handle.open()
            await handle.listener(Identifier.parse("chan", what="channel name")).start()
        else:
            driver = _asyncpg.AsyncpgDriver(
                URL,
                "tbl",
                columns=[],
                primary_key=PrimaryKeyColumn(),
            )
            async with driver:
                pass

    assert str(raised.value) == "TimeoutError with no message"
    assert SECRET not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
