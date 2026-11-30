"""The core port's connection error: no DSN and no password, and no cause."""

from urllib.parse import quote

import pytest

from taskiq_postgresql.core.port.errors import (
    connection_error,
    passwords,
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
