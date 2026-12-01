"""
Connection errors that carry neither the connection string nor its password.

The error is always built by ``connection_error`` and raised in one of two
places, both outside the ``except`` block that caught the driver's error. The
invariant, once:

- ``guarded`` awaits one call of the driver. Its error has no ``__cause__``
  and no ``__context__``.
- ``redacting`` wraps a block, as a generator context manager. The error
  thrown into the generator stays in ``__context__``, whatever the generator
  does with it: the interpreter sets it wherever the generator raises. The
  raise is ``from None``, so ``__cause__`` is ``None`` and
  ``__suppress_context__`` hides the original from every display.

The frames of a driver's ``connect`` hold the connection string and the
password in locals, and a traceback that reached them would show both to
anything that captures locals. A caller keeps the string in an attribute,
never in a local of a frame the raised error passes through.
"""

import re
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from typing import Final, Optional, TypeVar
from urllib.parse import unquote, urlsplit

from taskiq_postgresql.exceptions import DatabaseConnectionError

T = TypeVar("T")

LISTEN_NOT_OPEN: Final = "the LISTEN connection is not open"
LISTEN_CLOSED: Final = "the LISTEN connection was closed"

# libpq's password option: a word of the key=value form, quoted or not, or a
# parameter of a URL's query.
PASSWORD_OPTION: Final = re.compile(
    r"(?:^|[\s?&])password\s*=\s*(?:'((?:[^'\\]|\\.)*)'|([^\s&]+))",
)


def without_dsn(text: str, dsn: str) -> str:
    """Return ``text`` without ``dsn`` and without the password in it."""
    if dsn:
        text = text.replace(dsn, "<connection string>")
    # The longest first, so a password that holds another goes whole.
    for password in sorted(passwords(dsn), key=len, reverse=True):
        text = text.replace(password, "***")
    return text


def passwords(dsn: str) -> set[str]:
    """Return the password in ``dsn``, as written and percent-decoded."""
    written: list[str | None] = []
    with suppress(ValueError):
        # urllib refuses a URL with a malformed IPv6 address.
        written.append(urlsplit(dsn).password)
    for quoted, bare in PASSWORD_OPTION.findall(dsn):
        written.append(re.sub(r"\\(.)", r"\1", quoted) or bare)
    return {
        form
        for password in written
        if password
        for form in (password, unquote(password))
    }


def connection_error(error: BaseException, dsn: str) -> DatabaseConnectionError:
    """
    Return the error to raise for a failure of the driver, ``error``.

    The text is the driver's own, without ``dsn`` and without its password.
    A driver that gives none (asyncpg's connect and pool timeouts raise
    ``asyncio.TimeoutError()``) gets a sentence naming the type of its error,
    since the result has no cause to show it. The result never has a cause.
    It is raised by ``guarded`` or ``redacting``, which keep it from showing
    ``error``; the caller keeps ``dsn`` in an attribute, never in a local of
    the frame that raises.

    Args:
        error: what the driver raised.
        dsn: the connection string the driver was given.

    Returns:
        The error, not raised.
    """
    text = without_dsn(str(error), dsn)
    if not text.strip():
        text = f"{type(error).__name__} with no message"
    return DatabaseConnectionError(text)


async def guarded(
    answer: Awaitable[T],
    redact: Callable[[Exception], DatabaseConnectionError],
    passthrough: tuple[type[BaseException], ...] = (),
) -> T:
    """
    Await ``answer``, turning any error of the driver into a redacted one.

    The redacted error is kept while the ``except`` block runs and raised
    after it, so it has neither ``__cause__`` nor ``__context__``.

    Args:
        answer: what the driver is asked for.
        redact: turns an error of the driver into the error to raise, as
            ``connection_error`` does.
        passthrough: errors that propagate as they are, such as a deadline
            that is no failure of the server.

    Returns:
        The result of ``answer``.

    Raises:
        DatabaseConnectionError: for any other ``Exception`` of ``answer``,
            with neither cause nor context.
    """
    failure: DatabaseConnectionError
    try:
        return await answer
    except passthrough:
        raise
    except Exception as error:
        failure = redact(error)
    raise failure


def first_listen_timeout(seconds: float) -> DatabaseConnectionError:
    """
    Return the error for a first ``LISTEN`` that got no answer in ``seconds``.

    Args:
        seconds: the deadline that ran out.

    Returns:
        The error, not raised; its text names the deadline and nothing else,
        so it holds neither the connection string nor its password.
    """
    return DatabaseConnectionError(
        f"the first LISTEN got no answer within {seconds} s",
    )


@asynccontextmanager
async def redacting(
    redact: Callable[[Exception], DatabaseConnectionError],
    passthrough: tuple[type[BaseException], ...] = (),
) -> AsyncGenerator[None, None]:
    """
    Turn every error of the block into a redacted connection error.

    What the block holds besides the driver's own calls (shaping a bind,
    reading a row) can raise too, so a caller sees one error type whatever
    went wrong. The original stays in ``__context__``, hidden by ``from None``;
    see the module docstring.

    Args:
        redact: turns an error of the block into the error to raise, as
            ``connection_error`` does.
        passthrough: errors that propagate as they are, besides one that is
            already a connection error and redacted, such as a deadline that
            is no failure of the server.

    Raises:
        DatabaseConnectionError: for any other ``Exception`` of the block.
    """
    failure: Optional[DatabaseConnectionError] = None
    try:
        yield
    except (DatabaseConnectionError, *passthrough):
        raise
    except Exception as error:
        failure = redact(error)
    # Raised outside the except block, so that the error is not raised while
    # handling the original.
    if failure is not None:
        raise failure from None
