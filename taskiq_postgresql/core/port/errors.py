"""Connection errors that carry neither the connection string nor its password."""

import re
from contextlib import suppress
from typing import Final
from urllib.parse import unquote, urlsplit

from taskiq_postgresql.exceptions import DatabaseConnectionError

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
    The result never has a cause. The caller raises it outside the ``except``
    block that caught ``error``, so it carries no ``__context__`` either: the
    frames of a driver's ``connect`` hold the connection string and the
    password in locals, and a traceback that reached them would show both to
    anything that captures locals. The caller keeps ``dsn`` in an attribute,
    never in a local of the frame that raises.

    Args:
        error: what the driver raised.
        dsn: the connection string the driver was given.

    Returns:
        The error, not raised.
    """
    return DatabaseConnectionError(without_dsn(str(error), dsn))
