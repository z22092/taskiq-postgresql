"""
No module raises a connection error from the text of the driver's own error.

A driver's message can quote the connection string and its password, and the
error it raised keeps the frames of its ``connect``, which hold both in locals.
``connection_error`` is the one place that turns a driver's error into a
``DatabaseConnectionError``: it removes both and the caller raises it outside
the ``except`` block, so it has no cause and no context. This test reads the
source, so a new site that formats ``str(error)`` into the error again fails
here whichever driver it is for.
"""

from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[2] / "taskiq_postgresql"
FORBIDDEN = "DatabaseConnectionError(str("


@pytest.mark.parametrize(
    "path",
    sorted(PACKAGE.rglob("*.py")),
    ids=lambda path: path.relative_to(PACKAGE).as_posix(),
)
def test_no_module_formats_a_drivers_error_into_a_connection_error(
    path: Path,
) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()

    found = [
        f"{path.relative_to(PACKAGE.parent).as_posix()}:{number}"
        for number, line in enumerate(lines, start=1)
        if FORBIDDEN in line
    ]

    assert found == [], "build the error with connection_error(error, dsn)"
