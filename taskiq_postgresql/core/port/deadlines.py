"""A deadline on one answer from a connection that may never give it."""

from asyncio import (
    Future,
    ensure_future,
    gather,
    wait,
)
from asyncio import TimeoutError as AsyncTimeoutError
from collections.abc import Awaitable
from typing import Any, Callable, Final, Optional, TypeVar

T = TypeVar("T")

ABORT_WAIT: Final = 1.0
"""Seconds a wait woken up by ``abort`` gets to end before it is cancelled."""


async def bounded(
    answer: Awaitable[T],
    timeout: Optional[float],
    abort: Callable[[], Awaitable[None]],
) -> T:
    """
    Await ``answer``, calling ``abort`` if it takes longer than ``timeout``.

    Cancelling the query instead can make a driver try to cancel it on the
    server and then wait for its result, with no deadline of its own: on a
    connection that never answers, forever. ``abort`` ends that wait, for
    instance by shutting the connection's socket down. Closing the aborted
    connection is the caller's job, after this returns: closing it here could
    free a file descriptor asyncio still reads.

    Args:
        answer: what to wait for.
        timeout: seconds to wait, or ``None`` to wait with no deadline and
            never call ``abort``.
        abort: wakes the wait of ``answer`` up, without closing anything.

    Returns:
        The result of ``answer``; also when it came in after ``timeout``, while
        ``abort`` was ending the wait.

    Raises:
        asyncio.TimeoutError: if no answer came within ``timeout`` seconds and
            the wait ended with an error or was cancelled.
    """
    if timeout is None:
        return await answer
    task = ensure_future(answer)
    try:
        done, _ = await wait({task}, timeout=timeout)
    finally:
        if not task.done():
            await _give_up(task, abort)
    if not done and not _finished_well(task):
        raise AsyncTimeoutError
    return task.result()


def _finished_well(task: Future[Any]) -> bool:
    """
    Tell whether ``task`` ended with a result while the wait was given up.

    The reply can reach the connection in the very iteration the deadline
    passes, so the abort lets the wait end with a value. Dropping it would
    lose what the statement already did: a claim's ``DELETE`` has taken its
    row.
    """
    return task.done() and not task.cancelled() and task.exception() is None


async def _give_up(task: Future[Any], abort: Callable[[], Awaitable[None]]) -> None:
    """End ``task``'s wait for an answer."""
    try:
        # Waking the wait first, and closing only afterwards, keeps the fd of
        # the connection open while asyncio still reads it for the pending
        # wait: a socket opened next could get the same fd, and the wait's
        # cleanup would then stop asyncio reading that one.
        await abort()
        await wait({task}, timeout=ABORT_WAIT)
    finally:
        # Only left running if the abort failed to wake it; on an aborted
        # connection the cancellation ends it at once. A second cancellation
        # of the caller (shutdown() and then the end of listen()) can stop
        # this wait too: gather still reads the task's error when it ends, so
        # asyncio never reports it as never retrieved.
        task.cancel()
        await gather(task, return_exceptions=True)
