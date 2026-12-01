"""``bounded``: a deadline on one answer, with an abort that wakes the wait."""

import asyncio
import contextlib
import gc
import time
from typing import Any

import pytest

from taskiq_postgresql.core.port.deadlines import ABORT_WAIT, bounded

pytestmark = pytest.mark.anyio

SLACK = 0.5
ANSWER = 7


class Abort:
    """An ``abort`` that counts its calls and can wake or fail the wait."""

    def __init__(
        self,
        wakes: "asyncio.Future[Any] | None" = None,
        raises: bool = False,
    ) -> None:
        self.calls = 0
        self.wakes = wakes
        self.raises = raises

    async def __call__(self) -> None:
        """Record the call, then wake the wait or fail as told."""
        self.calls += 1
        if self.wakes is not None and not self.wakes.done():
            self.wakes.set_exception(ConnectionError("aborted"))
        if self.raises:
            msg = "abort failed"
            raise RuntimeError(msg)


async def test_when_the_answer_comes__then_its_value_is_returned() -> None:
    async def answer() -> int:
        return 7

    abort = Abort()

    assert await bounded(answer(), 1.0, abort) == ANSWER
    assert abort.calls == 0


async def test_when_the_answer_fails__then_its_exception_passes_through() -> None:
    async def answer() -> int:
        msg = "boom"
        raise KeyError(msg)

    abort = Abort()

    with pytest.raises(KeyError, match="boom"):
        await bounded(answer(), 1.0, abort)
    assert abort.calls == 0


async def test_when_there_is_no_timeout__then_abort_is_never_called() -> None:
    async def answer() -> str:
        await asyncio.sleep(0.05)
        return "late"

    abort = Abort()

    assert await bounded(answer(), None, abort) == "late"
    assert abort.calls == 0


async def test_when_the_answer_never_comes__then_abort_wakes_it_and_it_times_out() -> (
    None
):
    never: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    abort = Abort(wakes=never)
    started = time.monotonic()

    with pytest.raises(asyncio.TimeoutError):
        await bounded(never, 0.1, abort)

    assert abort.calls == 1
    assert time.monotonic() - started < 0.1 + SLACK


async def test_when_abort_wakes_nothing__then_the_task_is_cancelled_late() -> None:
    async def answer() -> None:
        await asyncio.Event().wait()

    task = asyncio.ensure_future(answer())
    abort = Abort()
    started = time.monotonic()

    with pytest.raises(asyncio.TimeoutError):
        await bounded(task, 0.1, abort)

    elapsed = time.monotonic() - started
    assert abort.calls == 1
    assert 0.1 + ABORT_WAIT * 0.8 < elapsed < 0.1 + ABORT_WAIT + SLACK
    assert task.cancelled()


async def test_when_abort_raises__then_the_task_is_still_cancelled() -> None:
    async def answer() -> None:
        await asyncio.Event().wait()

    task = asyncio.ensure_future(answer())
    abort = Abort(raises=True)

    with pytest.raises(RuntimeError, match="abort failed"):
        await bounded(task, 0.1, abort)

    assert abort.calls == 1
    assert task.done()
    assert task.cancelled()


async def test_when_the_answer_lands_inside_the_abort_window__then_it_is_returned() -> (
    None
):
    woken = asyncio.Event()

    async def answer() -> int:
        await woken.wait()
        return ANSWER

    async def abort() -> None:
        # The reply was already on its way: the abort lets the wait finish
        # with a value instead of an error.
        woken.set()

    # A claim's DELETE has taken its row once the answer is read: throwing the
    # value away would lose the row.
    assert await bounded(answer(), 0.05, abort) == ANSWER


async def test_when_the_answer_fails_inside_the_abort_window__then_it_times_out() -> (
    None
):
    never: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    with pytest.raises(asyncio.TimeoutError):
        await bounded(never, 0.05, Abort(wakes=never))


async def test_when_the_answer_is_cancelled_in_the_window__then_it_times_out() -> (
    None
):
    never: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def abort() -> None:
        never.cancel()

    with pytest.raises(asyncio.TimeoutError):
        await bounded(never, 0.05, abort)


def _plant_unread_error(loop: asyncio.AbstractEventLoop) -> None:
    async def fail() -> None:
        msg = "unread"
        raise ValueError(msg)

    task = loop.create_task(fail())
    del task


async def test_a_handler_reports_an_unread_task_error() -> None:
    """The positive control of the next test: its handler does see this."""
    loop = asyncio.get_running_loop()
    seen: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: seen.append(context))
    try:
        _plant_unread_error(loop)
        await asyncio.sleep(0.05)
        gc.collect()
    finally:
        loop.set_exception_handler(None)

    assert any("never retrieved" in context["message"] for context in seen)


async def test_when_the_caller_is_cancelled_twice__then_no_error_is_left_unread() -> (
    None
):
    loop = asyncio.get_running_loop()
    seen: list[dict[str, Any]] = []
    failed = asyncio.Event()
    loop.set_exception_handler(lambda _loop, context: seen.append(context))
    try:

        async def answer() -> None:
            # A driver that answers a cancellation with an error of its own,
            # after a while, and ignores the cancellations that come in the
            # meantime: nobody waits for that error once the caller is gone.
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                ends = loop.time() + 0.15
                while (left := ends - loop.time()) > 0:
                    with contextlib.suppress(asyncio.CancelledError):
                        await asyncio.sleep(left)
                failed.set()
                msg = "late"
                raise ConnectionError(msg) from None

        async def slow_abort() -> None:
            await asyncio.sleep(10)

        caller = asyncio.ensure_future(bounded(answer(), 0.05, slow_abort))
        await asyncio.sleep(0.15)  # past the deadline: bounded is aborting
        caller.cancel()
        await asyncio.sleep(0.05)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        await asyncio.sleep(0.4)  # the answer ends with its error
        gc.collect()
        await asyncio.sleep(0.05)
    finally:
        loop.set_exception_handler(None)

    # The answer did end with its error, so the check below is not vacuous.
    assert failed.is_set()
    assert seen == []
