"""The LISTEN health check and the loop that drives it."""

from collections.abc import AsyncIterator
from typing import Optional

import pytest

from taskiq_postgresql.core.port.health import check_listen, notifications
from taskiq_postgresql.exceptions import DatabaseConnectionError

pytestmark = pytest.mark.anyio

INTERVAL = 5.0


async def test_when_the_probe_answers__then_the_connection_is_kept() -> None:
    gave_up: list[int] = []

    async def answer() -> None:
        return None

    async def give_up() -> None:
        gave_up.append(1)

    await check_listen(answer(), give_up)

    assert gave_up == []


async def test_when_the_probe_fails__then_the_connection_is_given_up_once() -> None:
    gave_up: list[int] = []
    cause = OSError("line one\nline two " + "x" * 500)

    async def answer() -> None:
        raise cause

    async def give_up() -> None:
        gave_up.append(1)

    with pytest.raises(DatabaseConnectionError) as raised:
        await check_listen(answer(), give_up)

    text = str(raised.value)
    assert gave_up == [1]
    assert raised.value.__cause__ is cause
    assert text.startswith("the LISTEN connection failed its health check: OSError: ")
    assert "\\n" in text
    assert "\n" not in text
    assert "truncated" in text
    assert "x" * 500 not in text


class FakeListener:
    """A ``Listener`` that plays back a script of payloads and idle ticks."""

    def __init__(
        self,
        script: list[Optional[str]],
        ping_error: Optional[Exception] = None,
    ) -> None:
        self.script = script
        self.ping_error = ping_error
        self.pings: list[Optional[float]] = []
        self.stops: list[Optional[float]] = []
        self.idle: Optional[float] = None

    async def start(self) -> None:
        """Play the part of the start of a listener."""
        return

    async def stop(self, *, timeout: Optional[float]) -> None:
        """Play the part of the stop of a listener."""
        self.stops.append(timeout)

    async def ping(self, *, timeout: Optional[float]) -> None:
        """Play the part of the ping of a listener."""
        self.pings.append(timeout)
        if self.ping_error is not None:
            raise self.ping_error

    async def receive(self, *, idle: float) -> AsyncIterator[Optional[str]]:
        """Play the part of the receive of a listener."""
        self.idle = idle
        for item in self.script:
            yield item


async def payloads(listener: FakeListener) -> list[str]:
    """Everything ``notifications`` yields for ``listener``."""
    return [
        payload
        async for payload in notifications(listener, interval=INTERVAL, timeout=2.0)
    ]


async def test_payloads_pass_through_and_the_iterator_ends_with_receive() -> None:
    listener = FakeListener(["a", "b"])

    seen = [
        payload
        async for payload in notifications(listener, interval=INTERVAL, timeout=2.0)
    ]

    assert seen == ["a", "b"]
    assert listener.idle == INTERVAL
    assert listener.pings == []


async def test_an_idle_tick_triggers_one_ping() -> None:
    listener = FakeListener(["a", None, "b"])

    seen = [
        payload
        async for payload in notifications(listener, interval=INTERVAL, timeout=2.0)
    ]

    assert seen == ["a", "b"]
    assert listener.pings == [2.0]
    assert listener.stops == []


async def test_a_failing_ping_stops_the_listener_and_raises() -> None:
    listener = FakeListener([None, "never"], ping_error=OSError("gone"))

    with pytest.raises(DatabaseConnectionError, match="health check"):
        async for _ in notifications(listener, interval=INTERVAL, timeout=2.0):
            pytest.fail("no payload expected")

    assert listener.pings == [2.0]
    assert listener.stops == [2.0]
