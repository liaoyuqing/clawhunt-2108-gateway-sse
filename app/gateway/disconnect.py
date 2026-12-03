"""Client-disconnect detection for a streaming response.

`Request.is_disconnected()` only reports True when an `http.disconnect` message
is *immediately* available on the ASGI receive channel: Starlette wraps the
call in a cancelled anyio scope so a receive that would block is abandoned.
That is enough for a poll loop, but it burns one receive call per poll and it
cannot observe a disconnect that arrives while the channel is idle.

This module runs a single background watcher task that awaits the raw ASGI
receive channel and turns the `http.disconnect` message into an asyncio Event.
The relay waits on that event together with the pending upstream read, so a
disconnect is observed exactly when it happens, with no busy polling.
"""

from __future__ import annotations

import asyncio
from typing import Any


class DisconnectWatcher:
    """Turn the ASGI `http.disconnect` message into an awaitable event."""

    def __init__(self, request: Any) -> None:
        self._request = request
        self._event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def active(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def disconnected(self) -> bool:
        return self._event.is_set()

    @property
    def event(self) -> asyncio.Event:
        """The event that is set when the client disconnects."""
        return self._event

    @property
    def task(self) -> "asyncio.Task[None] | None":
        return self._task

    async def _run(self) -> None:
        receive = getattr(self._request, "receive", None)
        if receive is None:
            return
        try:
            while True:
                message = await receive()
                if message.get("type") == "http.disconnect":
                    self._event.set()
                    return
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - a dead receive channel means no disconnect
            return

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.ensure_future(self._run())

    async def stop(self) -> None:
        task = self._task
        self._task = None
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:  # noqa: BLE001 - shutdown is best effort
            pass

