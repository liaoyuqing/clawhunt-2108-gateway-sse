"""SSE relay: transparent OpenAI-compatible streaming with a first-token
timeout, client-disconnect cancellation, and a strict
no-fallback-after-first-token policy.

The relay never buffers a whole response before returning: it drives an async
generator that yields each upstream chunk to the HTTP layer the moment it
arrives. Two independent clocks are enforced: a first-token (TTFT) deadline
that bounds ONLY the wait for the very first chunk, and a separate
total-duration ceiling that bounds the whole stream. The two are never merged.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Awaitable, Callable, Sequence

from .errors import (
    ClientDisconnected,
    StreamMaxExceededError,
    TTFTTimeoutError,
    UpstreamError,
)
from .disconnect import DisconnectWatcher
from .upstream import UpstreamClient

OnChunk = Callable[[bytes], "bytes | Awaitable[bytes]"]


def done_frame() -> bytes:
    return b"data: [DONE]\n\n"


def error_frame(code: str, request_id: str, message: str = "") -> bytes:
    payload: dict[str, Any] = {"code": code, "request_id": request_id}
    if message:
        payload["message"] = message
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return ("event: error\ndata: " + body + "\n\n").encode("utf-8")


def _identity(chunk: bytes) -> bytes:
    """Default on_chunk hook: pass the upstream bytes through untouched."""
    return chunk


@dataclass
class CallLogRecord:
    request_id: str
    vendor: str = ""
    status: str = "ok"
    first_token_ms: int | None = None
    total_ms: int | None = None
    chunks: int = 0
    fallback_attempts: int = 0
    usage: dict[str, Any] = field(default_factory=dict)
    error_code: str | None = None

    def usage_tokens(self) -> int:
        return int(self.usage.get("total_tokens", 0))

    @property
    def ttft_ms(self) -> int | None:
        """First-token latency. The persisted column is named first_token_ms;
        ttft_ms is the name used by the ticket text."""
        return self.first_token_ms


class CallLogSink:
    """Interface every call-log sink implements."""

    async def record(self, entry: CallLogRecord) -> None:  # pragma: no cover - interface
        raise NotImplementedError


@dataclass
class _Outcome:
    kind: str
    value: Any = None


class SSEGateway:
    """Relay upstream SSE chunks to a client with hard streaming guarantees."""

    def __init__(
        self,
        *,
        primary: UpstreamClient,
        fallbacks: Sequence[UpstreamClient] = (),
        ttft_timeout_seconds: float,
        stream_max_seconds: float,
        sink: CallLogSink,
        on_chunk: OnChunk | None = None,
        poll_interval: float = 0.02,
    ) -> None:
        if ttft_timeout_seconds <= 0:
            raise ValueError("ttft_timeout_seconds must be positive")
        if stream_max_seconds <= 0:
            raise ValueError("stream_max_seconds must be positive")
        self.primary = primary
        self.fallbacks = list(fallbacks)
        self.ttft_timeout_seconds = ttft_timeout_seconds
        self.stream_max_seconds = stream_max_seconds
        self.sink = sink
        self.on_chunk = on_chunk or _identity
        self.poll_interval = poll_interval
        self._background: "set[asyncio.Future[Any]]" = set()

    async def _apply_hook(self, chunk: bytes) -> bytes:
        result = self.on_chunk(chunk)
        if asyncio.isfuture(result) or hasattr(result, "__await__"):
            result = await result  # type: ignore[misc]
        return result  # type: ignore[return-value]

    async def _await_next(
        self,
        pending: "asyncio.Future[Any]",
        request: Any,
        deadline: float,
        watcher: "DisconnectWatcher | None" = None,
    ) -> _Outcome:
        """Wait for the next upstream chunk, but never past ``deadline`` and
        never ignore a client disconnect.

        The pending upstream read and the disconnect event are awaited together,
        so a disconnect is observed the moment it happens instead of being
        detected by a polling loop. This helper only awaits; the caller does
        the yielding so the generator stays flat and easy to audit."""
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return _Outcome("timeout")
            budget = min(self.poll_interval, remaining)
            waits = {pending}
            disconnect_wait = None
            if watcher is not None and watcher.active and not watcher.disconnected:
                disconnect_wait = asyncio.ensure_future(watcher.event.wait())
                waits.add(disconnect_wait)
            try:
                done, _ = await asyncio.wait(waits, timeout=budget, return_when=asyncio.FIRST_COMPLETED)
            finally:
                if disconnect_wait is not None and not disconnect_wait.done():
                    disconnect_wait.cancel()
                    try:
                        await disconnect_wait
                    except BaseException:  # noqa: BLE001 - cancellation is best effort
                        pass
            if pending in done:
                try:
                    return _Outcome("chunk", pending.result())
                except StopAsyncIteration:
                    return _Outcome("end")
                except UpstreamError as exc:
                    return _Outcome("error", exc)
                except Exception as exc:  # noqa: BLE001 - normalize unknown vendor errors
                    return _Outcome("error", UpstreamError(str(exc)))
            if watcher is not None and watcher.disconnected:
                return _Outcome("disconnect")
            if await self._is_disconnected(request):
                return _Outcome("disconnect")

    def _detach(self, coro: "Awaitable[Any]") -> None:
        """Run one cleanup coroutine in its own task.

        A cancelled stream task cannot await its own cleanup: Starlette cancels
        the streaming task group the moment it observes ``http.disconnect``, and
        every await point inside a cancelled scope raises immediately. Closing
        the vendor call and writing the call log are therefore handed to
        detached tasks that outlive the cancellation."""
        task = asyncio.ensure_future(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _finalize(self, entry: CallLogRecord, content_chars: int, started: float) -> None:
        entry.usage = self._usage(content_chars)
        entry.total_ms = int((time.monotonic() - started) * 1000)

    async def relay(self, prompt: str, request: Any) -> AsyncIterator[bytes]:
        request_id = uuid.uuid4().hex
        started = time.monotonic()
        ttft_deadline = started + self.ttft_timeout_seconds
        hard_deadline = started + self.stream_max_seconds

        entry = CallLogRecord(request_id=request_id)
        vendors = [self.primary, *self.fallbacks]
        vendor_index = 0
        emitted = 0
        content_chars = 0
        active_vendor: Any = None
        active_pending: "asyncio.Future[Any] | None" = None
        completed = False

        # A single watcher consumes the ASGI receive channel and turns the
        # http.disconnect message into an event we can await next to the
        # upstream read.
        watcher = DisconnectWatcher(request)
        watcher.start()

        try:
            while True:
                vendor = vendors[vendor_index]
                active_vendor = vendor
                entry.vendor = getattr(vendor, "name", "unknown")
                iterator = vendor.stream(prompt).__aiter__()
                pending: "asyncio.Future[Any]" = asyncio.ensure_future(anext(iterator))
                active_pending = pending
                first_deadline = min(ttft_deadline, hard_deadline)
                outcome = await self._await_next(pending, request, first_deadline, watcher)

                if outcome.kind == "disconnect":
                    await self._cancel(pending, vendor)
                    entry.status = "client_cancelled"
                    break
                if outcome.kind == "timeout":
                    await self._cancel(pending, vendor)
                    if time.monotonic() >= hard_deadline:
                        entry.status = "stream_max_exceeded"
                        entry.error_code = StreamMaxExceededError.code
                        yield error_frame("STREAM_MAX_EXCEEDED", request_id, "stream duration limit reached")
                    else:
                        entry.status = "ttft_timeout"
                        entry.error_code = TTFTTimeoutError.code
                        yield error_frame("TTFT_TIMEOUT", request_id, "first token timeout")
                    break
                if outcome.kind == "error":
                    exc = outcome.value
                    await self._cancel(pending, vendor)
                    if emitted == 0 and exc.before_first_token and vendor_index + 1 < len(vendors):
                        entry.fallback_attempts += 1
                        vendor_index += 1
                        continue
                    entry.status = (
                        "upstream_error_before_first_token" if emitted == 0
                        else "upstream_error_after_first_token"
                    )
                    entry.error_code = exc.code
                    yield error_frame(exc.code, request_id, str(exc))
                    break
                if outcome.kind == "end":
                    entry.status = "ok"
                    break

                # ---- first chunk arrived within the TTFT window ----
                entry.first_token_ms = int((time.monotonic() - started) * 1000)
                chunk = await self._apply_hook(outcome.value)
                entry.chunks += 1
                content_chars += len(outcome.value)
                emitted += 1
                yield chunk

                # ---- remaining chunks: bounded by total duration + disconnect ----
                while True:
                    pending = asyncio.ensure_future(anext(iterator))
                    active_pending = pending
                    outcome = await self._await_next(pending, request, hard_deadline, watcher)
                    if outcome.kind == "chunk":
                        chunk = await self._apply_hook(outcome.value)
                        entry.chunks += 1
                        content_chars += len(outcome.value)
                        yield chunk
                        continue
                    if outcome.kind == "end":
                        entry.status = "ok"
                        break
                    if outcome.kind == "disconnect":
                        await self._cancel(pending, vendor)
                        entry.status = "client_cancelled"
                        break
                    if outcome.kind == "timeout":
                        await self._cancel(pending, vendor)
                        entry.status = "stream_max_exceeded"
                        entry.error_code = StreamMaxExceededError.code
                        yield error_frame("STREAM_MAX_EXCEEDED", request_id, "stream duration limit reached")
                        break
                    # outcome.kind == "error"
                    await self._cancel(pending, vendor)
                    entry.status = "upstream_error_after_first_token"
                    entry.error_code = outcome.value.code
                    yield error_frame(outcome.value.code, request_id, str(outcome.value))
                    break
                break
            completed = True
        except (asyncio.CancelledError, GeneratorExit):
            # The HTTP layer tore the stream down: the client is gone, so the
            # vendor call is cancelled and the call is recorded as
            # client_cancelled. Both steps run as detached tasks because this
            # scope is already cancelled and may not await.
            if not completed and entry.status == "ok":
                entry.status = "client_cancelled"
            self._finalize(entry, content_chars, started)
            self._detach(self._cancel(active_pending, active_vendor))
            self._detach(self.sink.record(entry))
            raise
        finally:
            await watcher.stop()

        self._finalize(entry, content_chars, started)
        if entry.status == "ok":
            yield done_frame()
        await self.sink.record(entry)

    @staticmethod
    async def _is_disconnected(request: Any) -> bool:
        if request is None:
            return False
        probe = getattr(request, "is_disconnected", None)
        if probe is None:
            return False
        try:
            return bool(await probe())
        except Exception:  # noqa: BLE001 - disconnect probing must never raise
            return False

    @staticmethod
    async def _cancel(pending: "asyncio.Future[Any]", vendor: Any) -> None:
        if pending is not None and not pending.done():
            pending.cancel()
        if pending is not None:
            try:
                await pending
            except (asyncio.CancelledError, StopAsyncIteration):
                pass
            except Exception:  # noqa: BLE001 - cancellation is best effort
                pass
        if vendor is not None:
            try:
                await vendor.aclose()
            except Exception:  # noqa: BLE001 - close is best effort
                pass

    @staticmethod
    def _usage(content_chars: int) -> dict[str, Any]:
        tokens = max(0, (content_chars + 3) // 4)
        return {"prompt_tokens": 0, "completion_tokens": tokens, "total_tokens": tokens}
