"""AC3, second half: the disconnect must be observed on the real ASGI channel.

`Request.is_disconnected()` is only a polled hint. These cases drive the real
ASGI `http.disconnect` message - once through the watcher itself, once by
closing the relay generator the way Starlette does, and once end to end
through the ASGI app with an injected receive channel.
"""

from __future__ import annotations

import asyncio
import json
import time

from starlette.requests import Request

from app.api import build_app
from app.gateway.disconnect import DisconnectWatcher
from app.gateway.sse import SSEGateway
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock
from app.usage import InMemorySink

from .conftest import ORG, SITE, FakeRequest, make_settings, run_async

BODY = {"model": "mock", "stream": True, "messages": [{"role": "user", "content": "hi"}]}


def _gateway(primary, *, ttft=5.0, max_s=60.0, sink=None):
    settings = make_settings(ttft_s=ttft, max_s=max_s)
    sink = sink or InMemorySink()
    gateway = SSEGateway(
        primary=primary,
        ttft_timeout_seconds=settings.ttft_timeout_seconds,
        stream_max_seconds=settings.stream_max_seconds,
        sink=sink,
        poll_interval=0.02,
    )
    return gateway, sink


def test_watcher_sets_event_on_http_disconnect():
    """The watcher turns a real ASGI http.disconnect into an event."""

    async def scenario() -> bool:
        calls = {"n": 0}

        async def receive():
            calls["n"] += 1
            if calls["n"] == 1:
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        scope = {
            "type": "http",
            "method": "POST",
            "path": "/v1/chat/completions",
            "headers": [],
            "query_string": b"",
        }
        request = Request(scope, receive)
        watcher = DisconnectWatcher(request)
        watcher.start()
        await asyncio.sleep(0.05)
        disconnected = watcher.disconnected
        await watcher.stop()
        return disconnected

    assert run_async(scenario()) is True


def test_abrupt_generator_close_logs_client_cancelled():
    """Closing the iterator (what Starlette does on disconnect) still closes
    the vendor call and records client_cancelled."""

    inner = SlowUpstreamMock(chunks=["a"] * 30, chunk_interval=0.05)
    recorded = RecordingUpstream(inner)
    gateway, sink = _gateway(recorded)

    async def scenario() -> int:
        seen = 0
        generator = gateway.relay("hi", FakeRequest())
        async for _chunk in generator:
            seen += 1
            if seen == 2:
                await generator.aclose()
        await asyncio.sleep(0.1)
        return seen

    seen = run_async(scenario())
    assert seen == 2
    assert recorded.cancelled is True
    assert inner.closed is True
    assert sink.last().status == "client_cancelled"


async def _call_with_disconnect(app, *, disconnect_after: float, limit: float = 15.0):
    """Drive the ASGI app directly and inject http.disconnect mid-stream."""
    body = json.dumps(BODY).encode("utf-8")
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/v1/chat/completions",
        "raw_path": b"/v1/chat/completions",
        "root_path": "",
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"x-org-id", ORG.encode("ascii")),
            (b"x-site-id", SITE.encode("ascii")),
        ],
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }
    state = {"started": False, "disconnected": False}
    started = time.monotonic()
    sent: list[dict] = []

    async def receive():
        if not state["started"]:
            state["started"] = True
            return {"type": "http.request", "body": body, "more_body": False}
        if not state["disconnected"]:
            wait = (started + disconnect_after) - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            state["disconnected"] = True
            return {"type": "http.disconnect"}
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    await asyncio.wait_for(app(scope, receive, send), timeout=limit)
    return sent


def test_asgi_http_disconnect_cancels_upstream_and_logs():
    """End to end: a real http.disconnect stops the stream, closes the vendor
    call and leaves a client_cancelled record."""
    inner = SlowUpstreamMock(chunks=["a"] * 60, chunk_interval=0.05)
    recorded = RecordingUpstream(inner)
    sink = InMemorySink()
    settings = make_settings(ttft_s=5.0, max_s=60.0)
    app = build_app(primary=recorded, fallbacks=[], sink=sink, settings=settings)

    async def scenario():
        sent = await _call_with_disconnect(app, disconnect_after=0.15)
        await asyncio.sleep(0.1)
        return sent

    sent = run_async(scenario())
    started = [m for m in sent if m["type"] == "http.response.start"]
    body_chunks = [
        m for m in sent
        if m["type"] == "http.response.body" and m.get("body")
    ]
    assert started, "the response must have started before the disconnect"
    assert body_chunks, "at least one chunk must reach the client"
    assert recorded.cancelled is True
    assert inner.closed is True
    assert sink.last().status == "client_cancelled"
