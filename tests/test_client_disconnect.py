"""AC3: a client disconnect cancels the upstream and logs client_cancelled."""

from __future__ import annotations

import asyncio
import json

from app.gateway.sse import SSEGateway
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock
from app.usage import InMemorySink

from .conftest import FakeRequest, make_settings, parse_sse, run_async


async def _drain(gateway, prompt, request):
    frames = []
    async for chunk in gateway.relay(prompt, request):
        frames.append(chunk)
    return frames


def _build(mock, *, ttft=5.0, max_s=60.0, poll=0.02):
    settings = make_settings(ttft_s=ttft, max_s=max_s)
    sink = InMemorySink()
    gateway = SSEGateway(
        primary=mock,
        ttft_timeout_seconds=settings.ttft_timeout_seconds,
        stream_max_seconds=settings.stream_max_seconds,
        sink=sink,
        poll_interval=poll,
    )
    return gateway, sink


def test_client_disconnect_cancels_upstream():
    inner = SlowUpstreamMock(chunks=["a", "b", "c", "d", "e", "f"], chunk_interval=0.05)
    recorded = RecordingUpstream(inner)
    gateway, sink = _build(recorded)
    request = FakeRequest(disconnect_after=0.12)
    run_async(_drain(gateway, "hi", request))
    assert recorded.cancelled is True
    assert inner.closed is True
    assert sink.last().status == "client_cancelled"


def test_disconnect_status_recorded_in_call_log():
    inner = SlowUpstreamMock(chunks=["a", "b", "c", "d"], chunk_interval=0.05)
    gateway, sink = _build(inner)
    request = FakeRequest(disconnect_after=0.11)
    run_async(_drain(gateway, "hi", request))
    record = sink.last()
    assert record.status == "client_cancelled"
    assert record.error_code is None


def test_disconnect_does_not_emit_done():
    inner = SlowUpstreamMock(chunks=["a", "b", "c", "d"], chunk_interval=0.05)
    gateway, sink = _build(inner)
    request = FakeRequest(disconnect_after=0.11)
    frames = run_async(_drain(gateway, "hi", request))
    parsed = parse_sse(b"".join(frames))
    assert all(f["data"] != "[DONE]" for f in parsed)


def test_disconnect_before_first_token_cancels():
    inner = SlowUpstreamMock(first_token_delay=1.0, chunks=["late"])
    gateway, sink = _build(inner, ttft=5.0)
    request = FakeRequest(disconnect_after=0.1)
    frames = run_async(_drain(gateway, "hi", request))
    assert sink.last().status == "client_cancelled"
    assert inner.closed is True
    # only the cancellation ended the stream, no error frame
    assert frames == []


def test_disconnect_aclose_called_on_protocol_client():
    inner = SlowUpstreamMock(chunks=["a", "b", "c", "d", "e", "f", "g", "h"], chunk_interval=0.06)
    gateway, sink = _build(inner)
    request = FakeRequest(disconnect_after=0.1)
    run_async(_drain(gateway, "hi", request))
    assert inner.closed is True
    assert sink.last().status == "client_cancelled"

