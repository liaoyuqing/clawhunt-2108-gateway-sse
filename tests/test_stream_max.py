"""Total-duration ceiling is separate from the first-token deadline."""

from __future__ import annotations

from app.gateway.sse import SSEGateway
from app.gateway.upstream import SlowUpstreamMock
from app.usage import InMemorySink

from .conftest import FakeRequest, make_settings, parse_sse, run_async


async def _drain(gateway, request):
    frames = []
    async for chunk in gateway.relay("hi", request):
        frames.append(chunk)
    return frames


def _gateway(mock, ttft, max_s):
    settings = make_settings(ttft_s=ttft, max_s=max_s)
    sink = InMemorySink()
    gw = SSEGateway(primary=mock, ttft_timeout_seconds=settings.ttft_timeout_seconds,
                    stream_max_seconds=settings.stream_max_seconds, sink=sink, poll_interval=0.02)
    return gw, sink


def test_total_duration_ceiling_emits_error():
    mock = SlowUpstreamMock(chunks=["a", "b", "c", "d", "e", "f", "g", "h"], chunk_interval=0.1)
    gateway, sink = _gateway(mock, ttft=5.0, max_s=0.25)
    frames = run_async(_drain(gateway, FakeRequest()))
    parsed = parse_sse(b"".join(frames))
    assert parsed[-1]["event"] == "error"
    assert sink.last().status == "stream_max_exceeded"


def test_ttft_not_triggered_by_long_stream():
    # first token fast, total under max -> ok even though total > ttft
    mock = SlowUpstreamMock(chunks=["a", "b", "c"], chunk_interval=0.08)
    gateway, sink = _gateway(mock, ttft=0.15, max_s=5.0)
    frames = run_async(_drain(gateway, FakeRequest()))
    parsed = parse_sse(b"".join(frames))
    assert parsed[-1]["data"] == "[DONE]"
    assert sink.last().status == "ok"

