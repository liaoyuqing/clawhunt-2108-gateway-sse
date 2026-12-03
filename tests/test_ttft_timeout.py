"""AC2: a slow first token trips TTFT_TIMEOUT well before 15s (scaled clocks)."""

from __future__ import annotations

import json
import time

import pytest

from app.gateway.errors import TTFTTimeoutError
from app.gateway.sse import SSEGateway
from app.gateway.upstream import SlowUpstreamMock
from app.usage import InMemorySink

from .conftest import FakeRequest, make_app, make_settings, parse_sse, post_stream, run_async


def test_ttft_timeout_emits_error_event():
    mock = SlowUpstreamMock(first_token_delay=0.5, chunks=["late"])
    sink = InMemorySink()
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=0.2, max_s=5.0))
    started = time.monotonic()
    _, raw = run_async(post_stream(app))
    elapsed = time.monotonic() - started
    frames = parse_sse(raw)
    err = [f for f in frames if f["event"] == "error"]
    assert len(err) == 1
    assert json.loads(err[0]["data"])["code"] == "TTFT_TIMEOUT"
    assert elapsed < 0.5  # did not wait for the 0.5s first token
    assert frames[-1]["event"] == "error"


def test_ttft_error_frame_carries_request_id():
    mock = SlowUpstreamMock(first_token_delay=0.5)
    sink = InMemorySink()
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=0.15, max_s=5.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    payload = json.loads([f for f in frames if f["event"] == "error"][0]["data"])
    assert len(payload["request_id"]) == 32
    assert payload["code"] == "TTFT_TIMEOUT"


def test_ttft_timeout_logs_status():
    mock = SlowUpstreamMock(first_token_delay=0.5)
    sink = InMemorySink()
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=0.15, max_s=5.0))
    run_async(post_stream(app))
    record = sink.last()
    assert record.status == "ttft_timeout"
    assert record.first_token_ms is None
    assert record.error_code == "TTFT_TIMEOUT"


def test_first_token_before_deadline_proceeds():
    mock = SlowUpstreamMock(first_token_delay=0.05, chunks=["ok", "!"])
    app = make_app(mock, settings=make_settings(ttft_s=0.5, max_s=5.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert frames[-1]["data"] == "[DONE]"
    assert not any(f["event"] == "error" for f in frames)


def test_ttft_timeout_ends_stream_without_done():
    mock = SlowUpstreamMock(first_token_delay=0.5)
    app = make_app(mock, settings=make_settings(ttft_s=0.15, max_s=5.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert all(f["data"] != "[DONE]" for f in frames)
    assert frames[-1]["event"] == "error"


def test_ttft_deadline_only_bounds_first_token_not_total():
    # Slow chunk cadence, fast first token: TTFT must NOT fire mid-stream.
    mock = SlowUpstreamMock(first_token_delay=0.02, chunk_interval=0.05, chunks=["a", "b", "c", "d"])
    sink = InMemorySink()
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=0.1, max_s=5.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert frames[-1]["data"] == "[DONE]"
    assert sink.last().status == "ok"
    assert sink.last().chunks == 4

