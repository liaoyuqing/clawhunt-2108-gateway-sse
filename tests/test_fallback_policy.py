"""AC4: after the first token is emitted, an upstream error must NOT fall back."""

from __future__ import annotations

import json

from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock

from .conftest import make_app, make_settings, parse_sse, post_stream, run_async


def test_no_fallback_after_first_token():
    primary_inner = SlowUpstreamMock(name="primary", chunks=["a", "b", "c"], error_after_chunks=1)
    primary = RecordingUpstream(primary_inner)
    secondary = RecordingUpstream(SlowUpstreamMock(name="secondary", chunks=["backup"]))
    app = make_app(primary, fallbacks=[secondary], settings=make_settings(ttft_s=5.0, max_s=30.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert primary.calls == 1
    assert secondary.calls == 0
    assert any(f["event"] == "error" for f in frames)
    assert all(f["data"] != "[DONE]" for f in frames)


def test_fallback_allowed_before_first_token():
    primary = RecordingUpstream(SlowUpstreamMock(name="primary", error_before_first=True))
    secondary = RecordingUpstream(SlowUpstreamMock(name="secondary", chunks=["ok", " done"]))
    app = make_app(primary, fallbacks=[secondary], settings=make_settings(ttft_s=5.0, max_s=30.0))
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert primary.calls == 1
    assert secondary.calls == 1
    assert frames[-1]["data"] == "[DONE]"


def test_fallback_attempts_recorded_in_log():
    from app.usage import InMemorySink

    primary = RecordingUpstream(SlowUpstreamMock(name="primary", error_before_first=True))
    secondary = RecordingUpstream(SlowUpstreamMock(name="secondary", chunks=["ok"]))
    sink = InMemorySink()
    app = make_app(primary, fallbacks=[secondary], sink=sink, settings=make_settings(ttft_s=5.0, max_s=30.0))
    run_async(post_stream(app))
    record = sink.last()
    assert record.fallback_attempts == 1
    assert record.status == "ok"


def test_after_first_token_logs_upstream_error_status():
    from app.usage import InMemorySink

    primary = RecordingUpstream(SlowUpstreamMock(name="primary", chunks=["a", "b"], error_after_chunks=1))
    secondary = RecordingUpstream(SlowUpstreamMock(name="secondary", chunks=["backup"]))
    sink = InMemorySink()
    app = make_app(primary, fallbacks=[secondary], sink=sink, settings=make_settings(ttft_s=5.0, max_s=30.0))
    run_async(post_stream(app))
    record = sink.last()
    assert record.status == "upstream_error_after_first_token"
    assert record.fallback_attempts == 0

