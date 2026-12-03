"""Call-log correctness: status, timings, usage, request_id, vendor, DB sink."""

from __future__ import annotations

import os
import uuid

import pytest

from app.gateway.upstream import SlowUpstreamMock

from .conftest import make_app, make_settings, parse_sse, post_stream, run_async


def test_ok_stream_populates_log_fields():
    from app.usage import InMemorySink

    sink = InMemorySink()
    mock = SlowUpstreamMock(name="mock-x", chunks=["aa", "bb", "cc"])
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=5.0, max_s=30.0))
    run_async(post_stream(app))
    rec = sink.last()
    assert rec.status == "ok"
    assert rec.vendor == "mock-x"
    assert rec.chunks == 3
    assert rec.first_token_ms is not None
    assert rec.total_ms is not None and rec.total_ms >= rec.first_token_ms
    assert rec.usage["total_tokens"] > 0


def test_request_id_matches_error_frame():
    from app.usage import InMemorySink

    sink = InMemorySink()
    mock = SlowUpstreamMock(first_token_delay=0.5)
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=0.15, max_s=5.0))
    _, raw = run_async(post_stream(app))
    import json

    frame_err = [f for f in parse_sse(raw) if f["event"] == "error"][0]
    payload = json.loads(frame_err["data"])
    assert payload["request_id"] == sink.last().request_id


def test_chunk_count_matches_emitted_frames():
    from app.usage import InMemorySink

    sink = InMemorySink()
    mock = SlowUpstreamMock(chunks=["1", "2", "3", "4", "5"])
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=5.0, max_s=30.0))
    _, raw = run_async(post_stream(app))
    content_frames = [f for f in parse_sse(raw) if f["data"] != "[DONE]"]
    assert sink.last().chunks == len(content_frames) == 5


@pytest.mark.db
@pytest.mark.skipif(not os.environ.get("DATABASE_URL"), reason="DATABASE_URL is not set")
def test_database_sink_persists_row():
    from sqlalchemy import text

    from app.db import make_session_factory
    from app.gateway.sse import CallLogRecord
    from app.usage import DatabaseSink

    url = os.environ["DATABASE_URL"]
    factory = make_session_factory(url)
    org = uuid.uuid4()
    site = uuid.uuid4()
    request_id = "req-" + uuid.uuid4().hex
    sink = DatabaseSink(factory, org_id=org, site_id=site)
    entry = CallLogRecord(request_id=request_id, vendor="mock-x", status="ok", first_token_ms=12, total_ms=40,
                          chunks=3, fallback_attempts=0, usage={"total_tokens": 9})
    run_async(sink.record(entry))
    try:
        with factory() as session:
            row = session.execute(
                text("SELECT status, chunks, usage FROM gw_call_log WHERE request_id = :rid"),
                {"rid": request_id},
            ).one()
        assert row[0] == "ok"
        assert row[1] == 3
        assert row[2]["total_tokens"] == 9
    finally:
        with factory() as session:
            session.execute(text("DELETE FROM gw_call_log WHERE request_id = :rid"), {"rid": request_id})
            session.commit()



def test_ttft_ms_alias_matches_first_token_ms():
    from app.usage import InMemorySink

    sink = InMemorySink()
    mock = SlowUpstreamMock(chunks=["a", "b"])
    app = make_app(mock, sink=sink, settings=make_settings(ttft_s=5.0, max_s=30.0))
    run_async(post_stream(app))
    rec = sink.last()
    assert rec.ttft_ms == rec.first_token_ms
    assert rec.ttft_ms is not None and rec.ttft_ms >= 0


def test_sink_factory_receives_tenant_headers():
    import uuid as _uuid

    from app.usage import InMemorySink

    seen = {}

    def factory(org_id, site_id):
        seen["org"] = org_id
        seen["site"] = site_id
        return InMemorySink()

    mock = SlowUpstreamMock(chunks=["a"])
    app = make_app(mock, sink=InMemorySink(), settings=make_settings(ttft_s=5.0, max_s=30.0),
                   sink_factory=factory)
    run_async(post_stream(app))
    assert seen["org"] == _uuid.UUID("11111111-1111-1111-1111-111111111111")
    assert seen["site"] == _uuid.UUID("22222222-2222-2222-2222-222222222222")
