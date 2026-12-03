"""AC1: a normal streaming call ends with data: [DONE] (integration, real ASGI)."""

from __future__ import annotations

import json

from app.gateway.upstream import SlowUpstreamMock

from .conftest import make_app, parse_sse, post_stream, run_async


def test_normal_stream_ends_with_done():
    mock = SlowUpstreamMock(chunks=["Hello", " world"])
    app = make_app(mock)
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert frames[-1]["data"] == "[DONE]"


def test_content_frames_are_openai_chunks():
    mock = SlowUpstreamMock(chunks=["alpha", "beta"])
    app = make_app(mock)
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    content_frames = [f for f in frames if f["data"] != "[DONE]"]
    assert len(content_frames) == 2
    for frame in content_frames:
        payload = json.loads(frame["data"])
        assert payload["object"] == "chat.completion.chunk"
        assert "choices" in payload


def test_chunk_deltas_reassemble_output():
    mock = SlowUpstreamMock(chunks=["foo", "-", "bar"])
    app = make_app(mock)
    _, raw = run_async(post_stream(app))
    deltas = []
    for frame in parse_sse(raw):
        if frame["data"] == "[DONE]":
            continue
        deltas.append(json.loads(frame["data"])["choices"][0]["delta"]["content"])
    assert "".join(deltas) == "foo-bar"


def test_done_frame_is_only_the_final_frame():
    mock = SlowUpstreamMock(chunks=["a", "b", "c"])
    app = make_app(mock)
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    done_positions = [i for i, f in enumerate(frames) if f["data"] == "[DONE]"]
    assert done_positions == [len(frames) - 1]


def test_empty_upstream_still_emits_done():
    mock = SlowUpstreamMock(chunks=[])
    app = make_app(mock)
    _, raw = run_async(post_stream(app))
    frames = parse_sse(raw)
    assert frames[-1]["data"] == "[DONE]"
    assert len(frames) == 1

