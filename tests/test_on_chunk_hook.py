"""on_chunk hook contract: default pass-through, custom redact/restore transform."""

from __future__ import annotations

from app.gateway.upstream import SlowUpstreamMock

from .conftest import make_app, make_settings, parse_sse, post_stream, run_async


def _deltas(raw):
    import json

    out = []
    for f in parse_sse(raw):
        if f["data"] == "[DONE]" or f["event"] == "error":
            continue
        out.append(json.loads(f["data"])["choices"][0]["delta"]["content"])
    return out


def test_default_hook_is_identity():
    mock = SlowUpstreamMock(chunks=["plain", " text"])
    app = make_app(mock, settings=make_settings(ttft_s=5.0, max_s=30.0), on_chunk=None)
    _, raw = run_async(post_stream(app))
    assert "".join(_deltas(raw)) == "plain text"


def test_custom_hook_transforms_chunks():
    # Simulates a future de-redaction worker: replace masked tokens in the payload.
    def redact(chunk: bytes) -> bytes:
        return chunk.replace(b"SECRET", b"***")

    mock = SlowUpstreamMock(chunks=["a", "SECRET", "b"])
    app = make_app(mock, settings=make_settings(ttft_s=5.0, max_s=30.0), on_chunk=redact)
    _, raw = run_async(post_stream(app))
    assert "".join(_deltas(raw)) == "a***b"


def test_async_hook_supported():
    async def upper(chunk: bytes) -> bytes:
        return chunk.replace(b"x", b"X")

    mock = SlowUpstreamMock(chunks=["x", "x"])
    app = make_app(mock, settings=make_settings(ttft_s=5.0, max_s=30.0), on_chunk=upper)
    _, raw = run_async(post_stream(app))
    assert "".join(_deltas(raw)) == "XX"

