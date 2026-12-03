"""HTTP contract: required tenant headers, stream flag, SSE media type."""

from __future__ import annotations

import httpx

from app.gateway.upstream import SlowUpstreamMock

from .conftest import ORG, SITE, make_app, parse_sse, post_stream, run_async


async def _raw_post(app, body, headers):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post("/v1/chat/completions", json=body, headers=headers)


def test_missing_org_header_returns_422():
    app = make_app(SlowUpstreamMock())
    resp = run_async(_raw_post(app, {"stream": True, "messages": []}, {"X-Site-Id": SITE}))
    assert resp.status_code == 422


def test_invalid_site_uuid_returns_422():
    app = make_app(SlowUpstreamMock())
    resp = run_async(_raw_post(app, {"stream": True, "messages": []}, {"X-Org-Id": ORG, "X-Site-Id": "not-a-uuid"}))
    assert resp.status_code == 422


def test_non_stream_request_rejected():
    app = make_app(SlowUpstreamMock())
    resp = run_async(_raw_post(app, {"stream": False, "messages": []}, {"X-Org-Id": ORG, "X-Site-Id": SITE}))
    assert resp.status_code == 400


def test_stream_response_media_type_and_headers():
    app = make_app(SlowUpstreamMock(chunks=["x"]))
    resp, _ = run_async(post_stream(app))
    assert resp.headers["content-type"].startswith("text/event-stream")
    assert resp.headers.get("cache-control") == "no-cache"


def test_healthz():
    app = make_app(SlowUpstreamMock())
    transport = httpx.ASGITransport(app=app)

    async def _get():
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.get("/healthz")

    health = run_async(_get())
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

