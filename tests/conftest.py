"""Shared fixtures and async helpers for the streaming gateway tests."""

from __future__ import annotations

import asyncio
import os
import time
import uuid

import httpx
import pytest

from app.api import build_app
from app.config import GatewaySettings
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock
from app.usage import InMemorySink

ORG = "11111111-1111-1111-1111-111111111111"
SITE = "22222222-2222-2222-2222-222222222222"


def run_async(coro):
    return asyncio.run(coro)


def make_settings(ttft_s: float = 5.0, max_s: float = 60.0) -> GatewaySettings:
    return GatewaySettings(ttft_timeout_ms=int(ttft_s * 1000), stream_max_ms=int(max_s * 1000))


def make_app(primary, *, fallbacks=None, sink=None, settings=None, on_chunk=None, sink_factory=None):
    return build_app(
        primary=primary,
        fallbacks=fallbacks or [],
        sink=sink or InMemorySink(),
        settings=settings or make_settings(),
        on_chunk=on_chunk,
        sink_factory=sink_factory,
    )


async def post_stream(app, *, headers=None, payload=None):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        hdrs = {"X-Org-Id": ORG, "X-Site-Id": SITE}
        if headers:
            hdrs.update(headers)
        body = payload or {"model": "mock", "stream": True, "messages": [{"role": "user", "content": "hi"}]}
        response = await client.post("/v1/chat/completions", json=body, headers=hdrs)
        raw = response.content
        return response, raw


def parse_sse(raw: bytes) -> list[dict]:
    frames: list[dict] = []
    text = raw.decode("utf-8")
    for block in text.split("\n\n"):
        if not block.strip():
            continue
        event = None
        data_lines: list[str] = []
        for line in block.split("\n"):
            if line.startswith("event:"):
                event = line[len("event:"):].strip()
            elif line.startswith("data:"):
                data_lines.append(line[len("data:"):].strip())
        frames.append({"event": event, "data": "\n".join(data_lines)})
    return frames


class FakeRequest:
    """Minimal Request stand-in exposing is_disconnected()."""

    def __init__(self, disconnect_after: float | None = None) -> None:
        self._start = time.monotonic()
        self._disconnect_after = disconnect_after

    async def is_disconnected(self) -> bool:
        if self._disconnect_after is None:
            return False
        return (time.monotonic() - self._start) >= self._disconnect_after
