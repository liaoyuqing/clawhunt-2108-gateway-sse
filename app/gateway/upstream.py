"""Upstream vendor adapters and the shipped controllable slow upstream mock.

The gateway depends only on the ``UpstreamClient`` protocol so that a real
vendor client and a test double are interchangeable. ``SlowUpstreamMock`` is
the required deliverable mock: it can inject a first-token delay, an
inter-chunk interval, and a mid-stream failure, and it records whether it was
cancelled and how many chunks it produced.
"""

from __future__ import annotations

import asyncio
import json
from typing import AsyncIterator, Protocol, Sequence, runtime_checkable

from .errors import UpstreamError


def encode_chunk(text: str, *, index: int = 0) -> bytes:
    """Encode one OpenAI-compatible streaming chunk as an SSE data frame."""
    payload = {"object": "chat.completion.chunk", "index": 0,
               "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}]}
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return ("data: " + body + "\n\n").encode("utf-8")


@runtime_checkable
class UpstreamClient(Protocol):
    """Minimal interface a streaming vendor must implement."""

    name: str

    def stream(self, prompt: str) -> AsyncIterator[bytes]:
        ...

    async def aclose(self) -> None:
        ...


class SlowUpstreamMock:
    """Controllable mock upstream used by the demo app and integration tests."""

    def __init__(
        self,
        *,
        name: str = "mock-primary",
        chunks: Sequence[str] | None = None,
        first_token_delay: float = 0.0,
        chunk_interval: float = 0.0,
        error_after_chunks: int | None = None,
        error_before_first: bool = False,
    ) -> None:
        self.name = name
        self.chunks = list(chunks) if chunks is not None else ["Hello", " from", " the", " mock", " upstream"]
        self.first_token_delay = first_token_delay
        self.chunk_interval = chunk_interval
        self.error_after_chunks = error_after_chunks
        self.error_before_first = error_before_first
        self.closed = False
        self.cancelled = False
        self.chunks_yielded = 0
        self.call_count = 0

    async def stream(self, prompt: str) -> AsyncIterator[bytes]:
        self.call_count += 1
        if self.error_before_first:
            raise UpstreamError("mock upstream failed before first token", before_first_token=True)
        try:
            if self.first_token_delay:
                await asyncio.sleep(self.first_token_delay)
            for index, text in enumerate(self.chunks):
                if self.error_after_chunks is not None and index >= self.error_after_chunks:
                    raise UpstreamError(f"mock upstream failed after {index} chunks")
                if index and self.chunk_interval:
                    await asyncio.sleep(self.chunk_interval)
                yield encode_chunk(text, index=index)
                self.chunks_yielded += 1
        except asyncio.CancelledError:
            self.cancelled = True
            raise

    async def aclose(self) -> None:
        self.closed = True
        # aclose is the authoritative cancellation signal used by the gateway
        self.cancelled = True


class RecordingUpstream:
    """Wrap any upstream and record call count and cancellation state."""

    def __init__(self, inner: UpstreamClient) -> None:
        self._inner = inner
        self.name = getattr(inner, "name", "recording")
        self.calls = 0
        self.cancelled = False
        self.closed = False

    async def stream(self, prompt: str) -> AsyncIterator[bytes]:
        self.calls += 1
        async for chunk in self._inner.stream(prompt):
            yield chunk

    async def aclose(self) -> None:
        self.closed = True
        self.cancelled = True
        await self._inner.aclose()

