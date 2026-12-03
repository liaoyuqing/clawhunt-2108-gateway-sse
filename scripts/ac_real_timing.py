"""Real-timing evidence for AC2 and AC3 using the shipped default clocks.

The case runners below are importable on purpose: the standard suite replays the
same production path with scaled clocks (tests/test_real_timing_offline.py), so
AC2 and AC3 are reproducible offline and not only through this script.

AC2 uses the documented first-token timeout (15000 ms, taken from the config
default rather than from the shell) against a mock whose first token is delayed
20 s, and measures the wall-clock time until the terminal error frame. AC3
disconnects a client 1.0 s into a slow stream and checks the upstream observed
the cancellation. This is slower than the unit tests on purpose: it proves the
literal acceptance wording with the real defaults.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import GatewaySettings, load_gateway_settings  # noqa: E402
from app.gateway.sse import SSEGateway  # noqa: E402
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock  # noqa: E402
from app.usage import InMemorySink  # noqa: E402

WITHIN = "within"
OVER = "over"


def classify_ttft(ttft_ms: int | None, limit_ms: int) -> str:
    """Classify an observed first-token delay against the TTFT budget."""
    if ttft_ms is None or ttft_ms >= limit_ms:
        return OVER
    return WITHIN


def parse_sse(raw: bytes):
    frames = []
    for block in raw.decode("utf-8").split("\n\n"):
        if not block.strip():
            continue
        event, data = None, []
        for line in block.split("\n"):
            if line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].strip())
        frames.append({"event": event, "data": "\n".join(data)})
    return frames


class DcRequest:
    """Client stub whose is_disconnected() flips after N seconds."""

    def __init__(self, after):
        self._after = after
        self._start = time.monotonic()

    async def is_disconnected(self):
        return (time.monotonic() - self._start) >= self._after


async def drain(gw, req):
    return [c async for c in gw.relay("hi", req)]


def settings_for(*, ttft_ms: int | None = None, stream_max_ms: int | None = None) -> GatewaySettings:
    """Build settings with only the values a case wants to pin."""
    env: dict[str, str] = {}
    if ttft_ms is not None:
        env["GW_TTFT_TIMEOUT_MS"] = str(ttft_ms)
    if stream_max_ms is not None:
        env["GW_STREAM_MAX_MS"] = str(stream_max_ms)
    return load_gateway_settings(env)


async def run_ttft_case(
    *,
    budget_ms: int,
    first_token_delay: float,
    chunks: list[str] | None = None,
    stream_max_ms: int = 5000,
    poll_interval: float = 0.01,
) -> dict:
    """Drive the production relay until the first-token deadline fires."""
    settings = settings_for(ttft_ms=budget_ms, stream_max_ms=stream_max_ms)
    mock = SlowUpstreamMock(first_token_delay=first_token_delay, chunks=chunks or ["late"])
    sink = InMemorySink()
    gateway = SSEGateway(
        primary=mock,
        ttft_timeout_seconds=settings.ttft_timeout_seconds,
        stream_max_seconds=settings.stream_max_seconds,
        sink=sink,
        poll_interval=poll_interval,
    )
    started = time.monotonic()
    frames = await drain(gateway, None)
    elapsed = time.monotonic() - started
    parsed = parse_sse(b"".join(frames))
    errors = [f for f in parsed if f["event"] == "error"]
    code = json.loads(errors[0]["data"])["code"] if errors else None
    record = sink.last()
    ttft_ms = record.total_ms if record is not None else None
    return {
        "settings": settings,
        "frames": parsed,
        "code": code,
        "elapsed": elapsed,
        "ttft_ms": ttft_ms,
        "classification": classify_ttft(ttft_ms, budget_ms),
        "status": record.status if record is not None else None,
    }


async def run_disconnect_case(
    *,
    disconnect_after: float = 1.0,
    chunks: int = 30,
    chunk_interval: float = 0.2,
    ttft_ms: int | None = 15000,
    stream_max_ms: int = 120000,
    poll_interval: float = 0.05,
) -> dict:
    """Disconnect a client mid-stream and report the cancellation evidence."""
    inner = SlowUpstreamMock(chunks=["x"] * chunks, chunk_interval=chunk_interval)
    recorder = RecordingUpstream(inner)
    settings = settings_for(ttft_ms=ttft_ms, stream_max_ms=stream_max_ms)
    sink = InMemorySink()
    gateway = SSEGateway(
        primary=recorder,
        ttft_timeout_seconds=settings.ttft_timeout_seconds,
        stream_max_seconds=settings.stream_max_seconds,
        sink=sink,
        poll_interval=poll_interval,
    )
    started = time.monotonic()
    await drain(gateway, DcRequest(disconnect_after))
    elapsed = time.monotonic() - started
    record = sink.last()
    return {
        "elapsed": elapsed,
        "cancelled": recorder.cancelled,
        "closed": inner.closed,
        "status": record.status if record is not None else None,
    }


async def ac2_real():
    # No environment overrides: the documented defaults must be in force.
    settings = load_gateway_settings({})
    case = await run_ttft_case(
        budget_ms=settings.ttft_timeout_ms,
        first_token_delay=20.0,
        stream_max_ms=settings.stream_max_ms,
        poll_interval=0.1,
    )
    ok = (
        case["code"] == "TTFT_TIMEOUT"
        and 14.5 <= case["elapsed"] <= 16.5
        and case["status"] == "ttft_timeout"
        and case["classification"] == OVER
    )
    detail = "elapsed=%.2fs code=%s log_status=%s log_total_ms=%sms budget=%dms source=%s" % (
        case["elapsed"], case["code"], case["status"], case["ttft_ms"],
        settings.ttft_timeout_ms, settings.ttft_source,
    )
    return ok, "AC2 " + detail


async def ac3_real():
    case = await run_disconnect_case(disconnect_after=1.0)
    ok = (
        case["cancelled"] is True
        and case["closed"] is True
        and case["status"] == "client_cancelled"
        and case["elapsed"] <= 2.0
    )
    detail = "elapsed=%.2fs cancelled=%s log_status=%s" % (
        case["elapsed"], case["cancelled"], case["status"],
    )
    return ok, "AC3 " + detail


async def main() -> int:
    rows = [await ac2_real(), await ac3_real()]
    lines = ["scenario | passed | detail"]
    ok = True
    for passed, detail in rows:
        verdict = "PASS" if passed else "FAIL"
        lines.append(verdict + " | " + str(passed) + " | " + detail)
        ok = ok and passed
    text = "\n".join(lines) + "\n"
    out = Path(__file__).resolve().parents[1] / "docs" / "checks" / "ac-real-timing.log"
    out.write_text(text, encoding="utf-8")
    print(text)
    print("RESULT: " + ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
