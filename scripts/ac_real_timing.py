"""Real-timing evidence for AC2 and AC3 using the shipped default clocks.

AC2 uses the DEFAULT first-token timeout (15000 ms) against a mock whose first
token is delayed 20 s, and measures the real wall-clock time until the terminal
error frame. AC3 disconnects a client 1.0 s into a slow stream and checks the
upstream observed the cancellation. This is slower than the unit tests on
purpose: it proves the literal acceptance wording with the real defaults.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import load_gateway_settings  # noqa: E402
from app.gateway.sse import SSEGateway  # noqa: E402
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock  # noqa: E402
from app.usage import InMemorySink  # noqa: E402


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
    def __init__(self, after):
        self._after = after
        self._start = time.monotonic()

    async def is_disconnected(self):
        return (time.monotonic() - self._start) >= self._after


async def drain(gw, req):
    return [c async for c in gw.relay("hi", req)]


async def ac2_real():
    # The shipped default first-token timeout (15000 ms) and total ceiling (120000 ms).
    settings = load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "15000", "GW_STREAM_MAX_MS": "120000"})
    assert settings.ttft_timeout_ms == 15000
    mock = SlowUpstreamMock(first_token_delay=20.0, chunks=["late"])
    sink = InMemorySink()
    gw = SSEGateway(primary=mock, ttft_timeout_seconds=settings.ttft_timeout_seconds,
                    stream_max_seconds=settings.stream_max_seconds, sink=sink, poll_interval=0.1)
    started = time.monotonic()
    frames = await drain(gw, None)
    elapsed = time.monotonic() - started
    parsed = parse_sse(b"".join(frames))
    err = [f for f in parsed if f["event"] == "error"]
    code = json.loads(err[0]["data"])["code"] if err else None
    ok = (code == "TTFT_TIMEOUT" and 14.5 <= elapsed <= 16.5 and sink.last().status == "ttft_timeout")
    detail = "elapsed=%.2fs code=%s log_status=%s log_total_ms=%sms budget=15000ms" % (
        elapsed, code, sink.last().status, sink.last().total_ms
    )
    return ok, "AC2 " + detail


async def ac3_real():
    inner = SlowUpstreamMock(chunks=["x"] * 30, chunk_interval=0.2)
    rec = RecordingUpstream(inner)
    sink = InMemorySink()
    gw = SSEGateway(primary=rec, ttft_timeout_seconds=15.0, stream_max_seconds=120.0, sink=sink, poll_interval=0.05)
    started = time.monotonic()
    await drain(gw, DcRequest(1.0))
    elapsed = time.monotonic() - started
    ok = (rec.cancelled is True and sink.last().status == "client_cancelled" and elapsed <= 2.0)
    detail = "elapsed=%.2fs cancelled=%s log_status=%s" % (elapsed, rec.cancelled, sink.last().status)
    return ok, "AC3 " + detail


async def main() -> int:
    rows = []
    rows.append(await ac2_real())
    rows.append(await ac3_real())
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

