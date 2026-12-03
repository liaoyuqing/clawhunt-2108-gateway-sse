"""Emit a machine-readable AC evidence log for the four acceptance criteria.

Every scenario below is driven through the REAL gateway (async generator) or the
REAL ASGI app. The output has a fixed field set: AC / item / expected / actual /
evidence. Downstream reviewers can diff this log rather than reading images.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.api import build_app  # noqa: E402
from app.config import GatewaySettings  # noqa: E402
from app.gateway.sse import SSEGateway  # noqa: E402
from app.gateway.upstream import RecordingUpstream, SlowUpstreamMock  # noqa: E402
from app.usage import InMemorySink  # noqa: E402
import httpx  # noqa: E402

ORG = "11111111-1111-1111-1111-111111111111"
SITE = "22222222-2222-2222-2222-222222222222"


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


async def run_asgi(app, payload=None):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json=payload or {"stream": True, "messages": [{"role": "user", "content": "hi"}]},
            headers={"X-Org-Id": ORG, "X-Site-Id": SITE},
        )
        return resp.content


class ClockedRequest:
    def __init__(self, disconnect_after=None):
        import time as _t
        self._t = _t
        self._start = _t.monotonic()
        self._after = disconnect_after

    async def is_disconnected(self):
        if self._after is None:
            return False
        return (self._t.monotonic() - self._start) >= self._after


async def drain(gateway, request):
    return [c async for c in gateway.relay("hi", request)]


def settings(ttft, max_s):
    return GatewaySettings(ttft_timeout_ms=int(ttft * 1000), stream_max_ms=int(max_s * 1000))


async def main() -> int:
    rows = []

    # AC1: normal stream ends with data: [DONE]
    app = build_app(primary=SlowUpstreamMock(chunks=["Hello", " world"]), sink=InMemorySink(),
                    settings=settings(5, 60))
    frames = parse_sse(await run_asgi(app))
    rows.append(("AC1", "last frame data", "[DONE]", frames[-1]["data"], "docs/checks/ac-states.log"))

    # AC2: TTFT timeout (scaled: first token 0.5s, deadline 0.2s)
    app2 = build_app(primary=SlowUpstreamMock(first_token_delay=0.5), sink=InMemorySink(),
                     settings=settings(0.2, 5))
    import time
    t0 = time.monotonic()
    frames2 = parse_sse(await run_asgi(app2))
    elapsed = round(time.monotonic() - t0, 3)
    err = [f for f in frames2 if f["event"] == "error"][0]
    code = json.loads(err["data"])["code"]
    rows.append(("AC2", "error frame code", "TTFT_TIMEOUT", code, "docs/checks/ac-states.log"))
    rows.append(("AC2", "elapsed_below_half_second", "lt0.5", f"{elapsed}s", "docs/checks/ac-states.log"))

    # AC3: client disconnect after 0.12s cancels upstream
    inner = SlowUpstreamMock(chunks=["a", "b", "c", "d", "e", "f"], chunk_interval=0.05)
    rec = RecordingUpstream(inner)
    sink3 = InMemorySink()
    gw3 = SSEGateway(primary=rec, ttft_timeout_seconds=5, stream_max_seconds=60, sink=sink3, poll_interval=0.02)
    await drain(gw3, ClockedRequest(0.12))
    rows.append(("AC3", "upstream cancelled", "True", str(rec.cancelled), "docs/checks/ac-states.log"))
    rows.append(("AC3", "call_log status", "client_cancelled", sink3.last().status, "docs/checks/ac-states.log"))

    # AC4: no fallback after first token (vendor_calls == 1)
    prim = RecordingUpstream(SlowUpstreamMock(name="primary", chunks=["a", "b", "c"], error_after_chunks=1))
    sec = RecordingUpstream(SlowUpstreamMock(name="secondary", chunks=["backup"]))
    app4 = build_app(primary=prim, fallbacks=[sec], sink=InMemorySink(), settings=settings(5, 30))
    await run_asgi(app4)
    rows.append(("AC4", "primary vendor calls", "1", str(prim.calls), "docs/checks/ac-states.log"))
    rows.append(("AC4", "secondary vendor calls", "0", str(sec.calls), "docs/checks/ac-states.log"))

    out = Path(__file__).resolve().parents[1] / "docs" / "checks" / "ac-states.log"
    out.parent.mkdir(parents=True, exist_ok=True)
    lines = ["ac | item | expected | actual | evidence"]
    ok = True
    for ac, item, expected, actual, ev in rows:
        if expected == "lt0.5":
            passed = float(str(actual).rstrip("s")) < 0.5
        else:
            passed = str(expected) == str(actual)
        status = "PASS" if passed else "FAIL"
        if not passed:
            ok = False
        lines.append(f"{ac} | {item} | {expected} | {actual} | {ev} | {status}")
    text = "\n".join(lines) + "\n"
    out.write_text(text, encoding="utf-8")
    print(text)
    print("RESULT: " + ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

