"""Offline replay of the AC2/AC3 real-timing cases with scaled clocks.

Both cases call the same importable runners that scripts/ac_real_timing.py uses
for the wall-clock evidence, so the standard suite drives the production path
(app/gateway/sse.py plus app/gateway/disconnect.py) instead of a private copy.
The budget is scaled to 200 ms against the documented 15000 ms and the client
disconnects after 100 ms instead of 1 s: the branch that fires is the same one,
only the clock is smaller.
"""

from __future__ import annotations

from scripts.ac_real_timing import OVER, WITHIN, classify_ttft, run_disconnect_case, run_ttft_case

from .conftest import run_async


def test_ttft_timeout_fires_offline_with_scaled_clock():
    case = run_async(
        run_ttft_case(budget_ms=200, first_token_delay=0.6, chunks=["late"], poll_interval=0.01)
    )
    events = [f["event"] for f in case["frames"]]
    assert events == ["error"]  # no [DONE], no partial content frames
    assert case["code"] == "TTFT_TIMEOUT"
    assert 200 <= case["ttft_ms"] < 800  # fired at the budget, long before 600 ms
    assert case["classification"] == OVER
    assert case["status"] == "ttft_timeout"
    assert classify_ttft(199, 200) == WITHIN


def test_client_disconnect_cancels_upstream_offline():
    case = run_async(
        run_disconnect_case(disconnect_after=0.1, chunks=20, chunk_interval=0.05, poll_interval=0.02)
    )
    assert case["cancelled"] is True
    assert case["closed"] is True
    assert case["status"] == "client_cancelled"
    assert case["elapsed"] < 2.0
