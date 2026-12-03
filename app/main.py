"""Demo application wiring a controllable mock upstream into the SSE gateway.

Importing this module is the startup gate: the environment is read once and a
missing variable raises ConfigError, so the process refuses to start in a
half-configured state.
"""

from __future__ import annotations

from .api import build_app
from .config import load_settings
from .gateway.upstream import SlowUpstreamMock
from .usage import InMemorySink


def create_demo_app():
    settings = load_settings()
    sink = InMemorySink()
    primary = SlowUpstreamMock(name="mock-primary", chunk_interval=0.01)
    return build_app(
        primary=primary,
        sink=sink,
        settings=settings.gateway,
    )


app = create_demo_app()

