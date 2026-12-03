"""Gateway settings. Every value is read from the environment and nothing has
an implicit fallback: a missing or malformed variable raises ConfigError so the
process fails closed at startup.

`GW_TTFT_TIMEOUT_MS` and `GW_STREAM_MAX_MS` carry the values documented by the
ticket (15000 and 120000 ms). They are mandatory environment variables: the
constants below record those ticket-documented values for reference and for the
error messages, but the loader never silently substitutes them.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping

TTFT_ENV = "GW_TTFT_TIMEOUT_MS"
STREAM_MAX_ENV = "GW_STREAM_MAX_MS"
DATABASE_URL_ENV = "DATABASE_URL"

# Ticket-documented reference values. NOT implicit defaults: both variables are
# mandatory and must be provided through the environment.
TTFT_REFERENCE_MS = 15000
STREAM_MAX_REFERENCE_MS = 120000

TTFT_MIN_MS = 1
TTFT_MAX_MS = 120000
STREAM_MAX_CEILING_MS = 3600000


class ConfigError(RuntimeError):
    """Raised when a mandatory environment variable is missing or malformed."""


@dataclass(frozen=True)
class GatewaySettings:
    ttft_timeout_ms: int
    stream_max_ms: int

    @property
    def ttft_timeout_seconds(self) -> float:
        return self.ttft_timeout_ms / 1000.0

    @property
    def stream_max_seconds(self) -> float:
        return self.stream_max_ms / 1000.0


@dataclass(frozen=True)
class Settings:
    """Everything the gateway process needs, all of it from the environment."""

    database_url: str
    gateway: GatewaySettings


def _require_int(source: Mapping[str, str], name: str, reference_ms: int) -> int:
    raw = source.get(name)
    if raw is None or raw == "":
        raise ConfigError(
            f"missing required environment variable: {name} "
            f"(ticket-documented value {reference_ms})"
        )
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be an integer number of milliseconds") from exc


def load_gateway_settings(env: Mapping[str, str] | None = None) -> GatewaySettings:
    source = os.environ if env is None else env
    ttft = _require_int(source, TTFT_ENV, TTFT_REFERENCE_MS)
    stream_max = _require_int(source, STREAM_MAX_ENV, STREAM_MAX_REFERENCE_MS)
    if not (TTFT_MIN_MS <= ttft <= TTFT_MAX_MS):
        raise ConfigError(f"{TTFT_ENV} must be within [{TTFT_MIN_MS}, {TTFT_MAX_MS}] ms (1..120s)")
    if stream_max <= 0 or stream_max > STREAM_MAX_CEILING_MS:
        raise ConfigError(f"{STREAM_MAX_ENV} must be within (0, {STREAM_MAX_CEILING_MS}] ms")
    if ttft > stream_max:
        raise ConfigError(f"{TTFT_ENV} must not exceed {STREAM_MAX_ENV}")
    return GatewaySettings(ttft_timeout_ms=ttft, stream_max_ms=stream_max)


def load_database_url(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    url = source.get(DATABASE_URL_ENV)
    if not url:
        raise ConfigError(f"missing required environment variable: {DATABASE_URL_ENV}")
    return url


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Load the full process configuration; any missing variable is fatal."""
    source = os.environ if env is None else env
    return Settings(
        database_url=load_database_url(source),
        gateway=load_gateway_settings(source),
    )

