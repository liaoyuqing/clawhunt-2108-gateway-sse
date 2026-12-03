"""Gateway settings.

Every value comes from the environment. Two families behave differently and the
difference is deliberate:

* ``DATABASE_URL`` is mandatory. A missing connection string must stop the
  process, so there is no default and ``ConfigError`` is raised at load time.
* ``GW_TTFT_TIMEOUT_MS`` and ``GW_STREAM_MAX_MS`` are documented by the ticket
  (15000 and 120000 ms), so those numbers are real defaults rather than secrets.
  The loader prefers the environment and falls back to the documented value,
  recording where each one came from (``env`` or ``default``) so ``/healthz`` and
  the call log can echo it.

Having a default is not the same as skipping validation: both values are still
range-checked, must stay ordered, and a malformed value still raises
``ConfigError`` instead of silently degrading to the default.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping

TTFT_ENV = "GW_TTFT_TIMEOUT_MS"
STREAM_MAX_ENV = "GW_STREAM_MAX_MS"
DATABASE_URL_ENV = "DATABASE_URL"

# Values documented by the ticket. These are used when the variable is absent.
TTFT_DOCUMENTED_DEFAULT_MS = 15000
STREAM_MAX_DOCUMENTED_DEFAULT_MS = 120000

# Aliases kept for the evidence scripts and for backwards compatibility.
TTFT_REFERENCE_MS = TTFT_DOCUMENTED_DEFAULT_MS
STREAM_MAX_REFERENCE_MS = STREAM_MAX_DOCUMENTED_DEFAULT_MS

TTFT_MIN_MS = 1
TTFT_MAX_MS = 120000
STREAM_MAX_CEILING_MS = 3600000

SOURCE_ENV = "env"
SOURCE_DEFAULT = "default"


class ConfigError(RuntimeError):
    """Raised when a mandatory variable is missing or any value is malformed."""


@dataclass(frozen=True)
class GatewaySettings:
    ttft_timeout_ms: int
    stream_max_ms: int
    ttft_source: str = SOURCE_ENV
    stream_max_source: str = SOURCE_ENV

    @property
    def ttft_timeout_seconds(self) -> float:
        return self.ttft_timeout_ms / 1000.0

    @property
    def stream_max_seconds(self) -> float:
        return self.stream_max_ms / 1000.0

    def describe(self) -> dict[str, object]:
        """Flat view for /healthz and startup logs."""
        return {
            "ttft_timeout_ms": self.ttft_timeout_ms,
            "ttft_source": self.ttft_source,
            "stream_max_ms": self.stream_max_ms,
            "stream_max_source": self.stream_max_source,
        }


@dataclass(frozen=True)
class Settings:
    """Everything the gateway process needs, all of it from the environment."""

    database_url: str
    gateway: GatewaySettings


def _resolve_ms(source: Mapping[str, str], name: str, documented_default_ms: int) -> tuple[int, str]:
    """Environment wins; an absent or empty value falls back to the ticket value."""
    raw = source.get(name)
    if raw is None or str(raw).strip() == "":
        return documented_default_ms, SOURCE_DEFAULT
    try:
        return int(str(raw).strip()), SOURCE_ENV
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be an integer number of milliseconds") from exc


def load_gateway_settings(env: Mapping[str, str] | None = None) -> GatewaySettings:
    source = os.environ if env is None else env
    ttft, ttft_source = _resolve_ms(source, TTFT_ENV, TTFT_DOCUMENTED_DEFAULT_MS)
    stream_max, stream_source = _resolve_ms(source, STREAM_MAX_ENV, STREAM_MAX_DOCUMENTED_DEFAULT_MS)
    if not (TTFT_MIN_MS <= ttft <= TTFT_MAX_MS):
        raise ConfigError(f"{TTFT_ENV} must be within [{TTFT_MIN_MS}, {TTFT_MAX_MS}] ms (1..120s)")
    if stream_max <= 0 or stream_max > STREAM_MAX_CEILING_MS:
        raise ConfigError(f"{STREAM_MAX_ENV} must be within (0, {STREAM_MAX_CEILING_MS}] ms")
    if ttft > stream_max:
        raise ConfigError(f"{TTFT_ENV} must not exceed {STREAM_MAX_ENV}")
    return GatewaySettings(
        ttft_timeout_ms=ttft,
        stream_max_ms=stream_max,
        ttft_source=ttft_source,
        stream_max_source=stream_source,
    )


def load_database_url(env: Mapping[str, str] | None = None) -> str:
    """The connection string is mandatory: no default, fail closed."""
    source = os.environ if env is None else env
    url = source.get(DATABASE_URL_ENV)
    if not url:
        raise ConfigError(f"missing required environment variable: {DATABASE_URL_ENV}")
    return url


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Load the full process configuration; a missing connection string is fatal."""
    source = os.environ if env is None else env
    return Settings(
        database_url=load_database_url(source),
        gateway=load_gateway_settings(source),
    )
