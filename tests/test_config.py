"""Config contract: mandatory env vars, documented bounds, fail-closed secrets."""

from __future__ import annotations

import pytest

from app.config import (
    ConfigError,
    GatewaySettings,
    STREAM_MAX_REFERENCE_MS,
    TTFT_REFERENCE_MS,
    load_database_url,
    load_gateway_settings,
    load_settings,
)


def test_missing_ttft_fails_closed():
    with pytest.raises(ConfigError):
        load_gateway_settings({})


def test_missing_stream_max_fails_closed():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "15000"})


def test_ticket_documented_values_are_accepted():
    settings = load_gateway_settings(
        {"GW_TTFT_TIMEOUT_MS": str(TTFT_REFERENCE_MS), "GW_STREAM_MAX_MS": str(STREAM_MAX_REFERENCE_MS)}
    )
    assert settings.ttft_timeout_ms == 15000
    assert settings.stream_max_ms == 120000
    assert settings.ttft_timeout_seconds == pytest.approx(15.0)
    assert settings.stream_max_seconds == pytest.approx(120.0)


def test_out_of_range_ttft_rejected():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "0", "GW_STREAM_MAX_MS": "120000"})
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "120001", "GW_STREAM_MAX_MS": "120000"})


def test_non_integer_ttft_rejected():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "abc", "GW_STREAM_MAX_MS": "120000"})


def test_ttft_must_not_exceed_stream_max():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "20000", "GW_STREAM_MAX_MS": "10000"})


def test_missing_database_url_fails_closed():
    with pytest.raises(ConfigError):
        load_database_url({})
    assert load_database_url({"DATABASE_URL": "postgresql+psycopg://x"}) == "postgresql+psycopg://x"


def test_load_settings_requires_every_variable():
    with pytest.raises(ConfigError):
        load_settings({})
    with pytest.raises(ConfigError):
        load_settings({"DATABASE_URL": "postgresql+psycopg://x"})
    full = load_settings({
        "DATABASE_URL": "postgresql+psycopg://x",
        "GW_TTFT_TIMEOUT_MS": "15000",
        "GW_STREAM_MAX_MS": "120000",
    })
    assert full.database_url == "postgresql+psycopg://x"
    assert isinstance(full.gateway, GatewaySettings)

