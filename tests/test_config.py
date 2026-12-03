"""Config contract: documented defaults, env precedence, fail-closed validation."""

from __future__ import annotations

import pytest

from app.config import (
    ConfigError,
    GatewaySettings,
    SOURCE_DEFAULT,
    SOURCE_ENV,
    STREAM_MAX_DOCUMENTED_DEFAULT_MS,
    STREAM_MAX_REFERENCE_MS,
    TTFT_DOCUMENTED_DEFAULT_MS,
    TTFT_REFERENCE_MS,
    load_database_url,
    load_gateway_settings,
    load_settings,
)


def test_absent_timeouts_fall_back_to_documented_defaults():
    settings = load_gateway_settings({})
    assert settings.ttft_timeout_ms == 15000
    assert settings.stream_max_ms == 120000
    assert settings.ttft_source == SOURCE_DEFAULT
    assert settings.stream_max_source == SOURCE_DEFAULT
    assert TTFT_DOCUMENTED_DEFAULT_MS == TTFT_REFERENCE_MS == 15000
    assert STREAM_MAX_DOCUMENTED_DEFAULT_MS == STREAM_MAX_REFERENCE_MS == 120000


def test_present_timeouts_win_over_defaults():
    settings = load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "2500", "GW_STREAM_MAX_MS": "9000"})
    assert (settings.ttft_timeout_ms, settings.stream_max_ms) == (2500, 9000)
    assert settings.ttft_source == SOURCE_ENV
    assert settings.stream_max_source == SOURCE_ENV


def test_empty_string_counts_as_absent():
    settings = load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "", "GW_STREAM_MAX_MS": "  "})
    assert settings.ttft_timeout_ms == 15000
    assert settings.stream_max_ms == 120000
    assert settings.ttft_source == SOURCE_DEFAULT


def test_sources_are_tracked_per_variable():
    settings = load_gateway_settings({"GW_STREAM_MAX_MS": "60000"})
    assert settings.ttft_source == SOURCE_DEFAULT
    assert settings.stream_max_source == SOURCE_ENV
    assert settings.describe()["stream_max_source"] == SOURCE_ENV
    assert settings.describe()["ttft_timeout_ms"] == 15000


def test_malformed_timeout_still_fails_closed():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "abc"})
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_STREAM_MAX_MS": "12s"})


def test_documented_values_accepted_explicitly():
    settings = load_gateway_settings({
        "GW_TTFT_TIMEOUT_MS": str(TTFT_REFERENCE_MS),
        "GW_STREAM_MAX_MS": str(STREAM_MAX_REFERENCE_MS),
    })
    assert settings.ttft_timeout_ms == 15000
    assert settings.stream_max_ms == 120000
    assert settings.ttft_timeout_seconds == pytest.approx(15.0)
    assert settings.stream_max_seconds == pytest.approx(120.0)
    assert settings.ttft_source == SOURCE_ENV


def test_out_of_range_ttft_rejected():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "0"})
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "120001"})


def test_out_of_range_stream_max_rejected():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_STREAM_MAX_MS": "0"})
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_STREAM_MAX_MS": "3600001"})


def test_ttft_must_not_exceed_stream_max():
    with pytest.raises(ConfigError):
        load_gateway_settings({"GW_TTFT_TIMEOUT_MS": "20000", "GW_STREAM_MAX_MS": "10000"})


def test_missing_database_url_fails_closed():
    with pytest.raises(ConfigError):
        load_database_url({})
    assert load_database_url({"DATABASE_URL": "postgresql+psycopg://x"}) == "postgresql+psycopg://x"


def test_load_settings_defaults_timeouts_when_only_database_url_given():
    with pytest.raises(ConfigError):
        load_settings({})
    full = load_settings({"DATABASE_URL": "postgresql+psycopg://x"})
    assert full.database_url == "postgresql+psycopg://x"
    assert isinstance(full.gateway, GatewaySettings)
    assert full.gateway.ttft_source == SOURCE_DEFAULT
    assert full.gateway.ttft_timeout_ms == 15000
