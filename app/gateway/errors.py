"""Error taxonomy shared by the streaming gateway and upstream adapters."""

from __future__ import annotations


class GatewayError(Exception):
    """Base class for all streaming gateway errors."""

    code = "GATEWAY_ERROR"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code:
            self.code = code


class UpstreamError(GatewayError):
    """Upstream vendor failure.

    ``before_first_token`` decides whether switching to a fallback vendor is
    still allowed. Once the gateway has emitted content to the client a failure
    must never trigger a fallback switch.
    """

    code = "UPSTREAM_ERROR"

    def __init__(self, message: str, *, code: str | None = None, before_first_token: bool = False) -> None:
        super().__init__(message, code=code)
        self.before_first_token = before_first_token


class TTFTTimeoutError(GatewayError):
    code = "TTFT_TIMEOUT"


class StreamMaxExceededError(GatewayError):
    code = "STREAM_MAX_EXCEEDED"


class ClientDisconnected(GatewayError):
    code = "CLIENT_DISCONNECTED"

