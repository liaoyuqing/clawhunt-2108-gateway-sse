"""HTTP surface: a single stream=true chat-completions endpoint plus a probe."""

from __future__ import annotations

import uuid

from typing import Callable

from fastapi import APIRouter, FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from .config import GatewaySettings, load_gateway_settings
from .gateway.sse import CallLogSink, SSEGateway
from .gateway.upstream import UpstreamClient

router = APIRouter()


class ChatMessage(BaseModel):
    role: str = "user"
    content: str = ""


class ChatRequest(BaseModel):
    model: str = "mock-chat"
    stream: bool = True
    messages: list[ChatMessage] = []


def _require_uuid(value: str | None, header: str) -> uuid.UUID:
    if not value:
        raise HTTPException(status_code=422, detail=f"missing required header: {header}")
    try:
        return uuid.UUID(value)
    except (ValueError, AttributeError) as exc:
        raise HTTPException(status_code=422, detail=f"invalid UUID in header: {header}") from exc


SinkFactory = Callable[[uuid.UUID, uuid.UUID], CallLogSink]


def build_app(
    *,
    primary: UpstreamClient,
    fallbacks: list[UpstreamClient] | None = None,
    sink: CallLogSink,
    settings: GatewaySettings | None = None,
    on_chunk=None,
    sink_factory: "SinkFactory | None" = None,
) -> FastAPI:
    app = FastAPI(title="streaming-gateway-2108")
    effective = settings or load_gateway_settings()

    @app.get("/healthz")
    async def healthz():
        # Echo where each timeout came from: "env" or "default".
        return {"status": "ok", **effective.describe()}

    @app.post("/v1/chat/completions")
    async def chat_completions(
        body: ChatRequest,
        request: Request,
        x_org_id: str | None = Header(default=None),
        x_site_id: str | None = Header(default=None),
    ):
        org_id = _require_uuid(x_org_id, "X-Org-Id")
        site_id = _require_uuid(x_site_id, "X-Site-Id")
        if not body.stream:
            raise HTTPException(status_code=400, detail="only stream=true is supported by this gateway")
        # A per-request sink can be derived from the tenant headers; otherwise the
        # shared sink is used. Both paths record the same CallLogRecord shape.
        request_sink = sink_factory(org_id, site_id) if sink_factory else sink
        gateway = SSEGateway(
            primary=primary,
            fallbacks=fallbacks or [],
            ttft_timeout_seconds=effective.ttft_timeout_seconds,
            stream_max_seconds=effective.stream_max_seconds,
            sink=request_sink,
            on_chunk=on_chunk,
        )
        prompt = "\n".join(m.content for m in body.messages)
        headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
        return StreamingResponse(
            gateway.relay(prompt, request),
            media_type="text/event-stream",
            headers=headers,
        )

    app.include_router(router)
    return app

