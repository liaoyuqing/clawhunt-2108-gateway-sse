"""Call-log sinks. One is DB-backed (production), one is in-memory (tests)."""

from __future__ import annotations

import uuid
from typing import Awaitable, Callable

from sqlalchemy.orm import Session, sessionmaker

from .gateway.sse import CallLogRecord, CallLogSink
from .models import CallLog


class InMemorySink(CallLogSink):
    """Collects call-log records for assertions; the simplest possible sink."""

    def __init__(self) -> None:
        self.records: list[CallLogRecord] = []

    async def record(self, entry: CallLogRecord) -> None:
        self.records.append(entry)

    def last(self) -> CallLogRecord:
        return self.records[-1]


class DatabaseSink(CallLogSink):
    """Persists one gw_call_log row per streamed request."""

    def __init__(self, session_factory: sessionmaker[Session], *, org_id: uuid.UUID, site_id: uuid.UUID) -> None:
        self.session_factory = session_factory
        self.org_id = org_id
        self.site_id = site_id

    async def record(self, entry: CallLogRecord) -> None:
        session = self.session_factory()
        try:
            row = CallLog(
                org_id=self.org_id,
                site_id=self.site_id,
                request_id=entry.request_id,
                vendor=entry.vendor,
                status=entry.status,
                first_token_ms=entry.first_token_ms,
                total_ms=entry.total_ms,
                chunks=entry.chunks,
                fallback_attempts=entry.fallback_attempts,
                usage=entry.usage,
                error_code=entry.error_code,
            )
            session.add(row)
            session.commit()
        finally:
            session.close()


RecordHook = Callable[[CallLogRecord], Awaitable[None]]

