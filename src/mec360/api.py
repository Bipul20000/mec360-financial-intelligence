import json
import logging
from datetime import date
from time import monotonic_ns
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, Query, Request
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from mec360.synthetic import generate

app = FastAPI(title="MEC360 Synthetic Source Systems", version="1.0.0")


def _valid_uuid(value: str | None) -> str | None:
    try:
        return str(UUID(value)) if value else None
    except ValueError:
        return None


@app.middleware("http")
async def request_evidence(request: Request, call_next: RequestResponseEndpoint) -> Response:
    request_id = _valid_uuid(request.headers.get("X-Request-ID")) or str(uuid4())
    execution_id = _valid_uuid(request.headers.get("X-MEC360-Execution-ID"))
    started = monotonic_ns()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        # Route templates are safe to record; never log arbitrary URLs, headers or bodies.
        route = request.scope.get("route")
        logging.getLogger("uvicorn.error").info(
            "%s",
            json.dumps(
                {
                    "event": "source_http_request",
                    "request_id": request_id,
                    "execution_id": execution_id,
                    "endpoint": getattr(route, "path", "unmatched"),
                    "http_status": status,
                    "duration_ms": (monotonic_ns() - started) // 1_000_000,
                }
            ),
        )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/{source}")
def records(
    source: Literal["orders", "obligations", "invoices", "ledger"],
    business_date: date,
    count: Annotated[int, Query(ge=1, le=100_000)] = 1000,
    revision: Annotated[int, Query(ge=1, le=2)] = 1,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
) -> dict:
    items = getattr(generate(business_date, count, revision), source)
    end = min(offset + limit, len(items))
    return {
        "snapshot_id": f"v1:{business_date}:{count}:{revision}",
        "total": len(items),
        "offset": offset,
        "next_offset": end if end < len(items) else None,
        "items": items[offset:end],
    }
