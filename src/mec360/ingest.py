from collections.abc import Callable
from datetime import date
from time import monotonic_ns, sleep
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, StrictInt

from mec360.lineage import SourcePage, record_extraction
from mec360.models import Snapshot
from mec360.observability import Evidence

SOURCES = ("orders", "obligations", "invoices", "ledger")


class SourceError(RuntimeError):
    """Source failed a technical completeness check."""


class Page(BaseModel):
    model_config = ConfigDict(extra="forbid")
    snapshot_id: str
    total: StrictInt
    offset: StrictInt
    next_offset: StrictInt | None
    items: list[dict]


def get_json(
    client: httpx.Client,
    path: str,
    params: dict | None = None,
    *,
    evidence: Evidence | None = None,
    on_success: Callable[[str], None] | None = None,
) -> dict:
    for attempt in range(3):
        request_id = str(uuid4())
        headers = {"X-Request-ID": request_id}
        if evidence:
            headers["X-MEC360-Execution-ID"] = str(evidence.execution_id)
        started = monotonic_ns()
        request_details = {
            "endpoint": path,
            "request_id": request_id,
            "http_attempt": attempt + 1,
            "offset": params.get("offset") if params else None,
            "limit": params.get("limit") if params else None,
        }
        response = None
        try:
            response = client.get(path, params=params, headers=headers)
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPStatusError, httpx.TransportError, ValueError) as exc:
            status = response.status_code if response is not None else None
            retryable = isinstance(exc, httpx.TransportError) or status in (429, 500, 502, 503, 504)
            retry = retryable and attempt < 2
            if evidence:
                evidence.emit(
                    "ingestion",
                    "http_request",
                    "RETRYING" if retry else "FAILED",
                    details={
                        **request_details,
                        "http_status": status,
                    },
                    duration_ms=(monotonic_ns() - started) // 1_000_000,
                    error_type=type(exc).__name__,
                )
            if not retry:
                raise
            sleep(0.25 * 2**attempt)
        else:
            if evidence:
                evidence.emit(
                    "ingestion",
                    "http_request",
                    "SUCCESS",
                    details={
                        **request_details,
                        "http_status": response.status_code,
                    },
                    duration_ms=(monotonic_ns() - started) // 1_000_000,
                )
            if on_success:
                on_success(request_id)
            return payload
    raise AssertionError("unreachable")


def extract(
    client: httpx.Client,
    business_date: date,
    count: int,
    revision: int,
    *,
    evidence: Evidence | None = None,
) -> Snapshot:
    if evidence and (evidence.business_date != business_date or evidence.revision != revision):
        raise SourceError("evidence context does not match requested snapshot")
    if get_json(client, "/health", evidence=evidence).get("status") != "ok":
        raise SourceError("source health check failed")
    expected_id = f"v1:{business_date}:{count}:{revision}"
    result = {}
    pages: list[SourcePage] = []
    for source in SOURCES:
        rows: list[dict] = []
        total = None
        offset = 0
        while True:
            request_ids: list[str] = []
            page = Page.model_validate(
                get_json(
                    client,
                    f"/api/v1/{source}",
                    {
                        "business_date": str(business_date),
                        "count": count,
                        "revision": revision,
                        "offset": offset,
                        "limit": 200,
                    },
                    evidence=evidence,
                    on_success=request_ids.append,
                )
            )
            if total is None:
                total = page.total
            if (
                page.snapshot_id != expected_id
                or page.offset != offset
                or page.total != total
                or total < 0
                or total > 4 * count
                or len(page.items) > 200
            ):
                raise SourceError(f"inconsistent {source} page at offset {offset}")
            if evidence:
                pages.append(
                    SourcePage(
                        source,
                        offset,
                        len(page.items),
                        page.total,
                        f"{expected_id}:{source}",
                        request_ids[0],
                    )
                )
            rows.extend(page.items)
            if len(rows) > total:
                raise SourceError(f"{source}: too many records")
            if page.next_offset is None:
                if len(rows) != total:
                    raise SourceError(f"{source}: incomplete snapshot")
                break
            if not page.items or page.next_offset != len(rows) or len(rows) >= total:
                raise SourceError(f"{source}: invalid pagination cursor")
            offset = page.next_offset
        if evidence:
            evidence.emit(
                "ingestion",
                "source_complete",
                "SUCCESS",
                details={
                    "source": source,
                    "batch_id": f"{expected_id}:{source}",
                    "records_received": len(rows),
                    "expected_records": total,
                },
            )
        result[source] = rows
    if len(result["orders"]) != count:
        raise SourceError("order count does not match requested snapshot")
    snapshot = Snapshot.model_validate(result)
    if evidence:
        record_extraction(evidence, snapshot, pages)
    return snapshot
