"""Immutable local bronze and gold artifacts for repeatable batch processing."""

import hashlib
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq

from mec360.models import Finding, Snapshot
from mec360.reconcile import RULE_VERSION, QualityError

GOLD_SCHEMA = pa.schema(
    [
        ("business_date", pa.date32()),
        ("revision", pa.int64()),
        ("input_digest", pa.string()),
        ("rule_version", pa.string()),
        ("order_id", pa.string()),
        ("order_status", pa.string()),
        ("obligation_id", pa.string()),
        ("expected_paise", pa.int64()),
        ("invoiced_paise", pa.int64()),
        ("posted_paise", pa.int64()),
        ("exception_codes", pa.list_(pa.string())),
        ("priority", pa.string()),
    ]
)


def digest_snapshot(snapshot: Snapshot) -> str:
    return hashlib.sha256(snapshot.model_dump_json().encode()).hexdigest()


def atomic_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(payload)
        temp_path = Path(temp.name)
    try:
        try:
            path.hardlink_to(temp_path)  # Publish a new name atomically without overwriting.
        except FileExistsError:
            if path.read_bytes() != payload:
                raise QualityError(f"immutable artifact changed: {path.name}") from None
    finally:
        temp_path.unlink(missing_ok=True)


def bronze(root: Path, day: date, revision: int, snapshot: Snapshot) -> Path:
    path = root / "bronze" / str(day) / f"revision-{revision}.json"
    atomic_bytes(path, snapshot.model_dump_json().encode())
    return path


def gold(root: Path, day: date, revision: int, snapshot: Snapshot, findings: list[Finding]) -> Path:
    digest = digest_snapshot(snapshot)
    order_by_id = {o.order_id: o for o in snapshot.orders}
    represented = {f.order_id for f in findings}
    common = {
        "business_date": day,
        "revision": revision,
        "input_digest": digest,
        "rule_version": RULE_VERSION,
    }
    rows = [
        {
            **common,
            "order_id": f.order_id,
            "order_status": order_by_id[f.order_id].status if f.order_id in order_by_id else None,
            "obligation_id": f.obligation_id,
            "expected_paise": f.expected_paise,
            "invoiced_paise": f.invoiced_paise,
            "posted_paise": f.posted_paise,
            "exception_codes": list(f.codes),
            "priority": f.priority,
        }
        for f in findings
    ]
    rows.extend(
        {
            **common,
            "order_id": o.order_id,
            "order_status": o.status,
            "obligation_id": None,
            "expected_paise": 0,
            "invoiced_paise": 0,
            "posted_paise": 0,
            "exception_codes": [],
            "priority": "NONE",
        }
        for o in snapshot.orders
        if o.order_id not in represented
    )
    table = pa.Table.from_pylist(rows, schema=GOLD_SCHEMA)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="snappy")
    path = root / "gold" / str(day) / f"revision-{revision}-{RULE_VERSION}.parquet"
    atomic_bytes(path, sink.getvalue().to_pybytes())
    return path
