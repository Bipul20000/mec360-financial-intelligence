"""Stage-addressable pipeline for local execution and Airflow orchestration."""

import argparse
import logging
from dataclasses import replace
from datetime import date
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from fastapi.testclient import TestClient

from mec360.api import app
from mec360.cloud import publish_bigquery
from mec360.ingest import extract
from mec360.lake import bronze, gold
from mec360.lineage import file_digest, record_stage
from mec360.models import Snapshot
from mec360.observability import Evidence
from mec360.quality import validate
from mec360.reconcile import RULE_VERSION, QualityError
from mec360.silver import read_silver, transform_silver


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("extract", "silver", "gold", "publish", "all", "local"))
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--revision", type=int, choices=(1, 2), default=1)
    parser.add_argument("--orders", type=int, default=1000)
    parser.add_argument("--root", type=Path, default=Path("data/lake"))
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--embedded", action="store_true", help="Use the in-process synthetic API")
    parser.add_argument("--execution-id", type=UUID, default=None)
    parser.add_argument("--attempt", type=int, default=1)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    args = parser.parse_args()
    if args.attempt < 1:
        parser.error("--attempt must be positive")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    evidence = Evidence(
        args.evidence_db,
        args.execution_id or uuid4(),
        args.date,
        args.revision,
        args.stage,
        args.attempt,
    )
    print(f"Execution: {evidence.execution_id}")
    raw = args.root / "bronze" / str(args.date) / f"revision-{args.revision}.json"
    silver = args.root / "silver" / str(args.date) / f"revision-{args.revision}"
    output = (
        args.root / "gold" / str(args.date) / f"revision-{args.revision}-{RULE_VERSION}.parquet"
    )

    if args.stage in ("extract", "all", "local"):
        task = replace(evidence, task="extract")
        with task.stage("ingestion", "extract_snapshot") as metrics:
            client = (
                TestClient(app) if args.embedded else httpx.Client(base_url=args.api, timeout=10)
            )
            with client:
                snapshot = extract(client, args.date, args.orders, args.revision, evidence=task)
            for source in ("orders", "obligations", "invoices", "ledger"):
                metrics[f"{source}_count"] = len(getattr(snapshot, source))
        with task.stage("bronze", "write_snapshot") as metrics:
            for prior in raw.parent.glob("revision-*.json"):
                other = Snapshot.model_validate_json(prior.read_bytes())
                if {o.order_id for o in other.orders} != {o.order_id for o in snapshot.orders}:
                    raise QualityError("snapshot revisions must retain the same order population")
            path = bronze(args.root, args.date, args.revision, snapshot)
            record_stage(
                task, "bronze", snapshot, artifact=str(path), artifact_digest=file_digest(path)
            )
            metrics.update(file_bytes=path.stat().st_size, artifact=path.name)
            print(f"Bronze: {path}")
    if args.stage in ("silver", "all", "local"):
        task = replace(evidence, task="silver")
        with task.stage("silver", "transform_snapshot") as metrics:
            snapshot = transform_silver(raw, silver, evidence=task)
            for source in ("orders", "obligations", "invoices", "ledger"):
                metrics[f"{source}_count"] = len(getattr(snapshot, source))
            record_stage(task, "silver", snapshot, artifact=str(silver))
            print(f"Silver: {silver}")
    if args.stage in ("gold", "all", "local"):
        task = replace(evidence, task="gold")
        with task.stage("quality", "reconcile_and_validate") as metrics:
            snapshot = read_silver(silver)
            findings = validate(snapshot, task)
            record_stage(task, "quality", snapshot, findings=findings)
            metrics.update(
                obligation_count=len(findings),
                exception_count=sum(bool(f.codes) for f in findings),
            )
        with task.stage("gold", "write_findings") as metrics:
            output = gold(args.root, args.date, args.revision, snapshot, findings)
            record_stage(
                task,
                "gold",
                snapshot,
                artifact=str(output),
                artifact_digest=file_digest(output),
                findings=findings,
            )
            metrics.update(file_bytes=output.stat().st_size, artifact=output.name)
            print(
                f"Gold: {output}; {len(findings)} obligations, "
                f"{sum(bool(f.codes) for f in findings)} exceptions"
            )
    if args.stage in ("publish", "all"):
        task = replace(evidence, task="publish")
        with task.stage("bigquery", "publish_snapshot") as metrics:
            # Verify the existing Gold artifact against its actual Silver input before publishing.
            snapshot = read_silver(silver)
            findings = validate(snapshot, task)
            if not output.is_file():
                raise QualityError("Gold artifact missing; run gold stage first")
            gold(args.root, args.date, args.revision, snapshot, findings)
            fingerprint = file_digest(output)
            record_stage(
                task,
                "publish_input",
                snapshot,
                artifact=str(output),
                artifact_digest=fingerprint,
                findings=findings,
            )
            table = publish_bigquery(output, args.date, args.revision, evidence=task)
            record_stage(
                task,
                "bigquery",
                snapshot,
                artifact=table,
                findings=findings,
            )
            metrics["table_id"] = table
            print(f"BigQuery: {table}")


if __name__ == "__main__":
    main()
