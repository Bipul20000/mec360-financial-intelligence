import argparse
import json
import logging
from collections import Counter
from datetime import date
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from fastapi.testclient import TestClient

from mec360.api import app
from mec360.ingest import extract
from mec360.lineage import record_stage
from mec360.observability import Evidence
from mec360.quality import validate
from mec360.warehouse import publish


def main() -> None:
    parser = argparse.ArgumentParser(description="Run MEC360 reconciliation for a logical date")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument(
        "--orders", default=1000, type=int, choices=range(1, 100001), metavar="1..100000"
    )
    parser.add_argument("--revision", default=1, type=int, choices=(1, 2))
    parser.add_argument("--database", type=Path, default=Path("data/mec.db"))
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument(
        "--embedded",
        action="store_true",
        help="Use the synthetic API in-process without a listening port",
    )
    parser.add_argument("--execution-id", type=UUID)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    args = parser.parse_args()
    evidence = Evidence(
        args.evidence_db, args.execution_id or uuid4(), args.date, args.revision, "local"
    )
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    with evidence.stage("ingestion", "extract_snapshot") as metrics:
        client = TestClient(app) if args.embedded else httpx.Client(base_url=args.api, timeout=10)
        with client:
            snapshot = extract(client, args.date, args.orders, args.revision, evidence=evidence)
        metrics["orders_count"] = len(snapshot.orders)
    with evidence.stage("quality", "reconcile_and_validate") as metrics:
        findings = validate(snapshot, evidence)
        record_stage(evidence, "quality", snapshot, findings=findings)
        metrics.update(
            obligation_count=len(findings), exception_count=sum(bool(f.codes) for f in findings)
        )
    with evidence.stage("sqlite", "publish_snapshot") as metrics:
        run_id = publish(args.database, args.date, args.revision, snapshot, findings)
        record_stage(evidence, "sqlite", snapshot, artifact=run_id, findings=findings)
        metrics["financial_run_id"] = run_id
    codes = Counter(code for f in findings for code in f.codes)
    print(
        json.dumps(
            {
                "run_id": run_id,
                "execution_id": str(evidence.execution_id),
                "business_date": str(args.date),
                "revision": args.revision,
                "orders": len(snapshot.orders),
                "obligations": len(snapshot.obligations),
                "matched_obligations": sum(not f.codes for f in findings),
                "exception_obligations": sum(bool(f.codes) for f in findings),
                "exception_codes": dict(codes),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
