"""Compare Gold and BigQuery; optionally repair an explicitly uncommitted LIST snapshot."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import httpx
import pyarrow.parquet as pq

from mec360 import cloud
from mec360.config import Settings
from mec360.reconcile import RULE_VERSION
from mec360.watchdog import DAG_ID, authenticate_airflow


def compare(expected: list[dict], remote: list[dict], *, sample_limit: int = 5) -> dict:
    """Compare exact row multisets; pair residual rows only at unique obligation grain."""
    left, right = cloud.canonical_rows(expected), cloud.canonical_rows(remote)
    missing, unexpected = left - right, right - left

    def group(rows: Counter) -> dict:
        groups = defaultdict(list)
        for raw, count in rows.items():
            row = json.loads(raw)
            groups[(row.get("order_id"), row.get("obligation_id"))].extend([row] * count)
        return groups

    left_groups, right_groups = group(missing), group(unexpected)
    differences = Counter()
    samples = []
    for key in sorted(left_groups.keys() & right_groups.keys(), key=str):
        local, cloud_rows = left_groups[key], right_groups[key]
        if len(local) != 1 or len(cloud_rows) != 1:
            differences["ambiguous_key"] += 1
            continue
        a, b = local[0], cloud_rows[0]
        fields = {
            field: {"gold": a.get(field), "bigquery": b.get(field)}
            for field in sorted(a.keys() | b.keys())
            if field not in a
            or field not in b
            or json.dumps(a[field], sort_keys=True) != json.dumps(b[field], sort_keys=True)
        }
        differences.update(fields.keys())
        if len(samples) < sample_limit:
            samples.append({"order_id": key[0], "obligation_id": key[1], "differences": fields})
    return {
        "gold_count": len(expected),
        "bigquery_count": len(remote),
        "exact_match": left == right,
        "unmatched_gold_rows": sum(missing.values()),
        "unmatched_bigquery_rows": sum(unexpected.values()),
        "differing_fields": dict(differences),
        "gold_only_keys": len(left_groups.keys() - right_groups.keys()),
        "bigquery_only_keys": len(right_groups.keys() - left_groups.keys()),
        "sample_differences": samples,
    }


def require_paused_idle_dag() -> None:
    """Do not repair in parallel with Airflow publication or scheduled runs."""
    settings = Settings.load()
    headers = (
        {"Authorization": f"Bearer {settings.airflow_token}"} if settings.airflow_token else {}
    )
    with httpx.Client(base_url="http://127.0.0.1:8088", headers=headers, timeout=15) as client:
        if settings.airflow_password and not authenticate_airflow(
            client, settings.airflow_username, settings.airflow_password
        ):
            raise RuntimeError("Airflow authentication failed")
        response = client.get(f"/api/v2/dags/{DAG_ID}")
        response.raise_for_status()
        if not response.json()["is_paused"]:
            raise RuntimeError("Pause the MEC360 DAG before repairing the uncommitted snapshot")
        response = client.get(f"/api/v2/dags/{DAG_ID}/dagRuns", params={"limit": 100})
        response.raise_for_status()
        body = response.json()
        if len(body["dag_runs"]) != body["total_entries"] or any(
            r["state"] in ("queued", "running") for r in body["dag_runs"]
        ):
            raise RuntimeError("DAG run inventory incomplete or a run is still active")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--revision", type=int, choices=(1, 2), default=1)
    parser.add_argument(
        "--repair-uncommitted",
        action="store_true",
        help="Explicitly replace only a matching, uncommitted malformed LIST snapshot",
    )
    args = parser.parse_args()
    day, revision = args.date, args.revision
    path = Path("data/lake/gold") / str(day) / f"revision-{revision}-{RULE_VERSION}.parquet"
    expected = pq.read_table(path).to_pylist()
    client = cloud.connect()
    suffix = f"{day:%Y%m%d}_r{revision}"
    if args.repair_uncommitted:
        require_paused_idle_dag()
        cloud.repair_uncommitted_snapshot(client, path, day, revision)
        print("Repaired and exactly verified staging snapshot; no commit marker created.")
    table = client.get_table(f"{cloud.PREFIX}.snapshot_{suffix}")
    remote = [dict(row) for row in client.list_rows(table)]
    result = compare(expected, remote)
    result["snapshot"] = table.table_id
    result["commit_marker_present"] = any(
        t.table_id == f"publication_commit_{suffix}" for t in client.list_tables(cloud.PREFIX)
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
