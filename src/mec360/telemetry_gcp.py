"""Explicit opt-in GCP telemetry export; never enables APIs or billing."""

import re

from mec360.telemetry import ALERTS, METRICS


def payloads(project: str, instance: str, sample: dict, alerts: list[dict]) -> tuple[dict, dict]:
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
        raise ValueError("Invalid GCP project ID")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", instance):
        raise ValueError("Invalid telemetry instance label")
    resource = {"type": "global", "labels": {"project_id": project}}
    timestamp = sample["observed_at"]
    metrics = {key: value for key, value in sample["metrics"].items() if key in METRICS}
    series = [
        {
            "metric": {
                "type": f"custom.googleapis.com/mec360/{name}",
                "labels": {"instance": instance},
            },
            "resource": resource,
            "metricKind": "GAUGE",
            "valueType": "DOUBLE",
            "points": [
                {"interval": {"endTime": timestamp}, "value": {"doubleValue": float(value)}}
            ],
        }
        for name, value in metrics.items()
    ]
    entries = [
        {
            "insertId": sample["sample_id"],
            "timestamp": timestamp,
            "severity": "INFO",
            "jsonPayload": {
                "event": "telemetry_sample",
                "metrics": metrics,
                "business_date": sample["business_date"],
            },
        }
    ]
    for alert in alerts:
        if alert["code"] not in ALERTS:
            continue
        entries.append(
            {
                "insertId": alert["event_id"],
                "timestamp": timestamp,
                "severity": "ERROR"
                if alert["severity"] == "CRITICAL" and alert["state"] == "OPEN"
                else "INFO"
                if alert["state"] == "RESOLVED"
                else "WARNING",
                "jsonPayload": {
                    key: alert[key]
                    for key in ("code", "state", "metric", "value", "threshold", "business_date")
                },
            }
        )
    return {"timeSeries": series}, {
        "logName": f"projects/{project}/logs/mec360-telemetry",
        "resource": resource,
        "labels": {"instance": instance},
        "entries": entries,
    }


def export_sample(
    project: str, instance: str, sample: dict, alerts: list[dict], *, session=None
) -> dict:
    from google.auth import default
    from google.auth.exceptions import GoogleAuthError
    from google.auth.transport.requests import AuthorizedSession
    from requests import RequestException

    metrics, logs = payloads(project, instance, sample, alerts)
    owned = session is None
    try:
        if owned:
            credentials, _ = default(
                scopes=[
                    "https://www.googleapis.com/auth/monitoring.write",
                    "https://www.googleapis.com/auth/logging.write",
                ]
            )
            session = AuthorizedSession(credentials)
    except (GoogleAuthError, RequestException):
        return {"metrics": "AUTH_UNAVAILABLE", "logs": "AUTH_UNAVAILABLE"}
    results = {}
    try:
        for name, url, body in (
            (
                "metrics",
                f"https://monitoring.googleapis.com/v3/projects/{project}/timeSeries",
                metrics,
            ),
            ("logs", "https://logging.googleapis.com/v2/entries:write", logs),
        ):
            try:
                response = session.post(url, json=body, timeout=15)
                results[name] = "SUCCESS" if response.ok else f"HTTP_{response.status_code}"
            except (GoogleAuthError, RequestException) as exc:
                results[name] = type(exc).__name__
    finally:
        if owned:
            session.close()
    return results
