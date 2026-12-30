"""Conservative opt-in routing: standard first-line triage, never incident resolution."""

POLICY_VERSION = "1.0.0"
# Generic wrappers and multi-symptom incidents still need additional investigation.
ROUTINE_TECHNICAL_CODES = frozenset(
    {
        "FileNotFoundError",
        "ModuleNotFoundError",
        "PermissionError",
        "DefaultCredentialsError",
        "ConnectionRefusedError",
        "MemoryError",
        "OutOfMemoryError",
    }
)
ROUTINE_FINANCIAL_CODES = frozenset({"MISSING_INVOICE", "MISSING_POSTING", "MISSING_IRN"})


def defer_model(evidence: list[dict], incident: dict, diagnostic: dict) -> bool:
    """True only for a fully evidenced *routine symptom*, not a proven cause."""
    if diagnostic["status"] != "MATCHED" or len(diagnostic["findings"]) != 1:
        return False
    finding = diagnostic["findings"][0]
    if incident["kind"] == "FINANCIAL_EXCEPTION":
        # Candidate selection has already restricted this to verified publication data.
        records = [item for item in evidence if item.get("type") == "finding"]
        return (
            len(records) == 1
            and records[0]["data"].get("obligation_id") == incident.get("obligation_id")
            and records[0]["data"].get("codes") == [finding["code"]]
            and finding["code"] in ROUTINE_FINANCIAL_CODES
            and records[0]["evidence_id"] == finding["evidence_id"]
        )
    if incident["kind"] != "TECHNICAL_FAILURE" or finding["code"] not in ROUTINE_TECHNICAL_CODES:
        return False
    observations = [item["data"] for item in evidence if item.get("type") == "watchdog"]
    if len(observations) != 1:
        return False
    runs = observations[0].get("runs", [])
    if len(runs) != 1 or runs[0].get("task_lookup") != "COMPLETE":
        return False
    run = runs[0]
    if run.get("execution_id") != incident.get("execution_id") or run.get("state") != "FAILED":
        return False
    failed = [task for task in run.get("tasks", []) if str(task.get("state")).lower() == "failed"]
    if len(failed) != 1:
        return False
    task = failed[0]
    logs = [
        item["data"]
        for item in evidence
        if item.get("type") == "airflow_task_diagnostic"
        and item["data"].get("execution_id") == run["execution_id"]
        and item["data"].get("task_id") == task["task_id"]
        and item["data"].get("map_index", -1) == task.get("map_index", -1)
        and item["data"].get("attempt") == task.get("try_number")
    ]
    return (
        len(logs) == 1
        and logs[0].get("log_status") == "COMPLETE"
        and logs[0].get("error_types") == [finding["code"]]
    )
