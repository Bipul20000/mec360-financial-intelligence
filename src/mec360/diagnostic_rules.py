"""Read-only, versioned triage rules. Findings describe evidence, not proven root causes."""

from dataclasses import asdict, dataclass
from typing import Literal

RULE_VERSION = "1.0.0"
Owner = Literal["SOURCE_SYSTEM", "DATA_ENGINEERING", "PLATFORM", "FINANCE", "UNKNOWN"]


@dataclass(frozen=True, slots=True)
class Runbook:
    owner: Owner
    action: str
    validation: str


@dataclass(frozen=True, slots=True)
class Diagnostic:
    code: str
    observation: str
    evidence_id: str
    target: str
    runbook: Runbook


FINANCIAL_RULES = {
    "MISSING_INVOICE": Runbook(
        "FINANCE",
        "Check invoice creation and source delivery for the obligation.",
        "Confirm the expected invoice is present in a verified revision.",
    ),
    "DUPLICATE_INVOICE": Runbook(
        "FINANCE",
        "Compare invoice identities and authorized documents; do not delete records.",
        "Confirm only authorized documents remain in scope after source correction.",
    ),
    "MISSING_IRN": Runbook(
        "FINANCE",
        "Check the synthetic IRN requirement and source invoice metadata.",
        "Verify the configured document requirement passes in a new revision.",
    ),
    "INVOICE_AMOUNT_MISMATCH": Runbook(
        "FINANCE",
        "Compare expected and invoice amounts at obligation grain.",
        "Verify the authorized invoice total equals the expected amount in paise.",
    ),
    "MISSING_POSTING": Runbook(
        "FINANCE",
        "Trace the invoice to its accounting posting.",
        "Confirm the authorized posting appears in a verified revision.",
    ),
    "POSTING_AMOUNT_MISMATCH": Runbook(
        "FINANCE",
        "Compare signed posting and expected amounts for the obligation.",
        "Verify signed posting total equals expected paise.",
    ),
    "ORPHAN_OBLIGATION": Runbook(
        "SOURCE_SYSTEM",
        "Trace the document or posting to the authoritative obligation snapshot.",
        "Confirm the obligation reference is valid in the corrected snapshot.",
    ),
    "INVALID_POSTING_REFERENCE": Runbook(
        "FINANCE",
        "Validate the posting invoice reference and obligation identity.",
        "Verify every posting refers to the correct authorized document.",
    ),
    "INVOICE_LEDGER_MISMATCH": Runbook(
        "FINANCE",
        "Compare aggregate invoice and ledger totals for the obligation.",
        "Verify invoice and posting totals agree in paise.",
    ),
    "INVOICE_POSTING_MISMATCH": Runbook(
        "FINANCE",
        "Compare posting totals separately for each invoice.",
        "Verify each invoice agrees with its own postings.",
    ),
}

TECHNICAL_RULES = {
    "AirflowFailException": Runbook(
        "DATA_ENGINEERING",
        "Inspect the explicit failure condition in the DAG and its cited project frames.",
        "Confirm the failure condition is understood before any controlled replay.",
    ),
    "CalledProcessError": Runbook(
        "DATA_ENGINEERING",
        "Inspect the failed child process and its sanitized task diagnostics.",
        "Verify the same intended child operation exits successfully.",
    ),
    "HTTPStatusError": Runbook(
        "DATA_ENGINEERING",
        "Inspect the upstream response category and retry eligibility without exposing secrets.",
        "Verify the intended request succeeds with a complete response.",
    ),
    "BadRequest": Runbook(
        "DATA_ENGINEERING",
        "Compare the rejected operation with the remote schema and request contract.",
        "Verify the corrected request passes remote validation without weakening controls.",
    ),
    "FileNotFoundError": Runbook(
        "DATA_ENGINEERING",
        "Verify the required artifact exists and belongs to the intended date and revision.",
        "Confirm the artifact and digest match the expected input before a controlled retry.",
    ),
    "ModuleNotFoundError": Runbook(
        "PLATFORM",
        "Check the task interpreter and pinned dependency installation.",
        "Confirm the dependency imports in the same task environment.",
    ),
    "PermissionError": Runbook(
        "PLATFORM",
        "Inspect the task identity and required resource permissions.",
        "Confirm minimum required access without broadening unrelated permissions.",
    ),
    "DefaultCredentialsError": Runbook(
        "PLATFORM",
        "Check the configured cloud identity without printing credentials.",
        "Confirm authentication succeeds using the intended identity.",
    ),
    "QualityError": Runbook(
        "DATA_ENGINEERING",
        "Inspect the named quality check and its corresponding input evidence.",
        "Re-run the check without weakening the publication gate.",
    ),
    "ValidationError": Runbook(
        "DATA_ENGINEERING",
        "Compare the invalid input with its declared source contract.",
        "Verify the corrected source passes contract validation.",
    ),
    "MemoryError": Runbook(
        "PLATFORM",
        "Inspect memory usage and task concurrency before retrying.",
        "Measure peak memory during a controlled successful run.",
    ),
    "OutOfMemoryError": Runbook(
        "PLATFORM",
        "Inspect JVM memory limits and Spark workload size.",
        "Verify the workload succeeds within measured resource limits.",
    ),
    "ReadTimeout": Runbook(
        "DATA_ENGINEERING",
        "Check upstream availability and configured request timeout.",
        "Verify a bounded request succeeds and extraction remains complete.",
    ),
    "ConnectionRefusedError": Runbook(
        "PLATFORM",
        "Verify the intended endpoint and service health.",
        "Confirm the expected endpoint accepts a health request.",
    ),
    "TimeoutError": Runbook(
        "DATA_ENGINEERING",
        "Inspect task duration and the operation that timed out.",
        "Confirm a controlled retry completes within its timeout.",
    ),
}

SCHEDULE_RULES = {
    "MISSED": Runbook(
        "DATA_ENGINEERING",
        "Inspect DAG pause state, schedule and scheduler history.",
        "Confirm the intended business-date execution is present.",
    ),
    "AIRFLOW_UNAVAILABLE": Runbook(
        "PLATFORM",
        "Inspect Airflow API, scheduler and metadata database health.",
        "Confirm authenticated health and run lookups succeed.",
    ),
    "AUTH_REQUIRED": Runbook(
        "PLATFORM",
        "Check Airflow authentication without exposing credentials.",
        "Confirm an authorized run lookup completes.",
    ),
    "PUBLICATION_NOT_CURRENT": Runbook(
        "DATA_ENGINEERING",
        "Inspect publication task and verified commit markers.",
        "Confirm the expected date has a verified publication marker.",
    ),
}


def _financial(item: dict) -> list[Diagnostic]:
    data = item["data"]
    return [
        Diagnostic(
            code,
            f"Verified financial finding contains {code}.",
            item["evidence_id"],
            data["obligation_id"],
            FINANCIAL_RULES[code],
        )
        for code in sorted(set(data.get("codes", [])))
        if code in FINANCIAL_RULES
    ]


def _technical(item: dict, latest_attempts: dict[tuple[str, str, int], int]) -> list[Diagnostic]:
    data = item["data"]
    key = (data.get("execution_id"), data.get("task_id"), data.get("map_index", -1))
    if (
        str(data.get("task_state")).lower() != "failed"
        or key not in latest_attempts
        or data.get("attempt") != latest_attempts[key]
        or data.get("log_status") not in ("COMPLETE", "PARTIAL")
    ):
        return []
    return [
        Diagnostic(
            code,
            f"Native log for the failed attempt contains {code}; causal attribution is unverified.",
            item["evidence_id"],
            data["task_id"],
            TECHNICAL_RULES[code],
        )
        for code in sorted(set(data.get("error_types", [])))
        if code in TECHNICAL_RULES
    ]


def _schedule(item: dict) -> list[Diagnostic]:
    data = item["data"]
    codes = []
    if data.get("airflow_auth_required") is True:
        codes.append("AUTH_REQUIRED")
    if data.get("pipeline_status") == "MISSED" and data.get("run_lookup_complete") is True:
        codes.append("MISSED")
    if data.get("pipeline_status") == "AIRFLOW_UNAVAILABLE":
        codes.append("AIRFLOW_UNAVAILABLE")
    if (
        data.get("publication_observed") is True
        and data.get("overdue") is True
        and data.get("freshness") in ("STALE", "UNAVAILABLE")
    ):
        codes.append("PUBLICATION_NOT_CURRENT")
    return [
        Diagnostic(
            code,
            f"Watchdog observed {code}.",
            item["evidence_id"],
            "pipeline",
            SCHEDULE_RULES[code],
        )
        for code in codes
    ]


def triage(evidence: list[dict], kind: str) -> dict:
    """Pure, network-free rules; no diagnosis can authorize a repair or financial change."""
    findings = []
    latest_attempts = {}
    for item in evidence:
        if item.get("type") == "watchdog":
            for run in item["data"].get("runs", []):
                for task in run.get("tasks", []):
                    if (
                        str(task.get("state")).lower() == "failed"
                        and type(task.get("try_number")) is int
                    ):
                        latest_attempts[
                            (run["execution_id"], task["task_id"], task.get("map_index", -1))
                        ] = task["try_number"]
    for item in evidence:
        if kind == "FINANCIAL_EXCEPTION" and item.get("type") == "finding":
            findings.extend(_financial(item))
        elif kind == "TECHNICAL_FAILURE" and item.get("type") == "airflow_task_diagnostic":
            findings.extend(_technical(item, latest_attempts))
        elif kind == "SCHEDULE_OR_PUBLICATION_INCIDENT" and item.get("type") == "watchdog":
            findings.extend(_schedule(item))
    return {
        "rule_version": RULE_VERSION,
        "status": "MATCHED" if findings else "NO_KNOWN_RULE",
        "cause_status": "UNKNOWN",
        "human_review_required": True,
        "findings": [asdict(finding) for finding in findings],
        "note": (
            "Observed symptoms and suggested checks only; no automatic changes or root-cause claim."
        ),
    }
