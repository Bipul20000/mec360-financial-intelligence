"""Bounded Airflow task metadata and secret-safe native log diagnostics."""

import json
import re
from urllib.parse import quote

import httpx

MAX_LOG_BYTES = 128_000
MAX_LOG_PAGES = 2
MAX_LOG_REQUESTS = 6
MAX_TASKS = 30
MAX_RUNS_WITH_TASKS = 10

# Native logs may contain credentials or arbitrary record bodies. Persist only
# allowlisted diagnostic categories, known exception types, and project frames.
ERRORS = {
    "ModuleNotFoundError": "Python dependency unavailable",
    "ImportError": "Python import failed",
    "FileNotFoundError": "Required file unavailable",
    "PermissionError": "Permission denied",
    "TimeoutExpired": "Subprocess timed out",
    "TimeoutError": "Operation timed out",
    "AirflowTaskTimeout": "Airflow task timed out",
    "AirflowFailException": "Airflow task explicitly failed without retry",
    "ConnectError": "Connection failed",
    "ConnectionRefusedError": "Connection refused",
    "ReadTimeout": "Read timed out",
    "HTTPStatusError": "HTTP request failed",
    "CalledProcessError": "Child process returned a nonzero exit status",
    "QualityError": "MEC360 data quality or publication validation failed",
    "ValidationError": "Input validation failed",
    "BadRequest": "Remote request rejected",
    "Forbidden": "Remote access denied",
    "DefaultCredentialsError": "Cloud credentials unavailable",
    "MemoryError": "Memory allocation failed",
    "OutOfMemoryError": "JVM memory exhausted",
    "Py4JJavaError": "Spark JVM operation failed",
    "RuntimeError": "Runtime operation failed",
    "OSError": "Operating system operation failed",
    "ValueError": "Invalid value",
}
ERROR_PATTERN = re.compile(r"\b(" + "|".join(map(re.escape, ERRORS)) + r")\b")
FRAME_PATTERN = re.compile(
    r"(?:src/mec360/([a-z_]+\.py)|dags/(mec360_daily\.py))[\"']?[, :]\s*"
    r"(?:line\s+)?(\d{1,6})\b"
)
PROJECT_MODULES = {
    "batch.py",
    "api.py",
    "ingest.py",
    "silver.py",
    "lake.py",
    "quality.py",
    "reconcile.py",
    "cloud.py",
    "lineage.py",
    "observability.py",
    "synthetic.py",
}
SIGNALS = {
    "REGRESSION_FAULT_SILVER": ("mec360_regression_fault_silver",),
    "BILLING_GUARD": ("billing is enabled or cannot be verified",),
    "CONNECTION_REFUSED": ("connection refused",),
    "MISSING_MODULE": ("no module named",),
    "TIMEOUT": ("timed out", "timeout expired"),
    "PERMISSION_DENIED": ("permission denied",),
    "OUT_OF_MEMORY": ("out of memory", "java heap space"),
}


def safe_diagnostics(content: list) -> dict:
    """Do not persist arbitrary error strings, stack locals, URLs or credentials."""
    types: set[str] = set()
    frames: set[tuple[str, int]] = set()
    signals: set[str] = set()
    for item in content:
        if not isinstance(item, (str, dict)):
            continue
        text = item if isinstance(item, str) else json.dumps(item, ensure_ascii=False)
        if isinstance(item, dict) and isinstance(item.get("event"), str):
            text += "\n" + item["event"]
        types.update(ERROR_PATTERN.findall(text))
        for module, dag, line in FRAME_PATTERN.findall(text):
            if dag or module in PROJECT_MODULES:
                frames.add((f"dags/{dag}" if dag else f"src/mec360/{module}", int(line)))
        lowered = text.lower()
        for category, phrases in SIGNALS.items():
            if any(phrase in lowered for phrase in phrases):
                signals.add(category)
        # Airflow structured traceback objects may carry filename and line number.
        if isinstance(item, dict):
            pending = [item]
            for _ in range(200):
                if not pending:
                    break
                node = pending.pop()
                if isinstance(node, dict):
                    filename = node.get("filename")
                    line = node.get("lineno")
                    if isinstance(filename, str) and type(line) is int and 0 < line < 1_000_000:
                        for module in PROJECT_MODULES:
                            if filename.endswith(f"/src/mec360/{module}"):
                                frames.add((f"src/mec360/{module}", line))
                        if filename.endswith("/dags/mec360_daily.py"):
                            frames.add(("dags/mec360_daily.py", line))
                    pending.extend(v for v in node.values() if isinstance(v, (dict, list)))
                elif isinstance(node, list):
                    pending.extend(v for v in node if isinstance(v, (dict, list)))
    return {
        "error_types": sorted(types),
        "error_summaries": [ERRORS[t] for t in sorted(types)],
        "signals": sorted(signals),
        "project_frames": [
            {"file": filename, "line": line, "location": f"{filename}:{line}"}
            for filename, line in sorted(frames)[:12]
        ],
    }


def read_attempt(client: httpx.Client, base: str, task: dict, attempt: int) -> dict:
    """Read bounded JSON pages. Tokens and raw response bytes never leave this function."""
    result = {"attempt": attempt, "log_status": "UNAVAILABLE"}
    url = f"{base}/{quote(task['task_id'], safe='')}/logs/{attempt}"
    params = {"map_index": task["map_index"]}
    content = []
    try:
        for _ in range(MAX_LOG_PAGES):
            with client.stream(
                "GET", url, params=params, headers={"Accept": "application/json"}
            ) as res:
                if not res.is_success:
                    result["log_status"] = (
                        "AUTH_REQUIRED" if res.status_code in (401, 403) else "UNAVAILABLE"
                    )
                    break
                body = bytearray()
                for chunk in res.iter_bytes(chunk_size=8192):
                    if len(body) + len(chunk) > MAX_LOG_BYTES:
                        result["log_status"] = "PARTIAL"
                        return {**result, **safe_diagnostics(content)}
                    body.extend(chunk)
            payload = json.loads(body)
            items = payload["content"]
            if not isinstance(items, list):
                raise ValueError("invalid log content")
            content.extend(items)
            token = payload.get("continuation_token")
            if not token:
                result["log_status"] = "COMPLETE"
                break
            if not isinstance(token, str):
                raise ValueError("invalid continuation token")
            result["log_status"] = "PARTIAL"
            params["token"] = token
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        result["log_status"] = "PARTIAL" if content else "UNAVAILABLE"
    return {**result, **safe_diagnostics(content)}


def fetch_tasks(
    client: httpx.Client, dag_id: str, run_id: str, log_budget: int
) -> tuple[dict, int]:
    base = f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}/taskInstances"
    result = {"tasks": [], "task_lookup": "UNAVAILABLE"}
    try:
        response = client.get(base, params={"limit": MAX_TASKS})
        if not response.is_success:
            result["task_lookup"] = (
                "AUTH_REQUIRED" if response.status_code in (401, 403) else "UNAVAILABLE"
            )
            return result, log_budget
        payload = response.json()
        rows = payload["task_instances"]
        if not isinstance(rows, list):
            raise ValueError("invalid task list")
        result["task_lookup"] = (
            "COMPLETE" if payload.get("total_entries") == len(rows) <= MAX_TASKS else "PARTIAL"
        )
        for item in rows[:MAX_TASKS]:
            if not isinstance(item, dict) or not isinstance(item.get("task_id"), str):
                result["task_lookup"] = "PARTIAL"
                continue
            task = {
                key: item.get(key)
                for key in ("task_id", "state", "try_number", "start_date", "end_date", "duration")
            }
            task["map_index"] = item.get("map_index", -1)
            task["diagnostics"] = []
            number = task["try_number"]
            if isinstance(task["task_id"], str) and type(number) is int and number > 0:
                state = str(task["state"]).lower()
                # Current failed/retrying attempt and up to two previous attempts,
                # including recovered retries of ultimately successful tasks.
                last = number if state in ("failed", "up_for_retry") else number - 1
                for attempt in range(last, max(0, number - 3), -1):
                    if log_budget <= 0:
                        task["diagnostics"].append({"attempt": attempt, "log_status": "DEFERRED"})
                        continue
                    task["diagnostics"].append(read_attempt(client, base, task, attempt))
                    log_budget -= 1
            result["tasks"].append(task)
    except (httpx.HTTPError, KeyError, TypeError, ValueError):
        result["task_lookup"] = "PARTIAL" if result["tasks"] else "UNAVAILABLE"
    return result, log_budget
