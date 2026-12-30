"""Manage the existing MEC360 local services without reseeding financial data."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import socket
import sqlite3
import subprocess
import time
from contextlib import closing, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO
from uuid import uuid4

import httpx
import psutil

from mec360.config import Settings
from mec360.watchdog import DAG_ID, authenticate_airflow

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "data" / "runtime"
LOGS = ROOT / "data" / "logs"
LOCK = RUNTIME / "stack.lock"
STATE = RUNTIME / "stack.json"
STOP = RUNTIME / "stop.request"
CONTROL_LOCK = RUNTIME / "control.lock"
PYTHON = ROOT / ".venv" / "bin" / "python"
SERVICES = ("airflow", "monitor", "metabase")
PORTS = (8088, 3001)
TERM_TIMEOUT = 20
KILL_TIMEOUT = 5
SUPERVISOR_TIMEOUT = 15
OWNER = "MEC360_STACK_ROOT"
RUN = "MEC360_STACK_RUN"
ROLE = "MEC360_STACK_ROLE"
ENDPOINTS = {
    "airflow": "http://127.0.0.1:8088/api/v2/monitor/health",
    "metabase": "http://127.0.0.1:3001/api/health",
}
BACKOFF = (5, 15, 30, 60)
STARTUP_TIMEOUT = 180


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def init_paths() -> None:
    RUNTIME.mkdir(parents=True, exist_ok=True, mode=0o700)
    LOGS.mkdir(parents=True, exist_ok=True)


def acquire_lock(path: Path | None = None) -> IO[str] | None:
    lock = (path or LOCK).open("a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        return None
    return lock


def acquire_control(action: str) -> IO[str]:
    # A stop issued during preflight waits for the bounded startup transaction.
    deadline = time.monotonic() + (180 if action in ("stop", "restart") else 0)
    while True:
        lock = acquire_lock(CONTROL_LOCK)
        if lock is not None:
            return lock
        if time.monotonic() >= deadline:
            raise RuntimeError("Another lifecycle operation is in progress; retry shortly")
        time.sleep(0.25)


def managed() -> bool:
    with_lock = acquire_lock()
    if with_lock is None:
        return True
    with_lock.close()
    return False


def write_state(state: dict) -> None:
    temporary = STATE.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2))
    temporary.replace(STATE)


def read_state() -> dict:
    try:
        state = json.loads(STATE.read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        raise RuntimeError("Cannot read lifecycle state; inspect data/runtime/stack.json") from exc
    if not isinstance(state, dict):
        raise RuntimeError("Invalid lifecycle state")
    return state


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def port_available(port: int) -> bool:
    if port_open(port):
        return False
    try:
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False


def health(service: str, settings: Settings) -> str:
    """Report API and component health separately from process existence."""
    try:
        if service == "airflow":
            with httpx.Client(base_url="http://127.0.0.1:8088", timeout=5) as client:
                if settings.airflow_token:
                    client.headers["Authorization"] = f"Bearer {settings.airflow_token}"
                response = client.get("/api/v2/monitor/health")
                if (
                    response.status_code in (401, 403)
                    and settings.airflow_password
                    and authenticate_airflow(
                        client, settings.airflow_username, settings.airflow_password
                    )
                ):
                    response = client.get("/api/v2/monitor/health")
                if response.status_code in (401, 403):
                    return "AUTH_REQUIRED"
                response.raise_for_status()
                body = response.json()
                return (
                    "HEALTHY"
                    if all(
                        body.get(part, {}).get("status") == "healthy"
                        for part in ("scheduler", "metadatabase")
                    )
                    and body.get("dag_processor", {}).get("status") in ("healthy", None)
                    else "DEGRADED"
                )
        with httpx.Client(timeout=5) as client:
            response = client.get(ENDPOINTS[service])
            response.raise_for_status()
            return "HEALTHY" if response.json().get("status") == "ok" else "DEGRADED"
    except (httpx.HTTPError, ValueError, TypeError, AttributeError):
        return "UNREACHABLE"


def monitor_health(settings: Settings) -> tuple[str, str | None]:
    path = ROOT / "data" / "observability.db"
    try:
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=2)) as db:
            row = db.execute(
                "SELECT payload FROM monitoring_observations ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        if row is None:
            return "WAITING", None
        record = json.loads(row[0])
        timestamp = record["observed_at"]
        age = (datetime.now(UTC) - datetime.fromisoformat(timestamp)).total_seconds()
        if age > max(900, settings.monitor_interval * 3):
            return "STALE", timestamp
        return ("CLOUD_ERROR" if record.get("warehouse_error") else "CURRENT"), timestamp
    except (sqlite3.Error, ValueError, KeyError, OSError):
        return "WAITING", None


@dataclass(frozen=True)
class Identity:
    pid: int
    created: float
    pgid: int
    sid: int
    role: str

    @classmethod
    def capture(cls, pid: int, role: str) -> Identity:
        return cls(pid, psutil.Process(pid).create_time(), os.getpgid(pid), os.getsid(pid), role)

    def alive(self) -> bool:
        try:
            process = psutil.Process(self.pid)
            return (
                process.uids().real == os.getuid()
                and process.create_time() == self.created
                and process.status() != psutil.STATUS_ZOMBIE
                and os.getpgid(self.pid) == self.pgid
                and os.getsid(self.pid) == self.sid
            )
        except (psutil.NoSuchProcess, ProcessLookupError):
            return False

    def as_dict(self) -> dict:
        return vars(self).copy()


def recorded(state: dict) -> list[Identity]:
    entries = state.get("identities", [])
    if not isinstance(entries, list):
        raise RuntimeError("Invalid lifecycle process inventory")
    result = []
    for entry in entries:
        try:
            identity = Identity(**entry)
            if (
                type(identity.pid) is not int
                or type(identity.pgid) is not int
                or type(identity.sid) is not int
                or identity.pid <= 1
                or identity.pgid <= 1
                or identity.sid <= 1
                or identity.role not in (*SERVICES, "supervisor")
                or not isinstance(identity.created, (int, float))
            ):
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise RuntimeError("Invalid lifecycle process identity") from exc
        result.append(identity)
    return result


def inventory(known: list[Identity]) -> tuple[list[Identity], list[int]]:
    """Discover tagged descendants, and session members anchored by a verified identity.

    Never infer ownership from an executable name or an unanchored PGID.
    """
    owned = {item.pid: item for item in known if item.alive()}
    candidates = {}
    manual = []
    for process in psutil.process_iter(["pid", "uids", "ppid", "status"]):
        try:
            if (
                process.info["uids"].real != os.getuid()
                or process.info["status"] == psutil.STATUS_ZOMBIE
            ):
                continue
            env = process.environ()
            role = env.get(ROLE)
            if env.get(OWNER) == str(ROOT) and env.get(RUN) and role in (*SERVICES, "supervisor"):
                owned[process.pid] = Identity.capture(process.pid, role)
            else:
                candidates[process.pid] = process
                if env.get("AIRFLOW_HOME") == str(ROOT / "data" / "airflow") or (
                    "-m mec360.watchdog" in " ".join(process.cmdline())
                    and process.cwd() == str(ROOT)
                ):
                    manual.append(process.pid)
        except (psutil.NoSuchProcess, ProcessLookupError, psutil.ZombieProcess):
            continue
        except (psutil.AccessDenied, PermissionError):
            # macOS protects some unrelated system processes' environments.
            # Still include their session/parent metadata when accessible.
            candidates[process.pid] = process
            with suppress(psutil.Error, OSError):
                if process.cwd() == str(ROOT) and (
                    "airflow" in " ".join(process.cmdline())
                    or "mec360.watchdog" in " ".join(process.cmdline())
                ):
                    manual.append(process.pid)

    changed = True
    while changed:
        changed = False
        for pid, process in list(candidates.items()):
            try:
                sid = os.getsid(pid)
                parent = owned.get(process.info["ppid"])
                anchor = next((item for item in owned.values() if item.sid == sid), None)
                if parent or anchor:
                    owned[pid] = Identity.capture(pid, (parent or anchor).role)
                    del candidates[pid]
                    changed = True
            except (psutil.NoSuchProcess, ProcessLookupError, psutil.ZombieProcess):
                del candidates[pid]
    return list(owned.values()), sorted(set(manual) - owned.keys())


def discover(known: list[Identity]) -> tuple[list[Identity], list[int]]:
    try:
        return inventory(known)
    except (OSError, psutil.Error) as exc:
        raise RuntimeError("Process inventory unavailable; cannot verify lifecycle") from exc


def signal_identity(identity: Identity, sig: signal.Signals) -> None:
    with suppress(psutil.NoSuchProcess, ProcessLookupError):
        process = psutil.Process(identity.pid)
        if process.create_time() == identity.created and identity.alive():
            process.send_signal(sig)


def terminate(known: list[Identity], roles: set[str], *, grace: int = TERM_TIMEOUT) -> None:
    """Rescan throughout shutdown, including children that outlive their leader."""
    signaled: set[Identity] = set()
    for sig, timeout in ((signal.SIGTERM, grace), (signal.SIGKILL, KILL_TIMEOUT)):
        deadline = time.monotonic() + timeout
        while True:
            live, _ = discover(known)
            known[:] = live
            targets = [item for item in live if item.role in roles]
            if not targets:
                return
            # Stop the launcher first, then descendants, to suppress new work.
            for item in sorted(targets, key=lambda item: item.pid != item.sid):
                if item not in signaled or sig == signal.SIGKILL:
                    try:
                        signal_identity(item, sig)
                    except (psutil.AccessDenied, PermissionError):
                        # Continue terminating peers; final inventory reports survivors.
                        continue
                    signaled.add(item)
            if time.monotonic() >= deadline:
                break
            time.sleep(0.25)
    live, _ = discover(known)
    if any(item.role in roles for item in live):
        raise RuntimeError("Owned processes remain after TERM/KILL")


def docker_command(*args: str, timeout: int = 10) -> str:
    try:
        result = subprocess.run(
            ["docker", *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError("Docker command unavailable or timed out") from exc
    if result.returncode:
        raise RuntimeError("Docker command failed; check Docker Desktop")
    return result.stdout


def running_containers(*, reject_foreign: bool = False) -> list[str]:
    """Select only live containers with the exact Compose project, service and directory."""
    output = docker_command(
        "ps",
        *(("--all",) if reject_foreign else ()),
        "--no-trunc",
        "--filter",
        "label=com.docker.compose.project=mec360",
        "--format",
        "{{json .}}",
    )
    ids = []
    for line in output.splitlines():
        try:
            row = json.loads(line)
            labels = dict(label.split("=", 1) for label in row["Labels"].split(",") if "=" in label)
            if labels.get("com.docker.compose.service") in (
                "metabase",
                "metabase-db",
            ) and labels.get("com.docker.compose.project.working_dir") == str(ROOT):
                if not reject_foreign or row.get("State") in ("running", "restarting", "paused"):
                    ids.append(row["ID"])
            elif reject_foreign:
                raise RuntimeError("Conflicting Docker Compose project name; inspect Docker")
        except (ValueError, KeyError, TypeError) as exc:
            raise RuntimeError("Invalid Docker inventory") from exc
    return ids


def stop_containers() -> None:
    ids = running_containers()
    if ids:
        # Docker handles graceful stop then kill after the specified grace.
        docker_command("stop", "--time", "20", *ids, timeout=60)
    # Recheck after a short settle interval: a cancelled Compose client may
    # have left a Docker daemon request in flight.
    time.sleep(2)
    if running_containers():
        raise RuntimeError("MEC360 Docker containers remain active")


def compose(*args: str, timeout: int = 45) -> subprocess.CompletedProcess:
    password_file = ROOT / "data" / "metabase-db-password"
    if not password_file.is_file():
        raise RuntimeError(
            "Metabase password file missing; run start_metabase.sh for initial setup"
        )
    env = {**os.environ, "MEC360_METABASE_DB_PASSWORD": password_file.read_text().strip()}
    return subprocess.run(
        ["docker", "compose", "--project-name", "mec360", *args],
        cwd=ROOT,
        env=env,
        timeout=timeout,
        capture_output=True,
        text=True,
        check=False,
    )


def preflight(settings: Settings) -> None:
    from mec360.cloud import ensure_billing_disabled

    if not (ROOT / ".airflow-venv" / "bin" / "airflow").is_file():
        raise RuntimeError("Airflow environment missing; complete the existing manual setup first")
    if not (ROOT / "data" / "airflow" / "simple_auth_manager_passwords.json.generated").is_file():
        raise RuntimeError("Complete the initial interactive Airflow setup before managed startup")
    if not settings.airflow_password and not settings.airflow_token:
        raise RuntimeError("Configure unattended Airflow credentials in private .env")
    if settings.enable_gemini:
        settings.require_gemini()
    if not port_available(8088):
        raise RuntimeError("Stop the foreground Airflow and monitor before switching to make start")
    result = subprocess.run(
        ["docker", "info", "--format", "{{.ServerVersion}}"], capture_output=True, timeout=15
    )
    if result.returncode:
        raise RuntimeError("Docker Desktop is not ready; open it first")
    ensure_billing_disabled()


@dataclass
class Service:
    name: str
    process: subprocess.Popen | None = None
    identity: Identity | None = None
    restarts: int = 0
    retry_at: float = 0
    started: float = 0

    def start(self) -> None:
        script = ROOT / "scripts" / f"start_{self.name}.sh"
        with (LOGS / f"{self.name}.log").open("ab") as output:
            self.process = subprocess.Popen(
                ["bash", str(script)],
                cwd=ROOT,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env={**os.environ, ROLE: self.name},
            )
        self.identity = Identity.capture(self.process.pid, self.name)
        self.started = time.monotonic()
        print(f"{utc_now()} started {self.name}", flush=True)

    def maintain(self, now: float) -> None:
        if STOP.exists():
            return
        if self.process is not None:
            if self.process.poll() is None:
                if now - self.started > 300:
                    self.restarts = 0
                return
            print(f"{utc_now()} {self.name} exited ({self.process.returncode})", flush=True)
            self.stop()
            delay = BACKOFF[min(self.restarts, len(BACKOFF) - 1)]
            self.restarts += 1
            self.retry_at = now + delay
        if now >= self.retry_at and not STOP.exists():
            self.start()

    def stop(self) -> None:
        known = [self.identity] if self.identity else []
        terminate(known, {self.name})
        if self.process is not None:
            self.process.wait(timeout=5)
        self.process = None
        self.identity = None

    def status(self) -> dict:
        running = self.process is not None and self.process.poll() is None
        return {"process": "RUNNING" if running else "STOPPED", "restarts": self.restarts}


def supervision(settings: Settings) -> None:
    stopping = False

    def request_stop(*_args) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    services = {name: Service(name) for name in SERVICES}
    supervisor = Identity.capture(os.getpid(), "supervisor")
    state = {"supervisor": "STARTING", "run": os.environ[RUN]}
    started = time.monotonic()

    def publish() -> None:
        # Preserve all known identities, including launcher groups, in every heartbeat.
        known = [supervisor, *(s.identity for s in services.values() if s.identity)]
        known.extend(recorded(state))
        live, _ = discover(known)
        state["identities"] = [item.as_dict() for item in live]
        state["updated_at"] = utc_now()
        write_state(state)

    def stop_requested() -> bool:
        return stopping or STOP.exists()

    def launch(name: str) -> None:
        if not stop_requested():
            services[name].start()
            publish()

    try:
        publish()
        launch("airflow")
        # Metabase startup runs in its own tracked session, never a blocking subprocess.run.
        monitor_started = False
        while not stop_requested():
            services["airflow"].maintain(time.monotonic())
            publish()
            if stop_requested():
                break
            airflow = health("airflow", settings)
            if not monitor_started and (
                airflow == "HEALTHY" or time.monotonic() - started >= STARTUP_TIMEOUT
            ):
                launch("monitor")
                launch("metabase")
                monitor_started = True
            if stop_requested():
                break
            if monitor_started:
                services["monitor"].maintain(time.monotonic())
            metabase = services["metabase"]
            if monitor_started and (
                metabase.process is None or metabase.process.poll() not in (None, 0)
            ):
                metabase.maintain(time.monotonic())
            if stop_requested():
                break
            monitor, heartbeat = monitor_health(settings)
            state.update(
                {
                    "supervisor": "RUNNING",
                    "airflow": {**services["airflow"].status(), "health": airflow},
                    "monitor": {
                        **services["monitor"].status(),
                        "heartbeat": monitor,
                        "observed_at": heartbeat,
                    },
                    "metabase": {"health": health("metabase", settings)},
                }
            )
            publish()
            for _ in range(10):
                if stop_requested():
                    break
                time.sleep(1)
    finally:
        # The serialized stop controller owns cleanup and final verification.
        # A standalone supervisor crash/TERM leaves the identities recoverable.
        state["supervisor"] = "STOPPING" if stop_requested() else "DEGRADED"
        publish()


def start() -> None:
    if managed():
        if STOP.exists():
            raise RuntimeError("Shutdown pending; run make stop before starting")
        print("MEC360 already supervised. Use make status.")
        return
    state = read_state()
    live, manual = discover(recorded(state))
    if live or manual:
        raise RuntimeError("Existing MEC360 processes detected; stop/recover them before starting")
    containers = running_containers(reject_foreign=True)
    if not port_available(3001) and not containers:
        raise RuntimeError("Metabase port 3001 is occupied by an unverified service")
    if STOP.exists():
        raise RuntimeError("Previous shutdown not verified; run make stop before starting")
    preflight(Settings.load())
    run = uuid4().hex
    with (LOGS / "supervisor.log").open("ab") as log:
        child = subprocess.Popen(
            [str(PYTHON), str(Path(__file__).resolve()), "_run"],
            cwd=ROOT,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env={**os.environ, OWNER: str(ROOT), RUN: run, ROLE: "supervisor"},
        )
    identity = Identity.capture(child.pid, "supervisor")
    for _ in range(50):
        if managed() and read_state().get("run") == run and identity.alive():
            print("MEC360 supervisor started. Use make status to track initialization.")
            return
        if child.poll() is not None:
            break
        time.sleep(0.1)
    # Do not leave a delayed supervisor free to start after this command failed.
    STOP.touch()
    terminate([identity], {"supervisor"}, grace=2)
    raise RuntimeError("Supervisor did not start; run make stop to recover")


def require_idle_airflow(settings: Settings) -> None:
    live, manual = discover(recorded(read_state()))
    airflow_owned = any(item.role == "airflow" for item in live)
    if not port_open(8088):
        # Running processes without a reachable API cannot prove idleness.
        if airflow_owned or manual:
            raise RuntimeError("Cannot verify DAG is idle; use make stop FORCE=1")
        return
    if not airflow_owned or manual:
        raise RuntimeError("Cannot verify ownership of Airflow API; inspect local services")
    try:
        with httpx.Client(base_url="http://127.0.0.1:8088", timeout=10) as client:
            if settings.airflow_token:
                client.headers["Authorization"] = f"Bearer {settings.airflow_token}"
            if settings.airflow_password:
                authenticate_airflow(client, settings.airflow_username, settings.airflow_password)
            # Query active states directly; historical runs cannot fill the page.
            # Any returned row blocks shutdown, so no subsequent page is needed.
            response = client.get(
                f"/api/v2/dags/{DAG_ID}/dagRuns",
                params={"limit": 1, "state": ["queued", "running"]},
            )
            response.raise_for_status()
            body = response.json()
            count, runs = body["total_entries"], body["dag_runs"]
            if type(count) is not int or count < 0 or not isinstance(runs, list):
                raise ValueError("Invalid active run inventory")
            if count or runs:
                raise RuntimeError("DAG active; wait before stopping")
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        raise RuntimeError(
            "Cannot verify DAG is idle; inspect Airflow or use make stop FORCE=1"
        ) from None


def shutdown_report(state: dict) -> dict:
    errors = []
    live = recorded(state)
    manual = []
    containers = []
    try:
        live, manual = discover(live)
    except RuntimeError as exc:
        errors.append(str(exc))
    try:
        containers = running_containers()
    except RuntimeError as exc:
        errors.append(str(exc))
    ports = {str(port): port_open(port) for port in PORTS}
    availability = {str(port): port_available(port) for port in PORTS}
    return {
        "identities": [item.as_dict() for item in live],
        "unmanaged_pids": manual,
        "containers": containers,
        "ports_open": ports,
        "ports_available": availability,
        "verification_errors": errors,
    }


def status() -> dict:
    previous = read_state()
    report = shutdown_report(previous)
    locked = managed()
    controller = acquire_lock(CONTROL_LOCK)
    busy = controller is None
    if controller is not None:
        controller.close()
    live = report["identities"]
    supervisor = any(item["role"] == "supervisor" for item in live)
    remaining = bool(live or report["containers"])
    unverified = bool(report["verification_errors"] or report["unmanaged_pids"])
    ports_occupied = not all(report["ports_available"].values())
    if STOP.exists() and busy:
        phase = "STOPPING"
    elif unverified:
        phase = "DEGRADED"
    elif not locked:
        phase = "ORPHANED" if remaining else ("DEGRADED" if ports_occupied else "STOPPED")
    elif not supervisor or STOP.exists():
        phase = "DEGRADED"
    else:
        try:
            age = (
                datetime.now(UTC) - datetime.fromisoformat(previous["updated_at"])
            ).total_seconds()
            fresh = 0 <= age <= 60
        except (KeyError, ValueError, TypeError):
            fresh = False
        healthy = (
            fresh
            and previous.get("airflow", {}).get("health") == "HEALTHY"
            and previous.get("monitor", {}).get("heartbeat") == "CURRENT"
            and previous.get("metabase", {}).get("health") == "HEALTHY"
            and any(item["role"] == "airflow" for item in live)
            and any(item["role"] == "monitor" for item in live)
            and len(report["containers"]) >= 2
            and all(report["ports_open"].values())
        )
        phase = "RUNNING" if healthy else "DEGRADED"
    return {**previous, **report, "supervisor": phase, "managed": locked}


def accept_shutdown() -> None:
    temporary = STOP.with_suffix(".tmp")
    temporary.write_text("accepted\n")
    temporary.replace(STOP)


def stop(*, force: bool = False) -> None:
    state = read_state()
    # A repeated request must finish the already accepted shutdown, not re-check a dead API.
    if not force and not (STOP.exists() and STOP.read_text() == "accepted\n"):
        require_idle_airflow(Settings.load())
    accept_shutdown()
    print("Stopping MEC360; persistent databases and cloud data are retained.", flush=True)
    errors = []
    known = recorded(state)
    try:
        # Marker stops the restart loop. TERM interrupts the supervisor's bounded health polling;
        # only kill it if it cannot exit. Legacy lock holders get the marker but no guessed signal.
        terminate(known, {"supervisor"}, grace=SUPERVISOR_TIMEOUT)
        deadline = time.monotonic() + SUPERVISOR_TIMEOUT
        while managed() and time.monotonic() < deadline:
            time.sleep(0.25)
        if managed():
            raise RuntimeError("Supervisor lock still held; cannot safely stop services")
    except (RuntimeError, OSError, psutil.Error) as exc:
        errors.append(f"Supervisor shutdown: {type(exc).__name__}: {exc}")
    if not managed():
        try:
            known.extend(recorded(read_state()))
            terminate(known, set(SERVICES))
        except (RuntimeError, OSError, psutil.Error) as exc:
            errors.append(f"Service shutdown: {type(exc).__name__}: {exc}")
        try:
            stop_containers()
        except RuntimeError as exc:
            errors.append(str(exc))
    report = shutdown_report({**state, "identities": [item.as_dict() for item in known]})
    errors.extend(report["verification_errors"])
    if report["identities"] or managed():
        errors.append("MEC360 processes remain")
    if report["unmanaged_pids"]:
        errors.append("Unverified/legacy MEC360 processes remain; stop their own terminals")
    if report["containers"]:
        errors.append("MEC360 containers remain active")
    if not all(report["ports_available"].values()):
        errors.append("Airflow or Metabase port still occupied or unavailable")
    # Never overwrite state while a surviving supervisor can still write it.
    if not managed():
        write_state(
            {
                **(state if errors else {"run": state.get("run")}),
                **report,
                "supervisor": "DEGRADED" if errors else "STOPPED",
                "shutdown_errors": errors,
                "updated_at": utc_now(),
            }
        )
    if errors:
        raise RuntimeError("Shutdown not verified: " + "; ".join(errors))
    STOP.unlink(missing_ok=True)
    print("MEC360 STOPPED: processes and containers stopped; ports available.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--force", action="store_true", help="Stop even if active DAG runs cannot be ruled out"
    )
    parser.add_argument("action", choices=("start", "stop", "restart", "status", "logs", "_run"))
    parser.add_argument(
        "service", nargs="?", choices=("supervisor", "airflow", "monitor", "metabase")
    )
    args = parser.parse_args()
    os.umask(0o077)
    init_paths()
    try:
        if args.action in ("start", "stop", "restart"):
            with acquire_control(args.action):
                if args.action in ("stop", "restart"):
                    stop(force=args.force)
                if args.action in ("start", "restart"):
                    start()
        elif args.action == "status":
            print(json.dumps(status(), indent=2))
        elif args.action == "logs":
            if args.service == "metabase":
                result = compose("logs", "--tail", "100", "metabase")
                if result.returncode:
                    raise RuntimeError("Metabase logs unavailable; check Docker Desktop")
                print(result.stdout)
            else:
                log = LOGS / f"{args.service or 'supervisor'}.log"
                if log.exists():
                    with log.open("rb") as file:
                        file.seek(max(0, log.stat().st_size - 24000))
                        print(file.read().decode(errors="replace"))
                else:
                    print("No managed log yet.")
        else:
            if os.environ.get(OWNER) != str(ROOT) or not os.environ.get(RUN):
                raise RuntimeError("Internal supervisor must be launched by make start")
            lock = acquire_lock()
            if lock is None:
                return
            with lock:
                supervision(Settings.load())
    except (RuntimeError, ValueError) as exc:
        parser.exit(1, f"MEC360: {exc}\n")
    except (OSError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"MEC360: {type(exc).__name__}; check local service prerequisites.\n")


if __name__ == "__main__":
    main()
