"""Deterministic lifecycle tests; no financial writes or Docker daemon required."""

import json
import runpy
import signal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from mec360.config import Settings

stack = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "stack.py"))
namespace = stack["acquire_lock"].__globals__
Identity = stack["Identity"]


@pytest.fixture(autouse=True)
def sandbox(tmp_path, monkeypatch):
    for name, filename in (
        ("LOCK", "stack.lock"),
        ("CONTROL_LOCK", "control.lock"),
        ("STATE", "stack.json"),
        ("STOP", "stop.request"),
    ):
        monkeypatch.setitem(namespace, name, tmp_path / filename)
    monkeypatch.setattr(Settings, "load", lambda: Settings())
    monkeypatch.setitem(namespace, "port_available", lambda _port: True)
    monkeypatch.setitem(namespace, "port_open", lambda _port: False)


def test_supervisor_lock_is_exclusive_and_released():
    lock = stack["acquire_lock"]()
    assert lock is not None
    with lock:
        assert stack["managed"]()
        assert stack["acquire_lock"]() is None
    assert not stack["managed"]()


def test_control_lock_separate():
    with stack["acquire_lock"](namespace["CONTROL_LOCK"]):
        assert stack["acquire_lock"](namespace["CONTROL_LOCK"]) is None
        assert not stack["managed"]()


def test_state_is_replaced_atomically():
    state = namespace["STATE"]
    stack["write_state"]({"supervisor": "STARTING"})
    stack["write_state"]({"supervisor": "RUNNING"})
    assert stack["read_state"]() == {"supervisor": "RUNNING"}
    assert not state.with_suffix(".tmp").exists()


def test_monitor_restart_backoff(monkeypatch):
    service_class = stack["Service"]
    starts = []

    def start(self):
        starts.append(self.name)
        self.process = SimpleNamespace(poll=lambda: None)

    def stop(self):
        self.process = None

    monkeypatch.setattr(service_class, "start", start)
    monkeypatch.setattr(service_class, "stop", stop)
    service = service_class("monitor")
    service.maintain(100)
    assert starts == ["monitor"]
    service.process = SimpleNamespace(poll=lambda: 1, returncode=1)
    service.maintain(101)
    assert service.retry_at == 106
    service.maintain(105)
    assert starts == ["monitor"]
    service.maintain(106)
    assert starts == ["monitor", "monitor"]
    namespace["STOP"].touch()
    service.process = None
    service.maintain(200)
    assert starts == ["monitor", "monitor"]


def identities():
    return [
        Identity(101, 1.0, 101, 101, "supervisor"),
        Identity(102, 2.0, 102, 102, "airflow"),
        Identity(103, 3.0, 103, 103, "monitor"),
        Identity(104, 4.0, 104, 104, "metabase"),
        Identity(105, 5.0, 105, 105, "airflow"),  # detached descendant
    ]


@pytest.fixture
def simulated(monkeypatch):
    """A controllable OS/Docker boundary with real orchestration and state transitions."""
    live = identities()
    containers = ["db", "mb"]
    signals = []
    clock = [0.0]
    monkeypatch.setitem(namespace, "discover", lambda _known: (live.copy(), []))
    monkeypatch.setitem(namespace, "managed", lambda: any(p.role == "supervisor" for p in live))
    monkeypatch.setitem(namespace, "running_containers", lambda **_: containers.copy())
    monkeypatch.setitem(namespace, "stop_containers", containers.clear)
    monkeypatch.setitem(
        namespace,
        "port_available",
        lambda port: not (containers if port == 3001 else [p for p in live if p.role == "airflow"]),
    )
    monkeypatch.setitem(namespace, "port_open", lambda port: not namespace["port_available"](port))
    monkeypatch.setattr(namespace["time"], "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        namespace["time"], "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )

    def send(identity, sig):
        signals.append((identity, sig))
        live.remove(identity)

    monkeypatch.setitem(namespace, "signal_identity", send)
    stack["write_state"](
        {
            "identities": [p.as_dict() for p in live],
            "updated_at": stack["utc_now"](),
            "airflow": {"health": "HEALTHY"},
            "monitor": {"heartbeat": "CURRENT"},
            "metabase": {"health": "HEALTHY"},
        }
    )
    return SimpleNamespace(live=live, containers=containers, signals=signals, clock=clock)


def test_normal_stop_and_repeated_stop(simulated, monkeypatch):
    checks = []
    monkeypatch.setitem(namespace, "require_idle_airflow", lambda _: checks.append(True))
    assert stack["status"]()["supervisor"] == "RUNNING"
    stack["stop"]()
    assert checks == [True]
    assert not simulated.live and not simulated.containers
    assert all(sig == signal.SIGTERM for _, sig in simulated.signals)
    assert stack["status"]()["supervisor"] == "STOPPED"
    assert not namespace["STOP"].exists()
    stack["stop"]()
    assert stack["status"]()["supervisor"] == "STOPPED"
    assert len(simulated.signals) == 5


def test_force_bypasses_dag_and_escalates_only_stubborn_process(simulated, monkeypatch):
    monkeypatch.setitem(namespace, "require_idle_airflow", lambda _: pytest.fail("DAG check"))
    stubborn = simulated.live[-1]

    def send(identity, sig):
        simulated.signals.append((identity, sig))
        if identity != stubborn or sig == signal.SIGKILL:
            simulated.live.remove(identity)

    monkeypatch.setitem(namespace, "signal_identity", send)
    stack["stop"](force=True)
    assert [(p, sig) for p, sig in simulated.signals if sig == signal.SIGKILL] == [
        (stubborn, signal.SIGKILL)
    ]
    assert simulated.clock[0] <= 26
    assert stack["status"]()["supervisor"] == "STOPPED"


def test_active_dag_blocks_shutdown(simulated, monkeypatch):
    def active(_settings):
        raise RuntimeError("DAG active")

    monkeypatch.setitem(namespace, "require_idle_airflow", active)
    with pytest.raises(RuntimeError, match="DAG active"):
        stack["stop"]()
    assert not namespace["STOP"].exists()
    assert len(simulated.live) == 5 and not simulated.signals


@pytest.mark.parametrize(
    "body,blocked",
    [
        ({"total_entries": 0, "dag_runs": []}, False),
        ({"total_entries": 200, "dag_runs": [{"state": "running"}]}, True),
        ({"total_entries": 1, "dag_runs": []}, True),
        ({"total_entries": False, "dag_runs": []}, True),
    ],
)
def test_active_only_query_not_historical_pagination(monkeypatch, body, blocked):
    monkeypatch.setitem(namespace, "port_open", lambda _: True)
    monkeypatch.setitem(namespace, "discover", lambda _: ([identities()[1]], []))

    def handler(request):
        assert request.url.params.get_list("state") == ["queued", "running"]
        assert request.url.params["limit"] == "1"
        return httpx.Response(200, json=body)

    client = httpx.Client(base_url="http://localhost", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(namespace["httpx"], "Client", lambda **_: client)
    if blocked:
        with pytest.raises(RuntimeError):
            stack["require_idle_airflow"](Settings())
    else:
        stack["require_idle_airflow"](Settings())


def test_unreachable_dag_api_fails_closed(simulated, monkeypatch):
    monkeypatch.setitem(namespace, "port_open", lambda _: False)
    with pytest.raises(RuntimeError, match="Cannot verify"):
        stack["require_idle_airflow"](Settings())


def test_orphan_recovery_after_supervisor_crash(simulated, monkeypatch):
    simulated.live.pop(0)
    # Simulate lost state after a crash: discovery must still find tagged processes.
    namespace["STATE"].unlink()
    assert stack["status"]()["supervisor"] == "ORPHANED"
    with pytest.raises(RuntimeError, match="Existing MEC360"):
        stack["start"]()
    monkeypatch.setitem(namespace, "require_idle_airflow", lambda _: None)
    stack["stop"]()
    assert not simulated.live
    assert stack["status"]()["supervisor"] == "STOPPED"


def test_docker_failure_is_not_success_and_retry_recovers(simulated, monkeypatch):
    def unavailable():
        raise RuntimeError("Docker failed")

    monkeypatch.setitem(namespace, "stop_containers", unavailable)
    with pytest.raises(RuntimeError, match="Shutdown not verified"):
        stack["stop"](force=True)
    assert namespace["STOP"].exists()
    assert not simulated.live
    assert stack["status"]()["supervisor"] == "ORPHANED"
    assert stack["read_state"]()["supervisor"] == "DEGRADED"
    monkeypatch.setitem(namespace, "stop_containers", simulated.containers.clear)
    monkeypatch.setitem(namespace, "require_idle_airflow", lambda _: pytest.fail("rechecking"))
    stack["stop"]()
    assert stack["status"]()["supervisor"] == "STOPPED"


def test_inventory_failure_and_occupied_port_are_degraded(simulated, monkeypatch):
    simulated.live.clear()
    simulated.containers.clear()
    monkeypatch.setitem(namespace, "port_available", lambda _: False)
    with pytest.raises(RuntimeError, match="port still occupied"):
        stack["stop"](force=True)
    assert stack["status"]()["supervisor"] == "DEGRADED"


def test_stopping_status_while_controller_active(simulated):
    namespace["STOP"].touch()
    with stack["acquire_lock"](namespace["CONTROL_LOCK"]):
        assert stack["status"]()["supervisor"] == "STOPPING"


def test_docker_selection_is_project_directory_and_service_scoped(monkeypatch):
    root = str(namespace["ROOT"])

    def row(id_, directory, service):
        return json.dumps(
            {
                "ID": id_,
                "Labels": (
                    f"com.docker.compose.project=mec360,com.docker.compose.project.working_dir={directory},"
                    f"com.docker.compose.service={service}"
                ),
            }
        )

    calls = []
    responses = iter(
        [
            "\n".join(
                [
                    row("owned", root, "metabase"),
                    row("other", "/elsewhere", "metabase"),
                    row("other-service", root, "redis"),
                ]
            ),
            "",
            "",
        ]
    )

    def docker(*args, **kwargs):
        calls.append(args)
        return next(responses)

    monkeypatch.setitem(namespace, "docker_command", docker)
    stack["stop_containers"]()
    assert calls[1] == ("stop", "--time", "20", "owned")


def test_reused_pid_never_signaled(monkeypatch):
    process = SimpleNamespace(create_time=lambda: 99.0, send_signal=lambda _: pytest.fail("signal"))
    monkeypatch.setattr(namespace["psutil"], "Process", lambda _: process)
    stack["signal_identity"](identities()[0], signal.SIGTERM)


def test_restart_does_not_start_on_failed_shutdown(monkeypatch):
    monkeypatch.setattr(namespace["os"], "umask", lambda _: None)
    monkeypatch.setitem(namespace, "init_paths", lambda: None)
    monkeypatch.setattr(namespace["argparse"]._sys, "argv", ["stack.py", "restart", "--force"])
    monkeypatch.setitem(namespace, "start", lambda: pytest.fail("duplicate startup"))

    def fail(**_):
        raise RuntimeError("shutdown failed")

    monkeypatch.setitem(namespace, "stop", fail)
    with pytest.raises(SystemExit) as exc:
        stack["main"]()
    assert exc.value.code == 1


def test_inventory_finds_tagged_orphans_and_anchored_session(monkeypatch):
    uid = namespace["os"].getuid()
    root = str(namespace["ROOT"])
    proc = {}

    def fake(pid, ppid, sid, role=None, cwd="/unrelated"):
        env = (
            {namespace["OWNER"]: root, namespace["RUN"]: "test", namespace["ROLE"]: role}
            if role
            else {}
        )
        proc[pid] = SimpleNamespace(
            pid=pid,
            info={"uids": SimpleNamespace(real=uid), "ppid": ppid, "status": "running"},
            environ=lambda: env,
            cmdline=lambda: ["python"],
            cwd=lambda: cwd,
            create_time=lambda: float(pid),
            status=lambda: "running",
            uids=lambda: SimpleNamespace(real=uid),
            sid=sid,
        )

    fake(201, 1, 201, "airflow")  # orphaned leader, no supervisor
    fake(202, 1, 202, "airflow")  # detached child, environment survives
    fake(203, 1, 201)  # environment scrubbed but session anchored by leader
    fake(204, 1, 204)  # unrelated process
    monkeypatch.setattr(namespace["psutil"], "process_iter", lambda _: list(proc.values()))
    monkeypatch.setattr(namespace["psutil"], "Process", lambda pid: proc[pid])
    monkeypatch.setattr(namespace["os"], "getsid", lambda pid: proc[pid].sid)
    monkeypatch.setattr(namespace["os"], "getpgid", lambda pid: proc[pid].sid)
    owned, manual = stack["inventory"]([])
    assert {p.pid for p in owned} == {201, 202, 203}
    assert not manual


def test_inventory_unavailable_fails_closed(simulated, monkeypatch):
    def unavailable(_known):
        raise RuntimeError("Process inventory unavailable")

    monkeypatch.setitem(namespace, "discover", unavailable)
    with pytest.raises(RuntimeError, match="Shutdown not verified"):
        stack["stop"](force=True)
    assert stack["status"]()["supervisor"] == "DEGRADED"
    assert namespace["STOP"].exists()


def test_command_sequence_start_status_stop_restart(simulated, monkeypatch, tmp_path, capsys):
    """Exercise the same command dispatch as Make, with fake host I/O only."""
    simulated.live.clear()
    simulated.containers.clear()
    namespace["STATE"].unlink()
    monkeypatch.setitem(namespace, "LOGS", tmp_path)
    monkeypatch.setitem(namespace, "init_paths", lambda: None)
    monkeypatch.setitem(namespace, "preflight", lambda _: None)
    monkeypatch.setitem(namespace, "require_idle_airflow", lambda _: None)
    monkeypatch.setattr(Identity, "alive", lambda self: self in simulated.live)
    monkeypatch.setattr(Identity, "capture", classmethod(lambda cls, pid, role: simulated.live[0]))
    launches = []

    def popen(_args, **kwargs):
        assert kwargs["start_new_session"]
        run = kwargs["env"][namespace["RUN"]]
        launches.append(run)
        simulated.live.extend(identities())
        simulated.containers.extend(["db", "mb"])
        stack["write_state"](
            {
                "run": run,
                "updated_at": stack["utc_now"](),
                "identities": [p.as_dict() for p in simulated.live],
                "airflow": {"health": "HEALTHY"},
                "monitor": {"heartbeat": "CURRENT"},
                "metabase": {"health": "HEALTHY"},
            }
        )
        return SimpleNamespace(pid=101, poll=lambda: None)

    monkeypatch.setattr(namespace["subprocess"], "Popen", popen)

    def command(*args):
        monkeypatch.setattr(namespace["argparse"]._sys, "argv", ["stack.py", *args])
        stack["main"]()

    command("start")
    command("start")
    assert len(launches) == 1
    command("status")
    assert '"supervisor": "RUNNING"' in capsys.readouterr().out
    command("stop")
    command("stop")
    command("status")
    assert '"supervisor": "STOPPED"' in capsys.readouterr().out
    command("restart", "--force")
    assert len(launches) == 2
    command("restart")
    assert len(launches) == 3 and len(simulated.live) == 5
    command("stop")
    assert not simulated.live and not simulated.containers


def test_shutdown_marker_prevents_supervisor_startup(monkeypatch):
    namespace["STOP"].write_text("accepted\n")
    supervisor = identities()[0]
    monkeypatch.setenv(namespace["RUN"], "test")
    monkeypatch.setattr(Identity, "capture", classmethod(lambda *_: supervisor))
    monkeypatch.setitem(namespace, "discover", lambda _: ([supervisor], []))
    monkeypatch.setattr(stack["Service"], "start", lambda _: pytest.fail("launched during stop"))
    # Don't replace pytest's live signal handlers.
    monkeypatch.setattr(namespace["signal"], "signal", lambda *_: None)
    stack["supervision"](Settings())
    assert stack["read_state"]()["supervisor"] == "STOPPING"
    assert namespace["STOP"].exists()


def test_real_process_orphan_recovery_on_supported_host(monkeypatch, tmp_path):
    """Real PID/session and inherited-environment test, skipped in restricted sandboxes."""
    import os
    import subprocess
    import sys
    import time

    try:
        namespace["psutil"].pids()
    except (OSError, namespace["psutil"].Error):
        pytest.skip("Host process enumeration is restricted")
    monkeypatch.setitem(namespace, "ROOT", tmp_path)
    ready = tmp_path / "child.pid"
    code = (
        "import os, subprocess, sys, time, pathlib;"
        "env=dict(os.environ, MEC360_STACK_ROLE='airflow');"
        "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(120)'],"
        " env=env, start_new_session=True);"
        "pathlib.Path(sys.argv[1]).write_text(str(child.pid));"
        "time.sleep(120)"
    )
    parent = subprocess.Popen(
        [sys.executable, "-c", code, str(ready)],
        env={
            **os.environ,
            namespace["OWNER"]: str(tmp_path),
            namespace["RUN"]: "isolated-test",
            namespace["ROLE"]: "supervisor",
        },
        start_new_session=True,
    )
    known = []
    try:
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready.exists()
        child_pid = int(ready.read_text())
        known = [Identity.capture(child_pid, "airflow")]
        parent.kill()
        parent.wait(timeout=5)
        live, _ = stack["discover"]([])
        assert any(item.pid == child_pid and item.role == "airflow" for item in live)
        stack["terminate"]([], {"airflow"}, grace=3)
        assert not known[0].alive()
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait(timeout=5)
        for item in known:
            stack["signal_identity"](item, signal.SIGKILL)
