"""Antigravity 3-window control-process fault injection and recovery verifier (C06)."""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import time
from typing import Iterable, Optional
import uuid

from .adapter import SessionRef
from .ag_completion import (
    PendingTurn,
    correlated_stop,
    managed_prompt,
    verify_antigravity_idle_baseline,
)
from .antigravity import AntigravityAdapter, FileBridge
from .coordination import Coordination
from .dispatch import result_handoff
from .message_store import Principal
from .native_scope import attach_antigravity
from .runtime import HostLock
from .session_guard import SessionGuard, SessionState
from .stop_hook import load_events

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / ".local"
PROJECT = "Multi-Harness"
HOST = Principal(PROJECT, "host")
WORKER = Principal(PROJECT, "antigravity")
PROBE_INSTRUCTION = "仅回复 OK，不调用任何工具，不修改文件。"
EXIT_CODES = {"pending": 70, "unknown": 71, "accepted": 72}


def _check(condition: bool, reason: str) -> None:
    if not condition:
        raise RuntimeError(reason)


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json_new(path: Path, data: dict) -> None:
    if path.exists() or path.is_symlink():
        raise FileExistsError(f"refusing to overwrite existing evidence file: {path.name}")
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600),
        "w",
        encoding="utf-8",
    ) as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())


def _validate_run_dir(run_dir: Path) -> Path:
    resolved = run_dir.resolve(strict=False)
    for prefix in ("p3-delivery", "mcp-human-acceptance", "closeout-"):
        target = (LOCAL / prefix).resolve(strict=False)
        if resolved == target or target in resolved.parents or resolved.name.startswith(prefix):
            raise PermissionError("refusing to touch protected delivery/closeout directory")
    if run_dir.is_symlink():
        raise PermissionError("run_dir cannot be a symlink")
    return resolved


def _fault_worker_process(
    db_str: str,
    pipe,
    brain_str: str,
    native_id: str,
    task_id: str,
) -> None:
    """Isolated child process holding HostLock; intentionally crashes at exact fault window."""
    db = Path(db_str)
    brain = Path(brain_str)

    def bridge_via_pipe(req: dict) -> dict:
        pipe.send(("bridge", req))
        result = pipe.recv()
        if req.get("op") == "send" and task_id == "unknown":
            os._exit(EXIT_CODES["unknown"])
        return result

    with HostLock(db), closing(Coordination(db)) as c:
        adapter = AntigravityAdapter("local", PROJECT, brain, bridge_via_pipe)
        session = adapter.register(native_id)
        c.discover(WORKER, session)
        guard = SessionGuard(adapter, session)
        guard.activate(native_idle=True, history_reconciled=True)
        lease = c.claim(WORKER, guard, seconds=150)
        _check(lease is not None and lease.task == task_id, "unexpected fault lease")
        if task_id == "pending":
            os._exit(EXIT_CODES["pending"])
        receipt = c.submit(lease, guard, handoff_instruction=PROBE_INSTRUCTION)
        _check(receipt.outcome.value == "accepted" and guard.state == SessionState.BUSY, "submit failed")
        state = c.takeover(WORKER, guard)
        _check(state == SessionState.TAKEOVER_PENDING, "expected TAKEOVER_PENDING")
        pipe.send(("takeover_done", receipt.request_id))
        os._exit(EXIT_CODES["accepted"])


def _inject_fault(
    *,
    db: Path,
    brain: Path,
    bridge,
    native_id: str,
    task_id: str,
    deadline: float,
) -> dict:
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(
        target=_fault_worker_process,
        args=(str(db), child, str(brain), native_id, task_id),
    )
    proc.start()
    child.close()
    try:
        while parent.poll(max(0.0, deadline - time.monotonic())):
            try:
                kind, payload = parent.recv()
            except EOFError:
                break
            if kind == "takeover_done":
                _check(task_id == "accepted", "unexpected takeover_done")
                break
            _check(kind == "bridge" and isinstance(payload, dict), "invalid child pipe message")
            _check(payload.get("op") in ("metadata", "send"), "unexpected bridge op")
            _check(payload.get("conversation_id") == native_id, "conversation_id mismatch")
            if payload.get("op") == "send":
                _check(time.monotonic() < deadline, "fault injection budget exceeded")
            parent.send(bridge(payload))
        proc.join(5.0)
        _check(
            proc.exitcode == EXIT_CODES[task_id],
            f"unexpected child exit {proc.exitcode} for {task_id}",
        )
        return {"pid": proc.pid, "exit_code": proc.exitcode}
    finally:
        parent.close()
        if proc.is_alive():
            proc.terminate()
            proc.join(5.0)
        if proc.is_alive():
            proc.kill()
            proc.join(2.0)
        _check(not proc.is_alive(), "fault child process failed to terminate")


class AntigravityFaultRecoveryRunner:
    """Runs and audits C06 3-window control-process fault recovery on Antigravity."""

    def __init__(
        self,
        run_dir: Path,
        *,
        project_id: str,
        workspaces: Iterable[Path],
        events_dir: Path,
        brain: Path,
        adapter: AntigravityAdapter,
        bridge,
    ):
        self.run_dir = _validate_run_dir(run_dir)
        self.run_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = self.run_dir / "runtime.sqlite"
        self.project_id = project_id
        self.workspaces = tuple(Path(w).resolve(strict=True) for w in workspaces)
        self.events_dir = Path(events_dir)
        self.brain = Path(brain).resolve(strict=True)
        self.adapter = adapter
        self.bridge = bridge

    def _wait_correlated_stop(
        self,
        *,
        session: SessionRef,
        request_id: str,
        exact_prompt: str,
        submitted_ns: int,
        baseline_ids: frozenset[str],
        start_cursor,
        deadline: float,
    ):
        pending = PendingTurn(session, request_id, exact_prompt, submitted_ns, baseline_ids)
        cur = start_cursor
        observed = []
        while time.monotonic() < deadline:
            cur, msgs, _ = self.adapter.read_observations(session, cur)
            observed.extend(msgs)
            try:
                receipt_ok = self.bridge.reconcile(request_id) is not None
            except Exception:
                receipt_ok = False
            ev = correlated_stop(
                pending,
                tuple(observed),
                load_events(self.events_dir),
                owned=True,
                scope_verified=True,
                receipt_confirmed=receipt_ok,
            )
            if ev is not None:
                return ev, cur
            time.sleep(0.2)
        raise TimeoutError(f"correlated Stop unresolved for {request_id}; remaining frozen")

    def run(self, *, session_id: Optional[str] = None, per_turn_seconds: float = 110.0) -> dict:
        _check(not (self.run_dir / "binding.json").exists(), "fault run_dir already used")
        if session_id is None:
            rid = uuid.uuid4().hex
            title = f"P3 故障恢复 · Antigravity {self.run_dir.name[-6:]}"
            prompt = managed_prompt("P3 故障恢复会话初始化。请仅回复 INIT_OK，不调用任何工具，不修改文件。", rid)
            _write_json_new(self.run_dir / f"intent-create-{rid}.json", {"request_id": rid, "at_ns": time.time_ns()})
            creation = self.adapter.create(PROJECT, prompt, title=title, request_id=rid)
            _check(
                creation.session is not None and creation.receipt.outcome.value == "accepted",
                f"session create failed: {creation.receipt.outcome.value}",
            )
            session = creation.session
            deadline = time.monotonic() + per_turn_seconds
            while time.monotonic() < deadline:
                base = verify_antigravity_idle_baseline(
                    self.adapter,
                    self.bridge,
                    session,
                    project_id=self.project_id,
                    workspaces=self.workspaces,
                    events_dir=self.events_dir,
                )
                if base.verified_idle:
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError(f"new session failed to reach idle: {base.reasons}")
        else:
            title = f"P3 故障恢复 · Antigravity {self.run_dir.name[-6:]}"
            session = attach_antigravity(
                self.adapter,
                session_id,
                project_id=self.project_id,
                workspaces=self.workspaces,
            )
            base = verify_antigravity_idle_baseline(
                self.adapter,
                self.bridge,
                session,
                project_id=self.project_id,
                workspaces=self.workspaces,
                events_dir=self.events_dir,
            )
            _check(base.verified_idle, f"attached session not idle: {base.reasons}")

        _write_json_new(
            self.run_dir / "binding.json",
            {
                "project": PROJECT,
                "native_project_id": self.project_id,
                "session": asdict(session),
                "title": title,
                "created_ns": time.time_ns(),
            },
        )
        with closing(Coordination(self.db)) as c:
            c.configure(PROJECT, parallel=1, budget=4, delegates=0, hops=0)
            c.register(HOST, SessionRef("operator", "local", PROJECT, f"op-{self.run_dir.name}"), peers=[WORKER.worker])
            c.register(WORKER, session, peers=[])

        # Window 1: unknown (submitting -> os._exit(71) after native send before receipt commit)
        with closing(Coordination(self.db)) as c:
            c.seed(HOST, "unknown", WORKER.worker, "fault window unknown")
            rid_u = c.inspect(PROJECT, "unknown")["request_id"]
            msg_u = c.store.get(WORKER, "unknown")
        base_u = verify_antigravity_idle_baseline(
            self.adapter, self.bridge, session,
            project_id=self.project_id, workspaces=self.workspaces, events_dir=self.events_dir,
        )
        sub_ns_u = time.time_ns()
        proc_u = _inject_fault(
            db=self.db, brain=self.brain, bridge=self.bridge,
            native_id=session.native_id, task_id="unknown",
            deadline=time.monotonic() + per_turn_seconds,
        )
        with HostLock(self.db), closing(Coordination(self.db)) as c:
            _check(c.inspect(PROJECT, "unknown")["phase"] == "submitting", "expected submitting before restart")
            frozen_u = c.restart(PROJECT, prior_executor_fenced=True)
            _check(len(frozen_u) == 1 and frozen_u[0]["request_id"] == rid_u, "unknown not frozen")
            g_tmp = SessionGuard(self.adapter, session)
            g_tmp.activate(native_idle=True, history_reconciled=True)
            _check(c.claim(WORKER, g_tmp) is None, "frozen unknown must block new claim")
            stop_u, _ = self._wait_correlated_stop(
                session=session,
                request_id=rid_u,
                exact_prompt=result_handoff(msg_u, rid_u, PROBE_INSTRUCTION),
                submitted_ns=sub_ns_u,
                baseline_ids=base_u.baseline_event_ids,
                start_cursor=base_u.cursor,
                deadline=time.monotonic() + per_turn_seconds,
            )
            c.reconcile(
                WORKER,
                session,
                "unknown",
                rid_u,
                result="completed",
                evidence=f"bridge+stop:{stop_u.event_id}",
                authoritative=True,
                prior_executor_fenced=True,
            )
            win_u = {
                "window": "unknown",
                "process": proc_u,
                "request_id_sha256_12": hashlib.sha256(rid_u.encode()).hexdigest()[:12],
                "stop_event_id": stop_u.event_id,
                "recovered_phase": c.inspect(PROJECT, "unknown")["phase"],
            }
            _write_json_new(self.run_dir / "window_unknown.json", win_u)

        # Window 2: accepted + busy takeover (os._exit(72) after accepted & TAKEOVER_PENDING)
        with closing(Coordination(self.db)) as c:
            c.seed(HOST, "accepted", WORKER.worker, "fault window accepted")
            rid_a = c.inspect(PROJECT, "accepted")["request_id"]
            msg_a = c.store.get(WORKER, "accepted")
        base_a = verify_antigravity_idle_baseline(
            self.adapter, self.bridge, session,
            project_id=self.project_id, workspaces=self.workspaces, events_dir=self.events_dir,
        )
        sub_ns_a = time.time_ns()
        proc_a = _inject_fault(
            db=self.db, brain=self.brain, bridge=self.bridge,
            native_id=session.native_id, task_id="accepted",
            deadline=time.monotonic() + per_turn_seconds,
        )
        with HostLock(self.db), closing(Coordination(self.db)) as c:
            _check(c.inspect(PROJECT, "accepted")["phase"] == "busy", "expected busy before restart")
            _check(c._member(WORKER, session)["human"] == 1, "expected human=1 from takeover")
            frozen_a = c.restart(PROJECT, prior_executor_fenced=True)
            _check(len(frozen_a) == 1 and frozen_a[0]["request_id"] == rid_a, "accepted not frozen")
            g_a = SessionGuard(self.adapter, session)
            _check(g_a.request_takeover() == SessionState.HUMAN, "expected HUMAN guard")
            _check(c.claim(WORKER, g_a) is None, "unknown+human must block claim")
            try:
                c.release(WORKER, g_a, native_idle=True, history_reconciled=True)
                raise AssertionError("release must fail while task is unknown")
            except RuntimeError:
                pass
            stop_a, _ = self._wait_correlated_stop(
                session=session,
                request_id=rid_a,
                exact_prompt=result_handoff(msg_a, rid_a, PROBE_INSTRUCTION),
                submitted_ns=sub_ns_a,
                baseline_ids=base_a.baseline_event_ids,
                start_cursor=base_a.cursor,
                deadline=time.monotonic() + per_turn_seconds,
            )
            c.reconcile(
                WORKER,
                session,
                "accepted",
                rid_a,
                result="completed",
                evidence=f"bridge+stop:{stop_a.event_id}",
                authoritative=True,
                prior_executor_fenced=True,
            )
            _check(c._member(WORKER, session)["human"] == 1, "reconcile must preserve human=1")
            # Release cleanly so Window 3 (pending) can claim without extra model turns.
            c.release(WORKER, g_a, native_idle=True, history_reconciled=True)
            win_a = {
                "window": "accepted",
                "process": proc_a,
                "request_id_sha256_12": hashlib.sha256(rid_a.encode()).hexdigest()[:12],
                "stop_event_id": stop_a.event_id,
                "human_preserved_during_reconcile": True,
                "recovered_phase": c.inspect(PROJECT, "accepted")["phase"],
            }
            _write_json_new(self.run_dir / "window_accepted.json", win_a)

        # Window 3: pending (leased -> os._exit(70) before submit, zero native side effect)
        with closing(Coordination(self.db)) as c:
            c.seed(HOST, "pending", WORKER.worker, "fault window pending")
            rid_p = c.inspect(PROJECT, "pending")["request_id"]
        base_p = verify_antigravity_idle_baseline(
            self.adapter, self.bridge, session,
            project_id=self.project_id, workspaces=self.workspaces, events_dir=self.events_dir,
        )
        proc_p = _inject_fault(
            db=self.db, brain=self.brain, bridge=self.bridge,
            native_id=session.native_id, task_id="pending",
            deadline=time.monotonic() + per_turn_seconds,
        )
        with HostLock(self.db), closing(Coordination(self.db)) as c:
            _check(c.inspect(PROJECT, "pending")["phase"] == "leased", "expected leased before restart")
            frozen_p = c.restart(PROJECT, prior_executor_fenced=True)
            _check(not frozen_p and c.inspect(PROJECT, "pending")["phase"] == "pending", "pending not restored")
            _check(not any(a.request_id == rid_p for a in c.dispatcher.attempts(PROJECT)), "unexpected attempt")
            _check(self.bridge.inspect_request(rid_p)["state"] == "unknown_request", "unexpected bridge intent")
            cur_after, msgs_after, _ = self.adapter.read_observations(session, base_p.cursor)
            _check(cur_after == base_p.cursor and not msgs_after, "unexpected transcript activity on pending")
            win_p = {
                "window": "pending",
                "process": proc_p,
                "request_id_sha256_12": hashlib.sha256(rid_p.encode()).hexdigest()[:12],
                "bridge_state": "unknown_request",
                "recovered_phase": c.inspect(PROJECT, "pending")["phase"],
            }
            _write_json_new(self.run_dir / "window_pending.json", win_p)

        return {"status": "PASS", "windows": {"unknown": win_u, "accepted": win_a, "pending": win_p}}

    def audit(self) -> dict:
        """Read-only verification of all 3 fault windows and SQLite integrity."""
        _check(self.db.is_file() and not self.db.is_symlink(), "missing fault database")
        binding = _read_json(self.run_dir / "binding.json")
        session = self.adapter.register(binding["session"]["native_id"])
        _check(session == SessionRef(**binding["session"]), "bound session mismatch")
        wu = _read_json(self.run_dir / "window_unknown.json")
        wa = _read_json(self.run_dir / "window_accepted.json")
        wp = _read_json(self.run_dir / "window_pending.json")

        with closing(sqlite3.connect(self.db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            _check(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "sqlite integrity failed")
            _check(not db.execute("PRAGMA foreign_key_check").fetchall(), "sqlite fk failed")
            tasks = {
                r["message_id"]: dict(r)
                for r in db.execute("SELECT * FROM coord_tasks WHERE project=?", (PROJECT,))
            }
            _check(tasks["unknown"]["phase"] == "completed", "unknown not completed")
            _check(tasks["accepted"]["phase"] == "completed", "accepted not completed")
            _check(tasks["pending"]["phase"] == "pending", "pending not pending")
            attempts = db.execute("SELECT * FROM dispatch_attempts WHERE project=?", (PROJECT,)).fetchall()
            _check(len(attempts) == 2, f"expected 2 dispatch attempts, got {len(attempts)}")
            _check(wu["recovered_phase"] == "completed" and wa["recovered_phase"] == "completed" and wp["recovered_phase"] == "pending", "window evidence mismatch")
        return {
            "status": "PASS",
            "native_id_sha256_12": hashlib.sha256(session.native_id.encode()).hexdigest()[:12],
            "windows": {
                "unknown": wu["request_id_sha256_12"],
                "accepted": wa["request_id_sha256_12"],
                "pending": wp["request_id_sha256_12"],
            },
            "attempts": len(attempts),
        }


def _default_runner(run_dir: Path) -> AntigravityFaultRecoveryRunner:
    home = Path.home() / ".gemini/antigravity"
    info = _read_json(LOCAL / "ag-bridge-install.json")
    _check(info["workspace"] == str(ROOT) and info["sidecar"] == "multi-harness-project-bridge", "unexpected bridge")
    bridge = FileBridge(home / "sidecar_data" / info["sidecar"] / "data", timeout=20.0)
    brain = home / "brain"
    adapter = AntigravityAdapter("local", PROJECT, brain, bridge)
    return AntigravityFaultRecoveryRunner(
        run_dir,
        project_id=info["project_id"],
        workspaces=[ROOT],
        events_dir=LOCAL / "ag-stop-events",
        brain=brain,
        adapter=adapter,
        bridge=bridge,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Antigravity C06 3-window fault recovery runner")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="Run 3-window fault recovery on a dedicated session")
    p_run.add_argument("--run-dir", required=True, type=Path)
    p_run.add_argument("--session-id", default=None)
    p_aud = sub.add_parser("audit", help="Read-only audit of a fault recovery run")
    p_aud.add_argument("--run-dir", required=True, type=Path)

    args = parser.parse_args()
    os.umask(0o077)
    runner = _default_runner(args.run_dir)
    if args.cmd == "run":
        print(json.dumps(runner.run(session_id=args.session_id), ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "audit":
        print(json.dumps(runner.audit(), ensure_ascii=False, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
