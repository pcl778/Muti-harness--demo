"""Trusted local operator for isolated Antigravity HT-01..HT-05 closeout acceptance."""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import time
from typing import Iterable, Optional
import uuid

from .adapter import SessionRef
from .ag_completion import (
    AntigravityLaneObserver,
    ManualTurnEvidence,
    build_antigravity_lane,
    correlate_mcp_evidence,
    managed_prompt,
    manual_takeover_prompt,
    release_antigravity_takeover,
    verify_antigravity_idle_baseline,
    verify_manual_takeover_turn,
)
from .antigravity import AntigravityAdapter, FileBridge, TranscriptCursor
from .coordination import Coordination
from .message_store import Principal
from .runtime import HostLock, Runtime
from .session_guard import SessionGuard, SessionState
from .stop_hook import load_events

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / ".local"
PROJECT = "Multi-Harness"
SERVER = "mh_closeout_mailbox"
TOOLS = ("list_workers", "get_message", "send_message")
HOST = Principal(PROJECT, "host")
WORKER = Principal(PROJECT, "antigravity")
RESUME_INSTRUCTION = (
    "New closeout HT-05 check. Use only mh_closeout_mailbox. Call get_message once "
    "with the exact message_id and delivery_token from this notification, then reply "
    "with OK only. Do not call any other tools or modify files."
)


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json_new(path: Path, data: dict) -> None:
    if path.exists() or path.is_symlink():
        raise FileExistsError(f"refusing to overwrite existing evidence file: {path.name}")
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())


def _write_json_atomic(path: Path, data: dict) -> None:
    if path.is_symlink():
        raise PermissionError("refusing to write symlink")
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _check(condition: bool, reason: str) -> None:
    if not condition:
        raise RuntimeError(reason)


def _validate_run_dir(run_dir: Path) -> Path:
    resolved = run_dir.resolve(strict=False)
    for forbidden in (LOCAL / "p3-delivery", LOCAL / "mcp-human-acceptance"):
        if resolved == forbidden.resolve(strict=False) or forbidden.resolve(strict=False) in resolved.parents:
            raise PermissionError("refusing to touch legacy acceptance or delivery directory")
    if run_dir.is_symlink():
        raise PermissionError("run_dir cannot be a symlink")
    return resolved


def _cursor_to_dict(cursor: TranscriptCursor) -> dict:
    return {
        "session": asdict(cursor.session),
        "device": cursor.device,
        "inode": cursor.inode,
        "offset": cursor.offset,
        "anchor": cursor.anchor,
    }


def _cursor_from_dict(data: dict) -> TranscriptCursor:
    s = data["session"]
    session = SessionRef(s["harness"], s["runner"], s["project"], s["native_id"])
    return TranscriptCursor(
        session=session,
        device=int(data["device"]),
        inode=int(data["inode"]),
        offset=int(data["offset"]),
        anchor=str(data["anchor"]),
    )


class AntigravityCloseoutOperator:
    """Bounded HT-01..HT-05 closeout operator for a dedicated Antigravity session."""

    def __init__(
        self,
        run_dir: Path,
        *,
        project_id: str,
        workspaces: Iterable[Path],
        events_dir: Path,
        adapter: AntigravityAdapter,
        bridge,
    ):
        self.run_dir = _validate_run_dir(run_dir)
        self.run_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = self.run_dir / "runtime.sqlite"
        self.project_id = project_id
        self.workspaces = tuple(Path(w).resolve(strict=True) for w in workspaces)
        self.events_dir = Path(events_dir)
        self.adapter = adapter
        self.bridge = bridge

    def _manifest(self, session: SessionRef) -> dict:
        return {
            "database": str(self.db),
            "project": PROJECT,
            "worker": WORKER.worker,
            "harness": session.harness,
            "runner": session.runner,
            "native_id": session.native_id,
        }

    def initialize_session(
        self,
        *,
        session_id: Optional[str] = None,
        create_title: Optional[str] = None,
        init_prompt: str = "P3 人工接管验收会话初始化。请仅回复 INIT_OK，不调用任何工具，不修改文件。",
    ) -> SessionRef:
        """Create or bind one dedicated Antigravity session and persist manifest."""
        binding_path = self.run_dir / "binding.json"
        _check(not binding_path.exists(), "closeout run directory already bound")
        if session_id is None:
            title = create_title or f"P3 人工接管验收 · Antigravity {self.run_dir.name[-6:]}"
            rid = uuid.uuid4().hex
            managed_init = managed_prompt(init_prompt, rid)
            _write_json_new(
                self.run_dir / f"intent-create-{rid}.json",
                {"request_id": rid, "title": title, "at_ns": time.time_ns()},
            )
            creation = self.adapter.create(PROJECT, managed_init, title=title, request_id=rid)
            _check(creation.session is not None and creation.receipt.outcome.value == "accepted",
                   f"session creation not accepted: {creation.receipt.outcome.value}")
            session = creation.session
            # Wait briefly for initial reply & Stop if running against live Sidecar.
            deadline = time.monotonic() + 110.0
            while time.monotonic() < deadline:
                baseline = verify_antigravity_idle_baseline(
                    self.adapter,
                    self.bridge,
                    session,
                    project_id=self.project_id,
                    workspaces=self.workspaces,
                    events_dir=self.events_dir,
                )
                if baseline.verified_idle:
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError(f"new session did not reach verified idle: {baseline.reasons}")
        else:
            title = create_title or f"P3 人工接管验收 · Antigravity {self.run_dir.name[-6:]}"
            session = self.adapter.register(session_id)
            baseline = verify_antigravity_idle_baseline(
                self.adapter,
                self.bridge,
                session,
                project_id=self.project_id,
                workspaces=self.workspaces,
                events_dir=self.events_dir,
            )
            _check(baseline.verified_idle, f"session not verified idle: {baseline.reasons}")

        _write_json_new(self.run_dir / "antigravity.json", self._manifest(session))
        _write_json_new(
            binding_path,
            {
                "project": PROJECT,
                "native_project_id": self.project_id,
                "session": asdict(session),
                "title": title,
                "created_ns": time.time_ns(),
            },
        )
        with closing(Coordination(self.db)) as c:
            c.configure(PROJECT, parallel=1, budget=4, delegates=0, hops=2)
            op_session = SessionRef("operator", "local", PROJECT, f"op-{self.run_dir.name}")
            c.register(HOST, op_session, peers=[WORKER.worker])
            c.register(WORKER, session, peers=[])
        return session

    def prepare_takeover(
        self,
        *,
        queued_task_id: str = "ht02-takeover-msg",
        queued_body: str = "HT-02 takeover queue verification message; reply OK via mh_closeout_mailbox.",
        queue_origin: str = "test_host_queue_check_only",
        poll_seconds: float = 0.05,
        observe_cycles: int = 3,
        challenge: Optional[str] = None,
    ) -> dict:
        """Execute HT-01 + HT-02 and emit READY_TO_TAKEOVER only when all checks pass."""
        _check(observe_cycles >= 2, "HT-02 requires at least 2 scheduler check cycles")
        _check(queue_origin in ("test_host_queue_check_only", "authorized_peer_mcp"), "invalid queue_origin")
        binding = _read_json(self.run_dir / "binding.json")
        s_raw = binding["session"]
        session = self.adapter.register(s_raw["native_id"])
        _check(session == SessionRef(**s_raw), "bound session mismatch")

        with HostLock(self.db) as lock, closing(Coordination(self.db)) as c:
            c.discover(WORKER, session)
            baseline = verify_antigravity_idle_baseline(
                self.adapter,
                self.bridge,
                session,
                project_id=self.project_id,
                workspaces=self.workspaces,
                events_dir=self.events_dir,
                coordination=c,
                principal=WORKER,
            )
            _check(baseline.verified_idle, f"BLOCKED: session not idle before HT-01: {baseline.reasons}")

            guard = SessionGuard(self.adapter, session)
            guard.activate(native_idle=True, history_reconciled=True)
            state = c.takeover(WORKER, guard)
            _check(state == SessionState.HUMAN, f"expected HUMAN state, got {state.value}")
            member = c._member(WORKER, session)
            _check(member["human"] == 1, "human=1 not persisted")

            takeover_at_ns = time.time_ns()
            chal = challenge or secrets.token_hex(6)
            expected_prompt = manual_takeover_prompt(chal)

            # HT-02: enqueue one test message (kind='message') while human=1 and verify
            # >=2 scheduler cycles produce 0 dispatches.
            c._enqueue(HOST, None, None, queued_task_id, WORKER.worker, "message", queued_body)
            attempts_before = len(c.dispatcher.attempts(PROJECT))

            lane, _ = build_antigravity_lane(
                WORKER,
                guard,
                adapter=self.adapter,
                bridge=self.bridge,
                project_id=self.project_id,
                workspaces=self.workspaces,
                events_dir=self.events_dir,
                database=self.db,
                mailbox_instruction=RESUME_INSTRUCTION,
            )
            rt = Runtime(
                self.db,
                (lane,),
                parallel=1,
                poll_seconds=poll_seconds,
                lease_seconds=150,
                task_seconds=110,
            )
            dispatched = rt.run(max_seconds=max(0.08, poll_seconds * (observe_cycles + 1)), held_lock=lock)
            _check(dispatched == 0, f"unexpected dispatch during takeover: {dispatched}")

            attempts_after = len(c.dispatcher.attempts(PROJECT))
            _check(attempts_after == attempts_before, "dispatch_attempts increased during takeover")
            task_row = c.inspect(PROJECT, queued_task_id)
            _check(task_row["phase"] == "pending", f"queued message phase changed to {task_row['phase']}")
            after_cursor, after_msgs, _ = self.adapter.read_observations(session, baseline.cursor)
            _check(after_cursor == baseline.cursor and not after_msgs, "unexpected native activity during HT-02")

            payload = {
                "status": "READY_TO_TAKEOVER",
                "title": binding["title"],
                "project": PROJECT,
                "worker": WORKER.worker,
                "native_id_sha256_12": hashlib.sha256(session.native_id.encode("utf-8")).hexdigest()[:12],
                "human": member["human"],
                "verified_idle": True,
                "outstanding_requests": 0,
                "challenge": chal,
                "exact_user_input": expected_prompt,
                "takeover_at_ns": takeover_at_ns,
                "start_cursor": _cursor_to_dict(baseline.cursor),
                "baseline_event_ids": sorted(baseline.baseline_event_ids),
                "ht02": {
                    "queued_task_id": queued_task_id,
                    "queue_origin": queue_origin,
                    "phase": task_row["phase"],
                    "observe_cycles": observe_cycles,
                    "dispatch_delta": attempts_after - attempts_before,
                },
            }
            _write_json_atomic(self.run_dir / "ready_to_takeover.json", payload)
            return payload

    def verify_and_resume(
        self,
        *,
        confirm_human_release: bool = False,
        poll_seconds: float = 0.05,
        task_seconds: float = 110.0,
        max_seconds: float = 120.0,
        require_mcp_server: Optional[str] = None,
    ) -> dict:
        """Execute HT-04 (verify manual turn & release) and HT-05 (resume pending task once)."""
        _check(confirm_human_release is True, "explicit human release confirmation required")
        ready = _read_json(self.run_dir / "ready_to_takeover.json")
        _check(ready.get("status") == "READY_TO_TAKEOVER", "READY_TO_TAKEOVER state not established")
        binding = _read_json(self.run_dir / "binding.json")
        session = self.adapter.register(binding["session"]["native_id"])
        start_cursor = _cursor_from_dict(ready["start_cursor"])
        baseline_ids = frozenset(ready["baseline_event_ids"])
        challenge = ready["challenge"]
        queued_task_id = ready["ht02"]["queued_task_id"]

        verification: ManualTurnEvidence = verify_manual_takeover_turn(
            self.adapter,
            session,
            project_id=self.project_id,
            workspaces=self.workspaces,
            start_cursor=start_cursor,
            baseline_event_ids=baseline_ids,
            takeover_at_ns=int(ready["takeover_at_ns"]),
            challenge=challenge,
            events_dir=self.events_dir,
        )
        _check(verification.verified, f"HT-04 manual turn verification failed: {verification.reasons}")

        with HostLock(self.db) as lock, closing(Coordination(self.db)) as c:
            guard = SessionGuard(self.adapter, session)
            _check(guard.request_takeover() == SessionState.HUMAN, "expected HUMAN guard state")

            lane, observer = build_antigravity_lane(
                WORKER,
                guard,
                adapter=self.adapter,
                bridge=self.bridge,
                project_id=self.project_id,
                workspaces=self.workspaces,
                events_dir=self.events_dir,
                database=self.db,
                mailbox_instruction=RESUME_INSTRUCTION,
            )

            release_antigravity_takeover(
                c,
                WORKER,
                guard,
                adapter=self.adapter,
                project_id=self.project_id,
                workspaces=self.workspaces,
                verification=verification,
                observer=observer,
                human_confirmed_release=confirm_human_release,
            )
            _check(c._member(WORKER, session)["human"] == 0, "human flag not cleared after release")

            release_record = {
                "verified_manual_turn": True,
                "challenge": challenge,
                "stop_event_id": verification.stop_event_id,
                "input_sha256": verification.input_sha256,
                "tool_call_count": verification.tool_call_count,
                "end_cursor": _cursor_to_dict(verification.end_cursor),
                "human_after_release": c._member(WORKER, session)["human"],
                "released_at_ns": time.time_ns(),
            }
            _write_json_new(self.run_dir / "release_evidence.json", release_record)

            # HT-05: resume pending message exactly once on the same session.
            rt = Runtime(
                self.db,
                (lane,),
                parallel=1,
                poll_seconds=poll_seconds,
                lease_seconds=150,
                task_seconds=task_seconds,
            )
            completed = rt.run(max_seconds=max_seconds, drain=True, held_lock=lock)
            _check(completed == 1, f"expected 1 resumed terminal turn, got {completed}")
            task_row = c.inspect(PROJECT, queued_task_id)
            _check(task_row["phase"] == "completed", f"resumed task phase is {task_row['phase']}")
            rid = task_row["request_id"]
            attempt = dict(
                c.db.execute(
                    "SELECT * FROM dispatch_attempts WHERE project=? AND request_id=?",
                    (PROJECT, rid),
                ).fetchone()
            )
            _check(attempt["state"] == "accepted" and attempt["message_id"] == queued_task_id,
                   "dispatch attempt mismatch")
            attempts_for_msg = c.db.execute(
                "SELECT count(*) FROM dispatch_attempts WHERE project=? AND message_id=?",
                (PROJECT, queued_task_id),
            ).fetchone()[0]
            _check(attempts_for_msg == 1, f"duplicate dispatch attempts: {attempts_for_msg}")

            mcp_corr = None
            if require_mcp_server is not None:
                corr = correlate_mcp_evidence(
                    server_name=require_mcp_server,
                    operation="read",
                    session=session,
                    request_id=rid,
                    message_id=queued_task_id,
                    tool_calls=observer.last_turn_tool_calls,
                    mailbox_events=c.mailbox_events(PROJECT, queued_task_id),
                    dispatch_attempt=attempt,
                    stop_evidence=observer.last_stop,
                )
                _check(corr.verified, f"HT-05 MCP correlation failed: {corr.reasons}")
                mcp_corr = {
                    "verified": corr.verified,
                    "native_tool_name": corr.native_tool_name,
                    "body_sha256": corr.body_sha256,
                    "stop_event_id": corr.stop_event_id,
                }

            resume_record = {
                "task_id": queued_task_id,
                "request_id": rid,
                "phase": task_row["phase"],
                "attempts_for_message": attempts_for_msg,
                "stop_event_id": observer.last_stop.event_id if observer.last_stop else None,
                "mcp_correlation": mcp_corr,
                "completed_at_ns": time.time_ns(),
            }
            _write_json_new(self.run_dir / "resume_evidence.json", resume_record)
            return {"release": release_record, "resume": resume_record}

    def audit(self) -> dict:
        """Read-only verification of DB integrity, takeover state, and resume evidence."""
        _check(self.db.is_file() and not self.db.is_symlink(), "missing closeout database")
        binding = _read_json(self.run_dir / "binding.json")
        ready = _read_json(self.run_dir / "ready_to_takeover.json")
        _check(ready.get("status") == "READY_TO_TAKEOVER", "missing READY_TO_TAKEOVER record")
        session = self.adapter.register(binding["session"]["native_id"])
        _check(session == SessionRef(**binding["session"]), "bound session mismatch")
        queued_task_id = ready["ht02"]["queued_task_id"]

        with closing(sqlite3.connect(self.db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            _check(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "sqlite integrity failed")
            _check(not db.execute("PRAGMA foreign_key_check").fetchall(), "sqlite foreign key check failed")
            member = db.execute(
                "SELECT * FROM coord_members WHERE project=? AND worker=?",
                (PROJECT, WORKER.worker),
            ).fetchone()
            _check(member is not None and member["native_id"] == session.native_id, "member mismatch")
            task = db.execute(
                "SELECT * FROM coord_tasks WHERE project=? AND message_id=?",
                (PROJECT, queued_task_id),
            ).fetchone()
            _check(task is not None, "queued closeout task missing")
            attempts = db.execute(
                "SELECT * FROM dispatch_attempts WHERE project=? AND message_id=?",
                (PROJECT, queued_task_id),
            ).fetchall()

            release_path = self.run_dir / "release_evidence.json"
            resume_path = self.run_dir / "resume_evidence.json"
            if member["human"] == 1:
                _check(task["phase"] == "pending" and len(attempts) == 0,
                       "unexpected dispatch while human=1")
                _check(not release_path.exists() and not resume_path.exists(),
                       "unexpected release/resume artifacts while human=1")
                return {
                    "status": "TAKEOVER_ACTIVE",
                    "human": 1,
                    "task_phase": task["phase"],
                    "attempts": len(attempts),
                }

            _check(release_path.is_file() and resume_path.is_file(),
                   "release=0 without release/resume evidence")
            rel = _read_json(release_path)
            res = _read_json(resume_path)
            _check(rel.get("verified_manual_turn") is True and rel.get("human_after_release") == 0,
                   "invalid release evidence")
            _check(task["phase"] == "completed" and len(attempts) == 1
                   and attempts[0]["state"] == "accepted" and res.get("request_id") == task["request_id"],
                   "invalid resume evidence")
            return {
                "status": "PASS",
                "human": 0,
                "task_phase": task["phase"],
                "attempts": len(attempts),
                "request_id_sha256_12": hashlib.sha256(task["request_id"].encode("utf-8")).hexdigest()[:12],
            }


def _default_operator(run_dir: Path) -> AntigravityCloseoutOperator:
    home = Path.home() / ".gemini/antigravity"
    info = _read_json(LOCAL / "ag-bridge-install.json")
    _check(info["workspace"] == str(ROOT) and info["sidecar"] == "multi-harness-project-bridge",
           "unexpected Antigravity bridge installation")
    bridge = FileBridge(home / "sidecar_data" / info["sidecar"] / "data", timeout=20.0)
    adapter = AntigravityAdapter("local", PROJECT, home / "brain", bridge)
    return AntigravityCloseoutOperator(
        run_dir,
        project_id=info["project_id"],
        workspaces=[ROOT],
        events_dir=LOCAL / "ag-stop-events",
        adapter=adapter,
        bridge=bridge,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Antigravity closeout HT-01..HT-05 operator")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_prep = sub.add_parser("prepare", help="Run HT-01 and HT-02 and emit READY_TO_TAKEOVER")
    p_prep.add_argument("--run-dir", required=True, type=Path)
    p_prep.add_argument("--session-id", default=None)
    p_prep.add_argument("--create-session", action="store_true")
    p_prep.add_argument("--title", default=None)
    p_prep.add_argument("--poll-seconds", type=float, default=0.5)

    p_res = sub.add_parser("verify-and-resume", help="Run HT-04 and HT-05 after user releases")
    p_res.add_argument("--run-dir", required=True, type=Path)
    p_res.add_argument("--confirm-human-release", action="store_true")
    p_res.add_argument("--require-mcp-server", default=SERVER)

    p_aud = sub.add_parser("audit", help="Read-only audit of an isolated Antigravity closeout run")
    p_aud.add_argument("--run-dir", required=True, type=Path)

    args = parser.parse_args()
    os.umask(0o077)
    op = _default_operator(args.run_dir)
    if args.cmd == "prepare":
        if not (args.run_dir / "binding.json").exists():
            _check(args.create_session or args.session_id,
                   "specify --create-session or --session-id for unbound run_dir")
            op.initialize_session(session_id=args.session_id, create_title=args.title)
        res = op.prepare_takeover(poll_seconds=args.poll_seconds)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "verify-and-resume":
        res = op.verify_and_resume(
            confirm_human_release=args.confirm_human_release,
            require_mcp_server=args.require_mcp_server,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "audit":
        res = op.audit()
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
