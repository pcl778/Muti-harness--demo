"""P4.4 bounded local deterministic team service (A10): runs detached from web control plane."""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
from threading import Event
import time
import unittest
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Tuple

from ..adapter import Outcome, Receipt, SessionRef
from ..admission import encode, require
from ..message_store import Principal
from ..permission_boundary import NativePermissionProfile, PermissionScope
from ..registry import AdapterRegistry, Scope
from ..runtime import HostLock
from ..session_guard import SessionGuard, TerminalEvidence
from ..team_workspace import RoleSpec
from .orchestrator import (
    BudgetPolicy,
    GoalPlan,
    LocalApproach,
    TaskSpec,
    TeamOrchestrator,
    goal_fingerprint,
)


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    data = (json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    with tmp.open("wb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)


def control_path(db_path: Path) -> Path:
    p = Path(db_path)
    return p.with_name(p.name + ".service-control.json")


def status_path(db_path: Path) -> Path:
    p = Path(db_path)
    return p.with_name(p.name + ".service-status.json")


def write_control(db_path: Path, action: str, *, actor: str, reason: str = "") -> Path:
    if action not in ("pause", "stop", "resume"):
        raise ValueError(f"invalid service control action: {action}")
    if type(actor) is not str or not actor.strip():
        raise ValueError("actor required")
    target = control_path(db_path)
    _atomic_write_json(
        target,
        {
            "action": action,
            "actor": actor.strip(),
            "reason": reason.strip(),
            "at_ns": time.time_ns(),
        },
    )
    return target


def read_control(db_path: Path) -> Optional[Dict[str, Any]]:
    path = control_path(db_path)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def read_status(db_path: Path) -> Optional[Dict[str, Any]]:
    path = status_path(db_path)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


@dataclass(frozen=True)
class ServiceCheckpoint:
    project: str
    approval: str
    state: str
    waves: int
    turns_dispatched: int
    budget_usage: Dict[str, Any]
    task_states: Dict[str, Dict[str, Any]]
    reason: str
    at_ns: int


class LocalTeamService:
    """Bounded local service that continues authorized orchestration without external web connectivity."""

    def __init__(
        self,
        db_path: Path,
        *,
        project: str,
        approval: str,
        registry: AdapterRegistry,
        observe_profile: Callable[[Any, SessionRef], NativePermissionProfile],
        guards: Mapping[str, SessionGuard],
        prepare_factory: Callable[[str, SessionGuard, Dict[str, Any]], Callable[[Any], Any]],
        mailbox_instructions: Optional[Mapping[str, str]] = None,
    ):
        self.db_path = Path(db_path).resolve(strict=True)
        self.project = project
        self.approval = approval
        self.registry = registry
        self.observe_profile = observe_profile
        self.guards = dict(guards)
        self.prepare_factory = prepare_factory
        self.mailbox_instructions = dict(mailbox_instructions) if mailbox_instructions is not None else None
        self._stop_event = Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    def _write_status(
        self,
        orch: TeamOrchestrator,
        *,
        state: str,
        waves: int,
        turns_dispatched: int,
        reason: str,
    ) -> ServiceCheckpoint:
        usage = orch.budget_usage()
        tasks = orch.all_task_states()
        now = time.time_ns()
        payload = {
            "project": self.project,
            "approval": self.approval,
            "pid": os.getpid(),
            "state": state,
            "waves": waves,
            "turns_dispatched": turns_dispatched,
            "budget_usage": usage,
            "unverifiable_metrics": usage["unverifiable_metrics"],
            "tasks": {
                tid: {
                    "dispatch_state": r["dispatch_state"],
                    "exec_state": r["exec_state"],
                    "acceptance_state": r["acceptance_state"],
                    "active_worker": r["active_worker"],
                    "active_epoch": r["active_epoch"],
                    "attempt_index": r["attempt_index"],
                }
                for tid, r in tasks.items()
            },
            "reason": reason,
            "updated_ns": now,
        }
        _atomic_write_json(status_path(self.db_path), payload)
        return ServiceCheckpoint(
            project=self.project,
            approval=self.approval,
            state=state,
            waves=waves,
            turns_dispatched=turns_dispatched,
            budget_usage=usage,
            task_states=tasks,
            reason=reason,
            at_ns=now,
        )

    def run(
        self,
        *,
        max_seconds: float,
        recover_fenced_host: bool = False,
        poll_seconds: float = 0.05,
        lease_seconds: int = 60,
        task_seconds: int = 45,
        on_task_completed: Optional[Callable[[TeamOrchestrator, str, Dict[str, Any]], None]] = None,
        auto_substitute_failed: bool = True,
    ) -> ServiceCheckpoint:
        require(
            type(max_seconds) in (int, float) and 0 < max_seconds <= 86400,
            "bounded run window required (0 < max_seconds <= 86400)",
        )
        end_mono = time.monotonic() + max_seconds
        waves = 0
        turns_dispatched = 0

        with HostLock(self.db_path) as lock, closing(
            TeamOrchestrator.restore(
                self.db_path,
                project=self.project,
                approval=self.approval,
                registry=self.registry,
                observe_profile=self.observe_profile,
            )
        ) as orch:
            deadline_rem = (orch.plan.budget.deadline_ns - time.time_ns()) / 1e9
            end_mono = min(end_mono, time.monotonic() + deadline_rem)
            if time.monotonic() >= end_mono:
                return self._write_status(
                    orch,
                    state="deadline_expired",
                    waves=0,
                    turns_dispatched=0,
                    reason="plan deadline expired",
                )
            if recover_fenced_host:
                orch.cleanup_aborted_reservations(prior_executor_fenced=True)
                orch.coord.restart(self.project, prior_executor_fenced=True)
                orch._sync_from_coord()

            while True:
                ctrl = read_control(self.db_path)
                if self._stop_event.is_set() or (ctrl and ctrl.get("action") == "stop"):
                    return self._write_status(
                        orch,
                        state="stopped",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason=(ctrl or {}).get("reason", "operator stop requested"),
                    )
                if ctrl and ctrl.get("action") == "pause":
                    return self._write_status(
                        orch,
                        state="paused",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason=ctrl.get("reason", "operator pause requested"),
                    )
                if time.monotonic() >= end_mono:
                    return self._write_status(
                        orch,
                        state="window_elapsed",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="bounded max_seconds reached",
                    )

                orch.coord.expire(self.project)
                orch._sync_from_coord()
                tasks = orch.all_task_states()

                if any(
                    r["exec_state"] == "unknown" or r["dispatch_state"] == "frozen"
                    for r in tasks.values()
                ):
                    return self._write_status(
                        orch,
                        state="blocked_unknown",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="unknown native outcome requires reconciliation; no replay",
                    )

                if all(r["acceptance_state"] == "approved" for r in tasks.values()):
                    return self._write_status(
                        orch,
                        state="completed",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="all tasks completed and accepted",
                    )

                def _should_halt() -> bool:
                    if self._stop_event.is_set() or time.monotonic() >= end_mono:
                        return True
                    if time.time_ns() >= orch.plan.budget.deadline_ns:
                        return True
                    c_now = read_control(self.db_path)
                    return bool(c_now and c_now.get("action") in ("pause", "stop"))

                rem = end_mono - time.monotonic()
                if rem <= 0:
                    return self._write_status(
                        orch,
                        state="window_elapsed",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="bounded max_seconds reached",
                    )
                eff_task_seconds = min(task_seconds, max(1, int(rem) + 1)) if lease_seconds > 1 else task_seconds
                if eff_task_seconds >= lease_seconds:
                    eff_task_seconds = max(0.05, lease_seconds - 0.5)
                dispatched = orch.run_wave(
                    self.guards,
                    self.prepare_factory,
                    max_seconds=min(rem, task_seconds + 5),
                    poll_seconds=poll_seconds,
                    lease_seconds=lease_seconds,
                    task_seconds=eff_task_seconds,
                    held_lock=lock,
                    should_stop=_should_halt,
                    mailbox_instructions=self.mailbox_instructions,
                    single_wave=True,
                )
                waves += 1
                turns_dispatched += dispatched

                orch._sync_from_coord()
                tasks = orch.all_task_states()
                progressed = dispatched > 0

                if on_task_completed is not None:
                    for tid, row in tasks.items():
                        if row["exec_state"] == "completed" and row["acceptance_state"] == "not_run":
                            on_task_completed(orch, tid, row)
                            progressed = True

                ctrl_after = read_control(self.db_path)
                if self._stop_event.is_set() or (ctrl_after and ctrl_after.get("action") == "stop"):
                    return self._write_status(
                        orch,
                        state="stopped",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason=(ctrl_after or {}).get("reason", "operator stop requested"),
                    )
                if ctrl_after and ctrl_after.get("action") == "pause":
                    return self._write_status(
                        orch,
                        state="paused",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason=ctrl_after.get("reason", "operator pause requested"),
                    )

                if auto_substitute_failed:
                    orch._sync_from_coord()
                    tasks = orch.all_task_states()
                    for tid, row in tasks.items():
                        if (
                            row["exec_state"] == "failed"
                            or row["acceptance_state"] in ("changes_requested", "blocked")
                        ):
                            spec = orch._task_spec(tid)
                            usage = orch.budget_usage()
                            if (
                                row["attempt_index"] < spec.max_attempts
                                and row["approach_index"] + 1 < len(spec.approaches)
                                and usage["substitutions_used"] < usage["max_substitutions"]
                                and usage["turns_used"] < usage["max_turns"]
                            ):
                                orch.substitute_local_approach(
                                    tid,
                                    actor="local_service",
                                    failure_reason="automated local fallback after failure/rejection",
                                )
                                progressed = True

                # If dependencies were just satisfied or a fallback just became ready, continue immediately.
                orch._sync_from_coord()
                tasks = orch.all_task_states()
                if all(r["acceptance_state"] == "approved" for r in tasks.values()):
                    return self._write_status(
                        orch,
                        state="completed",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="all tasks completed and accepted",
                    )
                usage_now = orch.budget_usage()
                if usage_now["turns_used"] < usage_now["max_turns"] and any(
                    (
                        r["dispatch_state"] == "ready"
                        and r["kind"] == "root"
                        and r["exec_state"] == "not_started"
                        and r["active_coord_msg_id"] is None
                        and orch._dependencies_satisfied(orch._task_spec(tid))
                    )
                    for tid, r in tasks.items()
                ):
                    progressed = True

                if not progressed:
                    usage = orch.budget_usage()
                    if usage["turns_used"] >= usage["max_turns"]:
                        return self._write_status(
                            orch,
                            state="budget_exhausted",
                            waves=waves,
                            turns_dispatched=turns_dispatched,
                            reason="turn budget exhausted",
                        )
                    return self._write_status(
                        orch,
                        state="idle_blocked",
                        waves=waves,
                        turns_dispatched=turns_dispatched,
                        reason="no further tasks can be dispatched under current constraints",
                    )


def build_live_window_proposal(
    *,
    project: str,
    goal_summary: str,
    sessions: int = 2,
    max_turns: int = 8,
    max_peer_messages: int = 4,
    max_delegates: int = 1,
    max_seconds: int = 300,
    parallel: int = 2,
    retries: int = 0,
    allowed_tools: Tuple[str, ...] = ("get_message", "list_workers", "send_message"),
) -> Dict[str, Any]:
    """Generate a bounded operator-approval proposal for a future live mh_team window (read-only data)."""
    return {
        "schema": "mh_team_live_window_proposal_v1",
        "project": project,
        "goal_summary": goal_summary,
        "requires_operator_approval": True,
        "inherits_closed_grant": False,
        "bounds": {
            "sessions": sessions,
            "max_turns": max_turns,
            "max_peer_messages": max_peer_messages,
            "max_delegates": max_delegates,
            "max_seconds": max_seconds,
            "parallel": parallel,
            "retries": retries,
            "allowed_tools": list(allowed_tools),
        },
        "unverifiable_provider_metrics": {
            "provider_cost_usd": "unobservable_manual_only",
            "provider_tokens": "unobservable_manual_only",
        },
    }


def _run_detached_demo(db_path: Path, approval: str, workspace: Path, max_seconds: float) -> int:
    """Self-contained deterministic detached worker run for A10 verification."""
    tools = frozenset({"get_message", "list_workers", "send_message", "claim_artifact", "write_artifact", "read_artifact"})
    with closing(sqlite3.connect(str(db_path))) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT project FROM p4_goals WHERE approval=?", (approval,)).fetchone()
        if not row:
            raise RuntimeError("missing goal approval in database")
        project = row["project"]
        members = conn.execute(
            "SELECT worker, harness, runner, native_id FROM coord_members "
            "WHERE project=? AND worker!='host'",
            (project,),
        ).fetchall()

    class _DetachedAdapter:
        def __init__(self):
            self.seq = 0

        def send(self, session: SessionRef, prompt: str, *, request_id: Optional[str] = None) -> Receipt:
            self.seq += 1
            return Receipt(request_id or f"req-{self.seq}", Outcome.ACCEPTED, f"turn-{self.seq}")

    adapter = _DetachedAdapter()
    registry = AdapterRegistry()
    guards: Dict[str, SessionGuard] = {}
    profiles: Dict[SessionRef, NativePermissionProfile] = {}
    scope_all = PermissionScope(project, tools, frozenset({"mod_a.py", "mod_b.py", "integrate.py", "sub.txt"}), True)
    expires_ns = time.time_ns() + 3600 * 10**9

    installed_scopes = set()
    for m in members:
        s = SessionRef(m["harness"], m["runner"], project, m["native_id"])
        scope_key = Scope.of(s)
        if scope_key not in installed_scopes:
            registry.install(scope_key, adapter)
            installed_scopes.add(scope_key)
        registry.bind(s)
        g = SessionGuard(adapter, s)
        g.activate(native_idle=True, history_reconciled=True)
        guards[m["worker"]] = g
        profiles[s] = NativePermissionProfile(
            harness=s.harness,
            session=s,
            version="detached-v1",
            config_sha256="a" * 64,
            proof_sha256="b" * 64,
            expires_ns=expires_ns,
            scope=scope_all,
            enforced_limits=frozenset(),
            capabilities=(),
            unmanaged_boundaries=("detached_local_harness",),
        )

    def prepare_factory(worker: str, guard: SessionGuard, t_row: Dict[str, Any]):
        tid = t_row["task_id"]
        attempt_idx = t_row["attempt_index"]
        approach_idx = t_row["approach_index"]

        def _prepare(lease):
            def _observe(l, receipt):
                with closing(
                    TeamOrchestrator.restore(
                        db_path,
                        project=project,
                        approval=approval,
                        registry=registry,
                        observe_profile=lambda adp, sess: profiles[sess],
                    )
                ) as o:
                    spec = o.tasks[tid]
                    art_id = spec.expected_artifact_id
                    if tid == "task_b" and approach_idx == 0:
                        # Simulate initial local approach failure before fallback.
                        return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "failed", "detached")
                    if art_id:
                        rel_map = {"art_a": "mod_a.py", "art_b": "mod_b.py", "art_int": "integrate.py"}
                        code_map = {
                            "art_a": "def add_one(x: int) -> int:\n    return x + 1\n",
                            "art_b": "def mul_two(x: int) -> int:\n    return x * 2\n",
                            "art_int": "from mod_a import add_one\nfrom mod_b import mul_two\n\ndef pipeline(x: int) -> int:\n    return mul_two(add_one(x))\n",
                        }
                        try:
                            o.team.sm.claim_artifact(
                                Principal(project, worker),
                                guard.session,
                                art_id,
                                rel_map[art_id],
                                task_id=tid,
                            )
                        except Exception:
                            pass
                        snap = o.team.sm._row_to_snapshot(o.team.sm._artifact_row(project, art_id))
                        o.team.sm.write_artifact(
                            Principal(project, worker),
                            guard.session,
                            art_id,
                            code_map[art_id],
                            expected_version=snap.version,
                            expected_epoch=snap.ownership_epoch,
                            task_id=tid,
                        )
                return TerminalEvidence(guard.session, l.request_id, receipt.native_turn_id, "completed", "detached")

            return _observe

        return _prepare

    def on_completed(orch: TeamOrchestrator, tid: str, row: Dict[str, Any]) -> None:
        spec = orch.tasks[tid]
        author = row["active_worker"]
        reviewer = next(w for w in guards if w != author)
        if spec.expected_artifact_id and spec.require_independent_review:
            snap = orch.team.sm._row_to_snapshot(orch.team.sm._artifact_row(project, spec.expected_artifact_id))
            orch.team.record_independent_review(
                Principal(project, reviewer),
                guards[reviewer].session,
                task_id=tid,
                artifact_id=spec.expected_artifact_id,
                expected_version=snap.version,
                verdict="approved",
                summary=f"detached review of {tid}",
            )
        evidence_hash = hashlib.sha256(f"verified:{tid}:{workspace}".encode("utf-8")).hexdigest()
        orch.accept_task(tid, test_evidence_sha256=evidence_hash)

    svc = LocalTeamService(
        db_path,
        project=project,
        approval=approval,
        registry=registry,
        observe_profile=lambda adp, sess: profiles[sess],
        guards=guards,
        prepare_factory=prepare_factory,
    )

    def _handle_sig(_signum, _frame):
        svc.request_stop()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)
    ckpt = svc.run(max_seconds=max_seconds, on_task_completed=on_completed)
    print(json.dumps({"state": ckpt.state, "waves": ckpt.waves, "turns_dispatched": ckpt.turns_dispatched}))
    return 0 if ckpt.state == "completed" else 2


def main(argv: Optional[Iterable[str]] = None) -> int:
    import sys

    raw_args = list(sys.argv[1:] if argv is None else argv)
    p4_forward = {
        "prepare-p4": "prepare",
        "run-p4": "run",
        "rebalance-p4": "rebalance",
        "audit-p4": "audit",
        "freeze-p4": "freeze",
    }
    if raw_args and raw_args[0] in p4_forward:
        from .p4_live import main as p4_main

        return p4_main([p4_forward[raw_args[0]], *raw_args[1:]])

    parser = argparse.ArgumentParser(description="Multi-Harness P4 local team service")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_status = sub.add_parser("status")
    p_status.add_argument("--db", required=True, type=Path)

    p_ctrl = sub.add_parser("control")
    p_ctrl.add_argument("--db", required=True, type=Path)
    p_ctrl.add_argument("--action", required=True, choices=("pause", "stop", "resume"))
    p_ctrl.add_argument("--actor", required=True)
    p_ctrl.add_argument("--reason", default="")

    p_demo = sub.add_parser("run-detached-demo")
    p_demo.add_argument("--db", required=True, type=Path)
    p_demo.add_argument("--approval", required=True)
    p_demo.add_argument("--workspace", required=True, type=Path)
    p_demo.add_argument("--max-seconds", type=float, default=15.0)

    args = parser.parse_args(raw_args)
    if args.cmd == "status":
        print(json.dumps(read_status(args.db) or {"state": "NOT_STARTED"}, ensure_ascii=False))
        return 0
    if args.cmd == "control":
        run_dir = args.db.resolve().parent
        req_file = run_dir / "request.json"
        started_file = run_dir / "started.json"
        is_p4 = False
        if req_file.is_file() and not req_file.is_symlink():
            try:
                is_p4 = json.loads(req_file.read_text(encoding="utf-8")).get("schema") == "p4_live_request_v1"
            except Exception:
                is_p4 = False
        if not is_p4 and started_file.is_file() and not started_file.is_symlink():
            try:
                is_p4 = json.loads(started_file.read_text(encoding="utf-8")).get("mode") == "p4"
            except Exception:
                is_p4 = False
        if is_p4:
            from .p4_live import apply_control_action

            res = apply_control_action(run_dir, args.action, actor=args.actor, reason=args.reason)
            print(json.dumps(res, ensure_ascii=False))
            return 0
        write_control(args.db, args.action, actor=args.actor, reason=args.reason)
        print(json.dumps({"ok": True, "action": args.action}))
        return 0
    return _run_detached_demo(args.db, args.approval, args.workspace, args.max_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
