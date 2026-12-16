"""P5-2 (A12) bounded rework state machine, frozen budget ledger, and affected-test/regression revalidation."""
from __future__ import annotations

from dataclasses import dataclass
import json
import sqlite3
import time
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple
import uuid

from ..admission import Denied, encode, require, valid_hash
from ..shared_memory import _validate_rel_path


REWORK_STATES = (
    "READY",
    "RUNNING",
    "EVALUATING",
    "ACCEPTED",
    "REWORK_PENDING",
    "REWORK_RUNNING",
    "REVALIDATING",
    "BLOCKED",
    "EXHAUSTED",
    "CANCELLED",
)
TERMINAL_REWORK_STATES = frozenset({"ACCEPTED", "BLOCKED", "EXHAUSTED", "CANCELLED"})


_REWORK_SCHEMA = """
CREATE TABLE IF NOT EXISTS p5_rework_budget_freeze (
 project TEXT PRIMARY KEY,
 max_rework_attempts INTEGER NOT NULL,
 max_dispatch_rounds INTEGER NOT NULL,
 max_elapsed_seconds INTEGER NOT NULL,
 frozen_deadline_ns INTEGER NOT NULL,
 max_parallel_sessions INTEGER NOT NULL,
 max_peer_messages INTEGER NOT NULL,
 max_delegates INTEGER NOT NULL,
 reserved_turns_for_review_and_regression INTEGER NOT NULL,
 reserved_peer_messages_for_review INTEGER NOT NULL,
 reserved_delegates_for_review INTEGER NOT NULL,
 provider_cost_observable INTEGER NOT NULL DEFAULT 0,
 provider_cost_note TEXT NOT NULL,
 frozen_by_host TEXT NOT NULL,
 frozen_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p5_rework_tasks (
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 rework_state TEXT NOT NULL CHECK(rework_state IN (
  'READY','RUNNING','EVALUATING','ACCEPTED',
  'REWORK_PENDING','REWORK_RUNNING','REVALIDATING',
  'BLOCKED','EXHAUSTED','CANCELLED'
 )),
 rework_attempts_used INTEGER NOT NULL DEFAULT 0,
 dispatch_rounds_used INTEGER NOT NULL DEFAULT 0,
 consecutive_failures INTEGER NOT NULL DEFAULT 0,
 active_rework_attempt INTEGER NOT NULL DEFAULT 0,
 blocked_reason TEXT NOT NULL DEFAULT '',
 updated_ns INTEGER NOT NULL,
 PRIMARY KEY(project, task_id)
);
CREATE TABLE IF NOT EXISTS p5_rework_ledger (
 rework_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 attempt_no INTEGER NOT NULL,
 reason TEXT NOT NULL,
 responsible_worker TEXT NOT NULL,
 old_source_revision_sha TEXT NOT NULL,
 new_source_revision_sha TEXT NOT NULL,
 modified_files_json TEXT NOT NULL,
 required_affected_tests_json TEXT NOT NULL,
 required_regression_suites_json TEXT NOT NULL,
 old_gate_id TEXT NOT NULL,
 revalidation_gate_id TEXT NOT NULL DEFAULT '',
 outcome TEXT NOT NULL CHECK(outcome IN ('PENDING','RUNNING','REVALIDATING','PASSED','FAILED','EXHAUSTED','BLOCKED','CANCELLED')),
 created_ns INTEGER NOT NULL,
 updated_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p5_rework_frozen_tests (
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 required_affected_tests_json TEXT NOT NULL,
 required_regression_suites_json TEXT NOT NULL,
 PRIMARY KEY(project, task_id)
);
"""


@dataclass(frozen=True)
class ReworkBudgetSpec:
    max_rework_attempts: int
    max_dispatch_rounds: int
    max_elapsed_seconds: int
    max_parallel_sessions: int
    max_peer_messages: int
    max_delegates: int
    reserved_turns_for_review_and_regression: int = 1
    reserved_peer_messages_for_review: int = 0
    reserved_delegates_for_review: int = 0
    provider_cost_observable: bool = False
    provider_cost_note: str = "unknown (provider cost/tokens not directly observable in V1)"


@dataclass(frozen=True)
class ReworkRequest:
    task_id: str
    reason: str
    responsible_worker: str
    modified_files: Tuple[str, ...]
    old_source_revision_sha: str
    new_source_revision_sha: str
    required_affected_tests: Tuple[str, ...]
    required_regression_suites: Tuple[str, ...] = ()
    old_gate_id: str = ""


@dataclass(frozen=True)
class ReworkRecord:
    rework_id: str
    project: str
    task_id: str
    attempt_no: int
    outcome: str
    old_source_revision_sha: str
    new_source_revision_sha: str
    created_ns: int


def ensure_rework_schema(conn: sqlite3.Connection) -> None:
    for stmt in _REWORK_SCHEMA.split(";"):
        if stmt.strip():
            conn.execute(stmt)


def _nonempty_str(v: Any) -> bool:
    return type(v) is str and bool(v.strip())


def _nonneg_int(v: Any) -> bool:
    return type(v) is int and v >= 0


class ReworkController:
    """Deterministic A12 bounded rework controller integrated with TeamOrchestrator and AcceptanceGate."""

    @staticmethod
    def freeze_budget(
        orch: Any,
        spec: ReworkBudgetSpec,
        *,
        frozen_by_host: str = "host",
        now_ns: Optional[int] = None,
        required_tests_by_task: Optional[Mapping[str, Tuple[Sequence[str], Sequence[str]]]] = None,
    ) -> None:
        """Freeze rework & reservation budget once before first dispatch; cannot be reset or expanded."""
        conn = orch.coord.db
        ensure_rework_schema(conn)
        project = orch.plan.project
        require(_nonempty_str(frozen_by_host) and frozen_by_host.strip() == orch.plan.host_worker,
                "only real host_worker may freeze rework budget")
        require(isinstance(spec, ReworkBudgetSpec), "ReworkBudgetSpec required")
        require(_nonneg_int(spec.max_rework_attempts), "invalid max_rework_attempts")
        require(type(spec.max_dispatch_rounds) is int and spec.max_dispatch_rounds >= 1, "invalid max_dispatch_rounds")
        require(type(spec.max_elapsed_seconds) is int and spec.max_elapsed_seconds > 0, "invalid max_elapsed_seconds")
        require(type(spec.max_parallel_sessions) is int and 1 <= spec.max_parallel_sessions <= orch.plan.budget.parallel,
                "max_parallel_sessions exceeds plan parallel bound")
        require(_nonneg_int(spec.max_peer_messages) and spec.max_peer_messages <= orch.plan.budget.max_peer_messages,
                "max_peer_messages exceeds plan bound")
        require(_nonneg_int(spec.max_delegates) and spec.max_delegates <= orch.plan.budget.max_delegates,
                "max_delegates exceeds plan bound")
        require(type(spec.reserved_turns_for_review_and_regression) is int and spec.reserved_turns_for_review_and_regression >= 1,
                "must reserve >= 1 turn for independent review and regression")
        require(_nonneg_int(spec.reserved_peer_messages_for_review) and _nonneg_int(spec.reserved_delegates_for_review),
                "invalid review reservation bounds")

        existing = conn.execute(
            "SELECT * FROM p5_rework_budget_freeze WHERE project=?",
            (project,),
        ).fetchone()
        if existing is not None:
            same = (
                existing["max_rework_attempts"] == spec.max_rework_attempts
                and existing["max_dispatch_rounds"] == spec.max_dispatch_rounds
                and existing["max_elapsed_seconds"] == spec.max_elapsed_seconds
                and existing["max_parallel_sessions"] == spec.max_parallel_sessions
                and existing["max_peer_messages"] == spec.max_peer_messages
                and existing["max_delegates"] == spec.max_delegates
                and existing["reserved_turns_for_review_and_regression"] == spec.reserved_turns_for_review_and_regression
                and existing["reserved_peer_messages_for_review"] == spec.reserved_peer_messages_for_review
                and existing["reserved_delegates_for_review"] == spec.reserved_delegates_for_review
            )
            require(same, "rework budget already frozen; reset or expansion forbidden")
            return

        # Must freeze before first dispatch (no turns used, no coord_tasks dispatched).
        usage = orch.budget_usage()
        dispatched_cnt = conn.execute(
            "SELECT count(*) FROM coord_tasks WHERE project=?",
            (project,),
        ).fetchone()[0]
        require(usage["turns_used"] == 0 and dispatched_cnt == 0,
                "rework budget must be frozen before first dispatch")

        now = time.time_ns() if now_ns is None else int(now_ns)
        frozen_deadline_ns = min(orch.plan.budget.deadline_ns, now + spec.max_elapsed_seconds * 10**9)
        with orch._tx():
            conn.execute(
                "INSERT INTO p5_rework_budget_freeze VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    project,
                    spec.max_rework_attempts,
                    spec.max_dispatch_rounds,
                    spec.max_elapsed_seconds,
                    frozen_deadline_ns,
                    spec.max_parallel_sessions,
                    spec.max_peer_messages,
                    spec.max_delegates,
                    spec.reserved_turns_for_review_and_regression,
                    spec.reserved_peer_messages_for_review,
                    spec.reserved_delegates_for_review,
                    int(bool(spec.provider_cost_observable)),
                    spec.provider_cost_note,
                    frozen_by_host.strip(),
                    now,
                ),
            )
            for tid in orch.tasks:
                conn.execute(
                    "INSERT OR IGNORE INTO p5_rework_tasks VALUES (?,?,?,?,?,?,?,?,?)",
                    (project, tid, "READY", 0, 0, 0, 0, "", now),
                )
            if required_tests_by_task:
                for tid, (aff, reg) in required_tests_by_task.items():
                    orch._task_spec(tid)
                    require(bool(aff) and all(_nonempty_str(x) for x in aff), "frozen affected tests must be non-empty")
                    conn.execute(
                        "INSERT INTO p5_rework_frozen_tests VALUES (?,?,?,?)",
                        (project, tid, encode(list(aff)), encode(list(reg))),
                    )

    @staticmethod
    def _ensure_task_row(conn: sqlite3.Connection, project: str, task_id: str, now: int) -> sqlite3.Row:
        ensure_rework_schema(conn)
        row = conn.execute(
            "SELECT * FROM p5_rework_tasks WHERE project=? AND task_id=?",
            (project, task_id),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO p5_rework_tasks VALUES (?,?,?,?,?,?,?,?,?)",
                (project, task_id, "READY", 0, 0, 0, 0, "", now),
            )
            row = conn.execute(
                "SELECT * FROM p5_rework_tasks WHERE project=? AND task_id=?",
                (project, task_id),
            ).fetchone()
        return row

    @staticmethod
    def get_task_status(conn: sqlite3.Connection, project: str, task_id: str) -> Dict[str, Any]:
        ensure_rework_schema(conn)
        row = conn.execute(
            "SELECT * FROM p5_rework_tasks WHERE project=? AND task_id=?",
            (project, task_id),
        ).fetchone()
        if row is None:
            return {
                "project": project,
                "task_id": task_id,
                "rework_state": "READY",
                "rework_attempts_used": 0,
                "dispatch_rounds_used": 0,
                "consecutive_failures": 0,
                "active_rework_attempt": 0,
                "blocked_reason": "",
            }
        return dict(row)

    @staticmethod
    def _freeze_row(conn: sqlite3.Connection, project: str) -> Optional[sqlite3.Row]:
        ensure_rework_schema(conn)
        return conn.execute(
            "SELECT * FROM p5_rework_budget_freeze WHERE project=?",
            (project,),
        ).fetchone()

    @classmethod
    def _budget_exhaustion_reason(
        cls,
        orch: Any,
        st: Mapping[str, Any],
        freeze: sqlite3.Row,
        usage: Mapping[str, Any],
        now: int,
    ) -> Optional[str]:
        if int(st["rework_attempts_used"]) >= int(freeze["max_rework_attempts"]):
            return "max_rework_attempts exhausted"
        if int(st["dispatch_rounds_used"]) >= int(freeze["max_dispatch_rounds"]):
            return "max_dispatch_rounds exhausted"
        if now >= int(freeze["frozen_deadline_ns"]):
            return "rework deadline exhausted"
        if usage["turns_used"] + 1 + int(freeze["reserved_turns_for_review_and_regression"]) > usage["max_turns"]:
            return "insufficient turn budget for execution + review/regression reservation"
        if (
            usage["peer_messages_used"] >= int(freeze["max_peer_messages"])
            or usage["peer_messages_used"] + int(freeze["reserved_peer_messages_for_review"]) > int(freeze["max_peer_messages"])
        ):
            return "peer message budget exhausted or insufficient for review reservation"
        if (
            usage["delegates_used"] >= int(freeze["max_delegates"])
            or usage["delegates_used"] + int(freeze["reserved_delegates_for_review"]) > int(freeze["max_delegates"])
        ):
            return "delegate budget exhausted or insufficient for review reservation"
        return None

    @classmethod
    def _mark_exhausted_tx(cls, orch: Any, task_id: str, reason: str, now: int) -> None:
        conn = orch.coord.db
        project = orch.plan.project
        cls._ensure_task_row(conn, project, task_id, now)
        conn.execute(
            "UPDATE p5_rework_tasks SET rework_state='EXHAUSTED', blocked_reason=?, updated_ns=? "
            "WHERE project=? AND task_id=?",
            (reason, now, project, task_id),
        )
        conn.execute(
            "UPDATE p4_tasks SET dispatch_state='frozen', updated_ns=? WHERE project=? AND task_id=?",
            (now, project, task_id),
        )
        conn.execute(
            "UPDATE p4_goals SET state='blocked', updated_ns=? WHERE project=? AND state='active'",
            (now, project),
        )

    @classmethod
    def _mark_blocked_tx(cls, orch: Any, task_id: str, reason: str, now: int) -> None:
        conn = orch.coord.db
        project = orch.plan.project
        cls._ensure_task_row(conn, project, task_id, now)
        conn.execute(
            "UPDATE p5_rework_tasks SET rework_state='BLOCKED', blocked_reason=?, updated_ns=? "
            "WHERE project=? AND task_id=?",
            (reason, now, project, task_id),
        )
        conn.execute(
            "UPDATE p4_tasks SET dispatch_state='frozen', updated_ns=? WHERE project=? AND task_id=?",
            (now, project, task_id),
        )

    @classmethod
    def sync_and_check_unknown(cls, orch: Any, task_id: str, *, now_ns: Optional[int] = None) -> None:
        """Freeze task to BLOCKED if execution or coordination state is unknown (no blind replay)."""
        t_row = orch.task_state(task_id)
        if t_row["exec_state"] == "unknown" or t_row["dispatch_state"] == "frozen":
            now = time.time_ns() if now_ns is None else int(now_ns)
            cur = cls.get_task_status(orch.coord.db, orch.plan.project, task_id)
            if cur["rework_state"] not in ("EXHAUSTED", "CANCELLED"):
                with orch._tx():
                    cls._mark_blocked_tx(orch, task_id, "unknown outcome requires reconciliation; no replay", now)

    @classmethod
    def require_not_terminal(cls, conn: sqlite3.Connection, project: str, task_id: str) -> None:
        st = cls.get_task_status(conn, project, task_id)
        if st["rework_state"] in ("EXHAUSTED", "BLOCKED", "CANCELLED"):
            raise Denied(f"task {task_id} is {st['rework_state']}; new dispatch or peer action forbidden")

    @classmethod
    def require_direct_gate_allowed(cls, conn: sqlite3.Connection, project: str, task_id: str) -> None:
        """Prevent bypassing A12 terminal blocks or revalidation via direct accept_task_with_gate."""
        cls.require_not_terminal(conn, project, task_id)
        st = cls.get_task_status(conn, project, task_id)
        if st["active_rework_attempt"] > 0 or st["rework_state"] in ("REWORK_PENDING", "REWORK_RUNNING", "REVALIDATING"):
            raise Denied(f"task {task_id} has active rework; direct accept_task_with_gate forbidden")

    @classmethod
    def check_peer_message_allowed(cls, orch: Any, task_id: str, *, now_ns: Optional[int] = None) -> None:
        conn = orch.coord.db
        project = orch.plan.project
        cls.require_not_terminal(conn, project, task_id)
        freeze = cls._freeze_row(conn, project)
        if freeze is None:
            return
        now = time.time_ns() if now_ns is None else int(now_ns)
        require(now < int(freeze["frozen_deadline_ns"]), "rework deadline exhausted")
        usage = orch.budget_usage()
        require(
            usage["peer_messages_used"] + 1 + int(freeze["reserved_peer_messages_for_review"])
            <= int(freeze["max_peer_messages"]),
            "frozen peer message budget or review reservation exhausted",
        )
        require(usage["turns_used"] + 1 + int(freeze["reserved_turns_for_review_and_regression"]) <= usage["max_turns"],
                "turn budget insufficient for peer message + review reservation")

    @classmethod
    def check_delegation_allowed(cls, orch: Any, parent_task_id: str, child_task_id: str, *, now_ns: Optional[int] = None) -> None:
        conn = orch.coord.db
        project = orch.plan.project
        cls.require_not_terminal(conn, project, parent_task_id)
        cls.require_not_terminal(conn, project, child_task_id)
        freeze = cls._freeze_row(conn, project)
        if freeze is None:
            return
        now = time.time_ns() if now_ns is None else int(now_ns)
        require(now < int(freeze["frozen_deadline_ns"]), "rework deadline exhausted")
        usage = orch.budget_usage()
        require(
            usage["delegates_used"] + 1 + int(freeze["reserved_delegates_for_review"])
            <= int(freeze["max_delegates"]),
            "frozen delegate budget or review reservation exhausted",
        )
        require(usage["turns_used"] + 1 + int(freeze["reserved_turns_for_review_and_regression"]) <= usage["max_turns"],
                "turn budget insufficient for delegation + review reservation")

    @classmethod
    def is_task_dispatch_allowed(cls, orch: Any, task_id: str, *, now_ns: Optional[int] = None) -> bool:
        """Deterministic gate for schedule_ready: enforces frozen limits, parallel cap, unknown freeze, and reserves."""
        conn = orch.coord.db
        project = orch.plan.project
        now = time.time_ns() if now_ns is None else int(now_ns)
        cls.sync_and_check_unknown(orch, task_id, now_ns=now)
        st = cls.get_task_status(conn, project, task_id)
        if st["rework_state"] in ("EXHAUSTED", "BLOCKED", "CANCELLED", "ACCEPTED"):
            return False
        if st["rework_state"] == "REWORK_PENDING":
            if int(st["active_rework_attempt"]) <= 0:
                return False
            pending_rwk = conn.execute(
                "SELECT 1 FROM p5_rework_ledger WHERE project=? AND task_id=? AND attempt_no=? AND outcome='PENDING'",
                (project, task_id, int(st["active_rework_attempt"])),
            ).fetchone()
            if pending_rwk is None:
                return False
        freeze = cls._freeze_row(conn, project)
        if freeze is None:
            return True
        if now >= freeze["frozen_deadline_ns"]:
            with orch._tx():
                cls._mark_exhausted_tx(orch, task_id, "rework elapsed deadline exhausted", now)
            return False
        if st["dispatch_rounds_used"] >= freeze["max_dispatch_rounds"]:
            with orch._tx():
                cls._mark_exhausted_tx(orch, task_id, "max_dispatch_rounds exhausted", now)
            return False
        t_spec = orch._task_spec(task_id)
        t_row = orch.task_state(task_id)
        if int(t_row["attempt_index"]) >= int(t_spec.max_attempts):
            return False
        if orch.active_concurrency_count() >= int(freeze["max_parallel_sessions"]):
            return False
        usage = orch.budget_usage()
        # Always reserve review/regression turns (both initial dispatch and rework).
        if usage["turns_used"] + 1 + int(freeze["reserved_turns_for_review_and_regression"]) > usage["max_turns"]:
            if st["rework_state"] in ("REWORK_PENDING", "REWORK_RUNNING", "EVALUATING", "REVALIDATING"):
                with orch._tx():
                    cls._mark_exhausted_tx(orch, task_id, "turn budget insufficient for execution + review reservation", now)
            return False
        if (
            usage["peer_messages_used"] >= int(freeze["max_peer_messages"])
            or usage["peer_messages_used"] + int(freeze["reserved_peer_messages_for_review"]) > int(freeze["max_peer_messages"])
            or usage["delegates_used"] >= int(freeze["max_delegates"])
            or usage["delegates_used"] + int(freeze["reserved_delegates_for_review"]) > int(freeze["max_delegates"])
        ):
            return False
        return True

    @classmethod
    def check_handoff_requeue_allowed(cls, orch: Any, task_id: str, *, now_ns: Optional[int] = None) -> None:
        """For frozen rework projects, forbid handoff(requeue=True) on completed/failed/pending-rework/approved/terminal tasks."""
        conn = orch.coord.db
        project = orch.plan.project
        cls.require_not_terminal(conn, project, task_id)
        freeze = cls._freeze_row(conn, project)
        if freeze is None:
            return
        t_row = orch.task_state(task_id)
        st = cls.get_task_status(conn, project, task_id)
        require(
            t_row["exec_state"] == "not_started"
            and t_row["acceptance_state"] == "not_run"
            and st["rework_state"] in ("READY", "RUNNING", "REWORK_RUNNING"),
            f"frozen task handoff(requeue=True) forbidden in state exec={t_row['exec_state']}/rework={st['rework_state']}",
        )
        require(cls.is_task_dispatch_allowed(orch, task_id, now_ns=now_ns),
                "handoff requeue blocked by rework budget or state")

    @classmethod
    def record_dispatch_round_tx(cls, orch: Any, task_id: str, *, now_ns: int) -> None:
        """Record monotonic dispatch round inside the caller's enqueue transaction."""
        conn = orch.coord.db
        project = orch.plan.project
        st = cls._ensure_task_row(conn, project, task_id, now_ns)
        new_state = "REWORK_RUNNING" if st["rework_state"] == "REWORK_PENDING" else "RUNNING"
        conn.execute(
            "UPDATE p5_rework_tasks SET rework_state=?, dispatch_rounds_used=dispatch_rounds_used+1, updated_ns=? "
            "WHERE project=? AND task_id=?",
            (new_state, now_ns, project, task_id),
        )
        if st["active_rework_attempt"] > 0:
            conn.execute(
                "UPDATE p5_rework_ledger SET outcome='RUNNING', updated_ns=? "
                "WHERE project=? AND task_id=? AND attempt_no=? AND outcome='PENDING'",
                (now_ns, project, task_id, st["active_rework_attempt"]),
            )

    @classmethod
    def record_evaluation_failure(
        cls,
        orch: Any,
        task_id: str,
        *,
        reason: str,
        gate_id: str = "",
        now_ns: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Transition a failed evaluation to REWORK_PENDING, BLOCKED (if unknown), or EXHAUSTED."""
        orch._sync_from_coord()
        conn = orch.coord.db
        project = orch.plan.project
        now = time.time_ns() if now_ns is None else int(now_ns)
        cur_st = cls.get_task_status(conn, project, task_id)
        require(
            cur_st["rework_state"] not in ("EXHAUSTED", "CANCELLED", "ACCEPTED", "BLOCKED"),
            f"cannot record failure in terminal state {cur_st['rework_state']}",
        )
        t_row = orch.task_state(task_id)
        if t_row["exec_state"] == "unknown" or t_row["dispatch_state"] == "frozen":
            with orch._tx():
                cls._mark_blocked_tx(orch, task_id, f"unknown execution state: {reason}", now)
            return cls.get_task_status(conn, project, task_id)

        require(
            t_row["acceptance_state"] != "approved",
            "cannot record failure for already approved task",
        )
        require(
            t_row["exec_state"] in ("completed", "failed", "interrupted"),
            f"cannot record failure before execution completes (exec_state={t_row['exec_state']})",
        )
        require(
            cur_st["rework_state"] != "REWORK_PENDING",
            "cannot record duplicate failure while rework is already pending",
        )

        freeze = cls._freeze_row(conn, project)
        require(freeze is not None, "rework budget must be frozen before evaluation failure handling")
        usage = orch.budget_usage()

        with orch._tx():
            st = cls._ensure_task_row(conn, project, task_id, now)
            require(st["rework_state"] not in ("EXHAUSTED", "CANCELLED", "ACCEPTED"),
                    f"cannot record failure in terminal state {st['rework_state']}")
            new_failures = int(st["consecutive_failures"]) + 1
            if st["active_rework_attempt"] > 0:
                conn.execute(
                    "UPDATE p5_rework_ledger SET outcome='FAILED', revalidation_gate_id=?, updated_ns=? "
                    "WHERE project=? AND task_id=? AND attempt_no=? AND outcome IN ('PENDING','RUNNING','REVALIDATING')",
                    (gate_id, now, project, task_id, st["active_rework_attempt"]),
                )

            exhaust_reason = cls._budget_exhaustion_reason(orch, st, freeze, usage, now)
            if exhaust_reason is not None:
                cls._mark_exhausted_tx(orch, task_id, f"{exhaust_reason}: {reason}", now)
                conn.execute(
                    "UPDATE p5_rework_tasks SET consecutive_failures=? WHERE project=? AND task_id=?",
                    (new_failures, project, task_id),
                )
            else:
                conn.execute(
                    "UPDATE p5_rework_tasks SET consecutive_failures=?, rework_state='REWORK_PENDING', "
                    "blocked_reason=?, updated_ns=? WHERE project=? AND task_id=?",
                    (new_failures, reason, now, project, task_id),
                )
        return cls.get_task_status(conn, project, task_id)

    @classmethod
    def request_rework(
        cls,
        orch: Any,
        req: ReworkRequest,
        *,
        now_ns: Optional[int] = None,
    ) -> ReworkRecord:
        """Validate failure precondition, budgets, reservations, scope, and affected-test bindings before rework."""
        orch._sync_from_coord()
        conn = orch.coord.db
        project = orch.plan.project
        now = time.time_ns() if now_ns is None else int(now_ns)

        require(isinstance(req, ReworkRequest), "ReworkRequest required")
        t_spec = orch._task_spec(req.task_id)
        require(_nonempty_str(req.reason) and _nonempty_str(req.responsible_worker), "reason and responsible_worker required")
        member_row = conn.execute(
            "SELECT human FROM coord_members WHERE project=? AND worker=?",
            (project, req.responsible_worker.strip()),
        ).fetchone()
        require(member_row is not None and not member_row["human"], "responsible_worker must be a registered worker")
        require(valid_hash(req.old_source_revision_sha) and valid_hash(req.new_source_revision_sha),
                "valid 64-hex old/new source revision SHAs required")
        require(req.old_source_revision_sha != req.new_source_revision_sha,
                "rework must produce a new source revision SHA")
        require(bool(req.modified_files) and all(_nonempty_str(f) for f in req.modified_files),
                "modified_files must be non-empty")
        require(bool(req.required_affected_tests) and all(_nonempty_str(t) for t in req.required_affected_tests),
                "required_affected_tests must be non-empty; cannot skip affected tests")

        project_root = orch.team.sm._project_root(project)
        allowed_paths = t_spec.task_scope.allowed_rel_paths
        for rel in req.modified_files:
            try:
                norm_rel, _ = _validate_rel_path(project_root, rel)
            except Exception as exc:
                raise Denied(f"unsafe modified_file path: {exc}") from exc
            if allowed_paths:
                require(norm_rel in allowed_paths, f"modified_file outside task scope: {norm_rel}")

        frozen_tests = conn.execute(
            "SELECT required_affected_tests_json, required_regression_suites_json "
            "FROM p5_rework_frozen_tests WHERE project=? AND task_id=?",
            (project, req.task_id),
        ).fetchone()
        require(frozen_tests is not None, "missing frozen rework test mapping for task")
        min_aff = set(json.loads(frozen_tests["required_affected_tests_json"]))
        min_reg = set(json.loads(frozen_tests["required_regression_suites_json"]))
        require(min_aff.issubset(set(req.required_affected_tests)),
                "cannot remove frozen required_affected_tests")
        require(min_reg.issubset(set(req.required_regression_suites)),
                "cannot remove frozen required_regression_suites")

        req_row = conn.execute(
            "SELECT expected_source_revision_sha FROM p5_gate_requirements WHERE project=? AND task_id=?",
            (project, req.task_id),
        ).fetchone()
        require(req_row is not None, "missing frozen A11 gate requirements for task")
        require(req_row["expected_source_revision_sha"] == req.old_source_revision_sha,
                "old_source_revision_sha does not match frozen gate revision")

        cls.sync_and_check_unknown(orch, req.task_id, now_ns=now)
        st = cls.get_task_status(conn, project, req.task_id)
        require(st["rework_state"] == "REWORK_PENDING",
                f"rework requires REWORK_PENDING state after recorded failure, got {st['rework_state']}")
        in_progress = conn.execute(
            "SELECT 1 FROM p5_rework_ledger WHERE project=? AND task_id=? "
            "AND outcome IN ('PENDING','RUNNING','REVALIDATING') LIMIT 1",
            (project, req.task_id),
        ).fetchone()
        require(in_progress is None, "active rework attempt already in progress for task")

        freeze = cls._freeze_row(conn, project)
        require(freeze is not None, "rework budget must be frozen before requesting rework")
        t_row = orch.task_state(req.task_id)
        require(int(t_row["attempt_index"]) < int(t_spec.max_attempts),
                "TaskSpec.max_attempts exhausted")

        usage = orch.budget_usage()
        exhaust_err = cls._budget_exhaustion_reason(orch, st, freeze, usage, now)
        if exhaust_err is not None:
            with orch._tx():
                cls._mark_exhausted_tx(orch, req.task_id, exhaust_err, now)
            raise Denied(exhaust_err)

        rework_id = f"rwk-{uuid.uuid4().hex}"
        prev_attempt = int(st["rework_attempts_used"])
        next_attempt = prev_attempt + 1
        with orch._tx():
            req_row = conn.execute(
                "SELECT expected_source_revision_sha FROM p5_gate_requirements WHERE project=? AND task_id=?",
                (project, req.task_id),
            ).fetchone()
            require(req_row is not None and req_row["expected_source_revision_sha"] == req.old_source_revision_sha,
                    "old_source_revision_sha does not match frozen gate revision")
            conn.execute(
                "UPDATE p5_gate_requirements SET expected_source_revision_sha=?, frozen_at_ns=? "
                "WHERE project=? AND task_id=?",
                (req.new_source_revision_sha, now, project, req.task_id),
            )

            # Archive prior criterion receipts under attempt-scoped task_id to preserve history without overwriting.
            archive_tid = f"{req.task_id}__archive_r{prev_attempt}"
            conn.execute(
                "UPDATE p5_host_trusted_receipts SET task_id=? "
                "WHERE project=? AND task_id=? AND receipt_kind='criterion_evidence'",
                (archive_tid, project, req.task_id),
            )

            conn.execute(
                "INSERT INTO p5_rework_ledger VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    rework_id,
                    project,
                    req.task_id,
                    next_attempt,
                    req.reason.strip(),
                    req.responsible_worker.strip(),
                    req.old_source_revision_sha,
                    req.new_source_revision_sha,
                    encode(list(req.modified_files)),
                    encode(list(req.required_affected_tests)),
                    encode(list(req.required_regression_suites)),
                    req.old_gate_id,
                    "",
                    "PENDING",
                    now,
                    now,
                ),
            )
            cls._ensure_task_row(conn, project, req.task_id, now)
            conn.execute(
                "UPDATE p5_rework_tasks SET rework_state='REWORK_PENDING', rework_attempts_used=?, "
                "active_rework_attempt=?, blocked_reason='', updated_ns=? WHERE project=? AND task_id=?",
                (next_attempt, next_attempt, now, project, req.task_id),
            )
            conn.execute(
                "UPDATE p4_tasks SET dispatch_state='ready', exec_state='not_started', acceptance_state='not_run', "
                "active_coord_msg_id=NULL, updated_ns=? "
                "WHERE project=? AND task_id=?",
                (now, project, req.task_id),
            )
        orch._record_adjustment(
            req.task_id,
            "bounded_rework_requested",
            req.responsible_worker.strip(),
            "ALLOW",
            req.reason.strip(),
            {
                "rework_id": rework_id,
                "attempt_no": next_attempt,
                "old_source_revision_sha": req.old_source_revision_sha,
                "new_source_revision_sha": req.new_source_revision_sha,
                "modified_files": list(req.modified_files),
                "required_affected_tests": list(req.required_affected_tests),
                "required_regression_suites": list(req.required_regression_suites),
                "permissions_unchanged": True,
                "goal_unchanged": True,
                "standards_unchanged": True,
            },
        )
        return ReworkRecord(
            rework_id=rework_id,
            project=project,
            task_id=req.task_id,
            attempt_no=next_attempt,
            outcome="PENDING",
            old_source_revision_sha=req.old_source_revision_sha,
            new_source_revision_sha=req.new_source_revision_sha,
            created_ns=now,
        )

    @classmethod
    def cancel_task(cls, orch: Any, task_id: str, *, reason: str, actor: str = "host") -> None:
        conn = orch.coord.db
        project = orch.plan.project
        now = time.time_ns()
        cur = cls.get_task_status(conn, project, task_id)
        require(
            cur["rework_state"] not in TERMINAL_REWORK_STATES,
            f"cannot cancel task in terminal state {cur['rework_state']}",
        )
        with orch._tx():
            st = cls._ensure_task_row(conn, project, task_id, now)
            conn.execute(
                "UPDATE p5_rework_tasks SET rework_state='CANCELLED', blocked_reason=?, updated_ns=? "
                "WHERE project=? AND task_id=?",
                (reason, now, project, task_id),
            )
            conn.execute(
                "UPDATE p4_tasks SET dispatch_state='frozen', updated_ns=? WHERE project=? AND task_id=?",
                (now, project, task_id),
            )
            if st["active_rework_attempt"] > 0:
                conn.execute(
                    "UPDATE p5_rework_ledger SET outcome='CANCELLED', updated_ns=? "
                    "WHERE project=? AND task_id=? AND attempt_no=? AND outcome IN ('PENDING','RUNNING','REVALIDATING')",
                    (now, project, task_id, st["active_rework_attempt"]),
                )
        orch._record_adjustment(task_id, "rework_cancelled", actor, "BLOCKED", reason, {})

    @classmethod
    def revalidate_with_gate(
        cls,
        orch: Any,
        task_id: str,
        *,
        submission_id: str,
        contract_version: str,
        source_revision_sha: str,
        config_sha256: str,
        criteria_results: Sequence[Any],
        test_bundle: Any,
        review_attestation: Any,
        executed_tests: Sequence[str],
        executed_suites: Sequence[str] = (),
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
        evidence_refs: Sequence[str] = (),
    ) -> Tuple[Dict[str, Any], Any]:
        """Revalidate reworked task via A11 AcceptanceGate; records failure on missing tests/regressions too."""
        orch._sync_from_coord()
        conn = orch.coord.db
        project = orch.plan.project
        now = time.time_ns()
        st = cls.get_task_status(conn, project, task_id)
        require(st["rework_state"] not in ("EXHAUSTED", "BLOCKED", "CANCELLED"),
                f"cannot revalidate task in state {st['rework_state']}")

        active_attempt = int(st["active_rework_attempt"])
        require(active_attempt > 0, "revalidation requires active rework attempt; use accept_task_with_gate for initial run")
        require(
            st["rework_state"] == "REWORK_RUNNING",
            f"revalidation requires active REWORK_RUNNING round, got {st['rework_state']}",
        )
        rwk_row = conn.execute(
            "SELECT * FROM p5_rework_ledger WHERE project=? AND task_id=? AND attempt_no=?",
            (project, task_id, active_attempt),
        ).fetchone()
        require(
            rwk_row is not None and rwk_row["outcome"] == "RUNNING",
            "revalidation requires active RUNNING rework ledger entry",
        )
        t_row = orch.task_state(task_id)
        require(
            t_row["exec_state"] == "completed",
            f"revalidation requires completed rework execution, got {t_row['exec_state']}",
        )

        try:
            if rwk_row is not None:
                require(source_revision_sha == rwk_row["new_source_revision_sha"],
                        "revalidation source_revision_sha does not match rework new_source_revision_sha")
                req_tests = set(json.loads(rwk_row["required_affected_tests_json"]))
                req_suites = set(json.loads(rwk_row["required_regression_suites_json"]))
                got_tests = set(executed_tests or ())
                got_suites = set(executed_suites or ())
                missing_tests = req_tests - got_tests
                missing_suites = req_suites - got_suites
                require(not missing_tests, f"skipped required affected tests: {sorted(missing_tests)}")
                require(not missing_suites, f"skipped required regression suites: {sorted(missing_suites)}")

                project_root = orch.team.sm._project_root(project)
                _, rep_path = _validate_rel_path(project_root, test_bundle.report_rel_path)
                require(rep_path.is_file(), "missing revalidation test report")
                rep_doc = json.loads(rep_path.read_text(encoding="utf-8"))
                rep_tests = set(rep_doc.get("executed_tests", ()))
                rep_suites = set(rep_doc.get("executed_suites", ()))
                require(req_tests.issubset(rep_tests), "test report missing required affected tests")
                require(req_suites.issubset(rep_suites), "test report missing required regression suites")

                with orch._tx():
                    conn.execute(
                        "UPDATE p5_rework_tasks SET rework_state='REVALIDATING', updated_ns=? WHERE project=? AND task_id=?",
                        (now, project, task_id),
                    )
                    conn.execute(
                        "UPDATE p5_rework_ledger SET outcome='REVALIDATING', updated_ns=? WHERE rework_id=?",
                        (now, rwk_row["rework_id"]),
                    )

            def _mark_rework_passed_in_tx() -> None:
                fin_now = time.time_ns()
                cls._ensure_task_row(conn, project, task_id, fin_now)
                conn.execute(
                    "UPDATE p5_rework_tasks SET rework_state='ACCEPTED', blocked_reason='', updated_ns=? "
                    "WHERE project=? AND task_id=?",
                    (fin_now, project, task_id),
                )
                if rwk_row is not None:
                    conn.execute(
                        "UPDATE p5_rework_ledger SET outcome='PASSED', revalidation_gate_id=?, updated_ns=? "
                        "WHERE rework_id=?",
                        (f"sub:{submission_id}", fin_now, rwk_row["rework_id"]),
                    )

            accepted, gate_rec = orch._accept_task_with_gate_internal(
                task_id,
                submission_id=submission_id,
                contract_version=contract_version,
                source_revision_sha=source_revision_sha,
                config_sha256=config_sha256,
                criteria_results=criteria_results,
                test_bundle=test_bundle,
                review_attestation=review_attestation,
                artifact_id=artifact_id,
                delegated_review=delegated_review,
                evidence_refs=evidence_refs,
                on_approved_in_tx=_mark_rework_passed_in_tx,
            )
        except Denied as exc:
            cls.record_evaluation_failure(orch, task_id, reason=str(exc), now_ns=time.time_ns())
            raise

        if rwk_row is not None:
            with orch._tx():
                conn.execute(
                    "UPDATE p5_rework_ledger SET revalidation_gate_id=? WHERE rework_id=?",
                    (gate_rec.gate_id, rwk_row["rework_id"]),
                )
        return accepted, gate_rec
