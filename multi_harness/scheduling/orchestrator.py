"""P4.1-P4.3 general team orchestrator: DAG dependencies, parallel lanes, delegation, handoffs, and budgets."""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import asdict, dataclass
import fcntl
from graphlib import TopologicalSorter
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Tuple
import uuid

from ..adapter import SessionRef
from ..admission import Denied, check_scope, encode, require, valid_hash
from ..coordination import Coordination
from ..message_store import Principal
from ..permission_boundary import (
    NativePermissionProfile,
    PermissionScope,
    evaluate_task_admission_boundary,
    intersect_scopes,
)
from ..registry import AdapterRegistry
from ..runtime import HostLock, Lane, Runtime
from ..session_guard import SessionGuard
from ..shared_memory import _validate_rel_path
from ..team_workspace import RoleSpec, TeamWorkspace
from .acceptance_gate import (
    AcceptanceGate,
    CriterionResult,
    CriterionSpec,
    GateEvaluationRecord,
    ReviewAttestation,
    TestEvidenceBundle,
    ensure_gate_schema,
    freeze_task_requirements,
    has_frozen_requirements,
    record_trusted_receipt,
)
from .rework_controller import (
    ReworkBudgetSpec,
    ReworkController,
    ReworkRecord,
    ReworkRequest,
    ensure_rework_schema,
)
from .resources import ResourceRegistry, SelectionDecision


_SCHEMA = """
CREATE TABLE IF NOT EXISTS p4_goals (
 project TEXT PRIMARY KEY,
 approval TEXT NOT NULL,
 plan_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active', 'completed', 'blocked', 'paused')),
 created_ns INTEGER NOT NULL,
 updated_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p4_tasks (
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 spec_json TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('root', 'delegate', 'message')),
 parent_task_id TEXT,
 dispatch_state TEXT NOT NULL,
 comm_state TEXT NOT NULL,
 exec_state TEXT NOT NULL,
 acceptance_state TEXT NOT NULL,
 attempt_index INTEGER NOT NULL DEFAULT 0,
 approach_index INTEGER NOT NULL DEFAULT 0,
 active_coord_msg_id TEXT,
 active_worker TEXT,
 active_assignment_id TEXT,
 active_epoch INTEGER NOT NULL DEFAULT 0,
 accepted_version INTEGER,
 accepted_sha256 TEXT,
 test_evidence_sha256 TEXT,
 updated_ns INTEGER NOT NULL,
 PRIMARY KEY(project, task_id)
);
CREATE TABLE IF NOT EXISTS p4_budget_usage (
 project TEXT PRIMARY KEY,
 turns_used INTEGER NOT NULL DEFAULT 0,
 peer_messages_used INTEGER NOT NULL DEFAULT 0,
 delegates_used INTEGER NOT NULL DEFAULT 0,
 substitutions_used INTEGER NOT NULL DEFAULT 0,
 updated_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p4_adjustments (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 kind TEXT NOT NULL,
 actor_worker TEXT NOT NULL,
 decision TEXT NOT NULL,
 reason TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p4_reservations (
 reservation_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('peer_message', 'delegation', 'handoff')),
 status TEXT NOT NULL CHECK(status IN ('active', 'committed', 'aborted', 'frozen')),
 payload_json TEXT NOT NULL,
 turns_reserved INTEGER NOT NULL DEFAULT 0,
 peer_messages_reserved INTEGER NOT NULL DEFAULT 0,
 delegates_reserved INTEGER NOT NULL DEFAULT 0,
 owner_pid INTEGER NOT NULL,
 created_ns INTEGER NOT NULL,
 updated_ns INTEGER NOT NULL
);
"""


_ACTIVE_RESERVATIONS: set[str] = set()
_ACTIVE_RESERVATIONS_LOCK = threading.Lock()


def _reservation_lock_path(db_path: Path, reservation_id: str) -> Path:
    return Path(db_path).resolve().with_name(f"{Path(db_path).name}.res.{reservation_id}.lock")


@contextmanager
def _ReservationLock(db_path: Path, reservation_id: str):
    lock_path = _reservation_lock_path(db_path, reservation_id)
    if lock_path.is_symlink():
        raise PermissionError("reservation lock path cannot be a symlink")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        os.close(fd)
        raise
    with _ACTIVE_RESERVATIONS_LOCK:
        _ACTIVE_RESERVATIONS.add(reservation_id)
    try:
        yield
    finally:
        with _ACTIVE_RESERVATIONS_LOCK:
            _ACTIVE_RESERVATIONS.discard(reservation_id)
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        try:
            lock_path.unlink()
        except OSError:
            pass


def _is_reservation_writer_live(db_path: Path, reservation_id: str) -> bool:
    with _ACTIVE_RESERVATIONS_LOCK:
        if reservation_id in _ACTIVE_RESERVATIONS:
            return True
    lock_path = _reservation_lock_path(db_path, reservation_id)
    if not lock_path.exists():
        return False
    if lock_path.is_symlink():
        raise PermissionError("reservation lock path cannot be a symlink")
    fd = os.open(lock_path, os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


@dataclass(frozen=True)
class BudgetPolicy:
    parallel: int
    max_turns: int
    max_peer_messages: int
    max_delegates: int
    max_hops: int
    max_substitutions: int
    deadline_ns: int
    provider_cost_policy: str = "unverifiable_soft"
    operator_declared_cost_note: str = ""

    def unverifiable_metrics(self) -> Dict[str, Dict[str, Any]]:
        return {
            "provider_cost_usd": {
                "observable": False,
                "enforced": False,
                "policy": self.provider_cost_policy,
                "note": self.operator_declared_cost_note or "Provider billing is not directly observable in V1.",
            },
            "provider_tokens": {
                "observable": False,
                "enforced": False,
                "policy": self.provider_cost_policy,
                "note": "Provider token quotas cannot be hard-capped by local control plane.",
            },
        }


@dataclass(frozen=True)
class LocalApproach:
    approach_id: str
    summary: str
    body: str
    instruction: Optional[str] = None


@dataclass(frozen=True)
class TaskSpec:
    task_id: str
    role_id: str
    objective: str
    task_scope: PermissionScope
    required_limits: frozenset[str]
    required_tools: frozenset[str]
    dependencies: Tuple[str, ...] = ()
    require_independent_review: bool = True
    expected_artifact_id: Optional[str] = None
    approaches: Tuple[LocalApproach, ...] = ()
    max_attempts: int = 1
    preferred_worker: Optional[str] = None
    kind: str = "root"
    parent_task_id: Optional[str] = None


@dataclass(frozen=True)
class GoalPlan:
    project: str
    host_worker: str
    goal_summary: str
    project_scope: PermissionScope
    budget: BudgetPolicy
    roles: Tuple[RoleSpec, ...]
    tasks: Tuple[TaskSpec, ...]


PEER_MESSAGE_ROLE = "__p4_peer_message__"


def goal_fingerprint(plan: GoalPlan) -> str:
    return hashlib.sha256(encode(asdict(plan)).encode("utf-8")).hexdigest()


def _serialize_plan(plan: GoalPlan) -> str:
    return encode(asdict(plan))


def _deserialize_scope(raw: Mapping[str, Any]) -> PermissionScope:
    return PermissionScope(
        project=raw["project"],
        allowed_tools=frozenset(raw["allowed_tools"]),
        allowed_rel_paths=frozenset(raw["allowed_rel_paths"]),
        allow_write=bool(raw["allow_write"]),
        allowed_extensions=frozenset(raw["allowed_extensions"]),
        role=raw.get("role"),
        task_id=raw.get("task_id"),
    )


def _deserialize_task_spec(t: Mapping[str, Any]) -> TaskSpec:
    return TaskSpec(
        task_id=t["task_id"],
        role_id=t["role_id"],
        objective=t["objective"],
        task_scope=_deserialize_scope(t["task_scope"]),
        required_limits=frozenset(t["required_limits"]),
        required_tools=frozenset(t["required_tools"]),
        dependencies=tuple(t["dependencies"]),
        require_independent_review=bool(t["require_independent_review"]),
        expected_artifact_id=t.get("expected_artifact_id"),
        approaches=tuple(LocalApproach(**ap) for ap in t["approaches"]),
        max_attempts=int(t["max_attempts"]),
        preferred_worker=t.get("preferred_worker"),
        kind=t["kind"],
        parent_task_id=t.get("parent_task_id"),
    )


def _deserialize_plan(raw_json: str) -> GoalPlan:
    data = json.loads(raw_json)
    budget = BudgetPolicy(**data["budget"])
    roles = tuple(
        RoleSpec(
            project=r["project"],
            role_id=r["role_id"],
            responsibilities=r["responsibilities"],
            allowed_tools=frozenset(r["allowed_tools"]),
            allowed_paths=frozenset(r["allowed_paths"]),
            allow_write=bool(r["allow_write"]),
            requires_independent_review=bool(r["requires_independent_review"]),
        )
        for r in data["roles"]
    )
    tasks = tuple(_deserialize_task_spec(t) for t in data["tasks"])
    return GoalPlan(
        project=data["project"],
        host_worker=data["host_worker"],
        goal_summary=data["goal_summary"],
        project_scope=_deserialize_scope(data["project_scope"]),
        budget=budget,
        roles=roles,
        tasks=tasks,
    )


def _validate_goal_plan(plan: GoalPlan, approval: str) -> None:
    require(goal_fingerprint(plan) == approval, "goal approval mismatch")
    b = plan.budget
    require(
        type(b.parallel) is int
        and 1 <= b.parallel <= 32
        and all(
            type(v) is int and 0 <= v <= 2**31 - 1
            for v in (b.max_turns, b.max_peer_messages, b.max_delegates, b.max_hops, b.max_substitutions)
        )
        and b.max_turns >= 1
        and type(b.deadline_ns) is int
        and 0 < b.deadline_ns < 2**63,
        "invalid goal budget",
    )
    require(bool(plan.goal_summary.strip()), "goal summary required")
    check_scope(plan.project_scope, plan.project)
    role_map = {r.role_id: r for r in plan.roles}
    require(len(role_map) == len(plan.roles) > 0, "duplicate or empty roles")
    for r in plan.roles:
        require(r.project == plan.project, "role project mismatch")

    task_map = {t.task_id: t for t in plan.tasks}
    require(len(task_map) == len(plan.tasks) > 0, "duplicate or empty tasks")
    graph: Dict[str, set[str]] = {}
    for tid, t in task_map.items():
        require(t.role_id in role_map, f"unknown role {t.role_id}")
        check_scope(t.task_scope, plan.project)
        require(t.task_scope.task_id == tid and t.task_scope.role == t.role_id, "task scope binding mismatch")
        require(t.kind in ("root", "delegate", "message"), "invalid task kind")
        require((t.parent_task_id is None) == (t.kind == "root"), "invalid parent task binding")
        require(type(t.max_attempts) is int and 1 <= t.max_attempts <= 16, "invalid max_attempts")
        require(t.approaches and len(t.approaches) >= 1, "at least one approach required")
        for ap in t.approaches:
            require(
                type(ap.body) is str and ap.body.strip() and len(ap.body.encode("utf-8")) <= 4096,
                "invalid approach body",
            )
            require(
                ap.instruction is None
                or (type(ap.instruction) is str and 1 <= len(ap.instruction.encode("utf-8")) <= 1024),
                "invalid approach instruction",
            )
        deps = set(t.dependencies)
        require(len(deps) == len(t.dependencies) and deps <= task_map.keys() and tid not in deps, "invalid dependencies")
        graph[tid] = set(deps)
        if t.parent_task_id is not None:
            require(t.parent_task_id in task_map, "unknown parent task")
            graph[tid].add(t.parent_task_id)
    tuple(TopologicalSorter(graph).static_order())


class TeamOrchestrator:
    """Deterministic P4 orchestrator over Coordination, TeamWorkspace, ResourceRegistry, and Runtime."""

    def __init__(
        self,
        db_path: Path,
        *,
        plan: GoalPlan,
        approval: str,
        registry: AdapterRegistry,
        observe_profile: Callable[[Any, SessionRef], NativePermissionProfile],
    ):
        self.path = Path(db_path)
        if self.path.is_symlink():
            raise PermissionError("orchestrator database cannot be a symlink")
        _validate_goal_plan(plan, approval)
        self.plan = plan
        self.approval = approval
        self.registry = registry
        self.observe_profile = observe_profile
        self.roles = {r.role_id: r for r in plan.roles}
        self.tasks = {t.task_id: t for t in plan.tasks}
        self._wave_cursor: int = 0

        self.coord = Coordination(self.path)
        self.team = self.coord.team if self.coord.team is not None else TeamWorkspace(self.path)
        self.resources = ResourceRegistry(self.path)
        try:
            with self._tx():
                for stmt in _SCHEMA.split(";"):
                    if stmt.strip():
                        self.coord.db.execute(stmt)
                ensure_gate_schema(self.coord.db)
                ensure_rework_schema(self.coord.db)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        self.resources.close()
        if self.coord.team is None:
            self.team.close()
        self.coord.close()

    def __enter__(self) -> TeamOrchestrator:
        return self

    def __exit__(self, *args) -> None:
        self.close()

    @contextmanager
    def _tx(self):
        with self.coord.store._tx():
            yield

    def _record_adjustment(
        self,
        task_id: str,
        kind: str,
        actor: str,
        decision: str,
        reason: str,
        detail: Mapping[str, Any],
    ) -> None:
        with self._tx():
            self.coord.db.execute(
                "INSERT INTO p4_adjustments(project, task_id, kind, actor_worker, decision, reason, detail_json, at_ns) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (
                    self.plan.project,
                    task_id,
                    kind,
                    actor,
                    decision,
                    reason,
                    encode(dict(detail)),
                    time.time_ns(),
                ),
            )

    def _peer_message_role_spec(self) -> RoleSpec:
        allowed = self.plan.project_scope.allowed_tools & frozenset(
            {"get_message", "list_workers", "send_message", "read_artifact"}
        )
        if "get_message" not in allowed:
            allowed = allowed | frozenset({"get_message"})
        return RoleSpec(
            self.plan.project,
            PEER_MESSAGE_ROLE,
            "Bounded read-only peer message delivery",
            allowed,
            frozenset(),
            False,
            False,
        )

    def _task_spec(self, task_id: str) -> TaskSpec:
        if task_id in self.tasks:
            return self.tasks[task_id]
        row = self.coord._one(
            "SELECT spec_json FROM p4_tasks WHERE project=? AND task_id=?",
            self.plan.project,
            task_id,
        )
        if not row:
            raise KeyError(task_id)
        return _deserialize_task_spec(json.loads(row["spec_json"]))

    def _consume_turn_budget_tx(self, now: int) -> None:
        cur = self.coord.db.execute(
            "UPDATE p4_budget_usage SET turns_used=turns_used+1, updated_ns=? "
            "WHERE project=? AND turns_used < ?",
            (now, self.plan.project, self.plan.budget.max_turns),
        )
        require(cur.rowcount == 1, "turn budget exhausted")

    def install_goal(self, workspace_root: Path, host_session: SessionRef) -> None:
        p = self.plan
        b = p.budget
        self.coord.configure(
            p.project,
            parallel=b.parallel,
            budget=b.max_turns,
            delegates=b.max_delegates,
            hops=b.max_hops,
        )
        self.team.sm.register_project(p.project, Path(workspace_root).resolve())
        for r in p.roles:
            self.team.define_role(r)
        self.team.define_role(self._peer_message_role_spec())
        with self._tx():
            require(
                not self.coord._one("SELECT 1 FROM p4_goals WHERE project=?", p.project),
                "goal already installed for project",
            )
            now = time.time_ns()
            self.coord.db.execute(
                "INSERT INTO p4_goals VALUES (?,?,?,?,?,?)",
                (p.project, self.approval, _serialize_plan(p), "active", now, now),
            )
            self.coord.db.execute(
                "INSERT INTO p4_budget_usage VALUES (?,0,0,0,0,?)",
                (p.project, now),
            )
            for t in p.tasks:
                init_dispatch = "ready" if not t.dependencies and t.kind == "root" else "waiting_deps"
                self.coord.db.execute(
                    "INSERT INTO p4_tasks VALUES (?,?,?,?,?,?,?,?,?,0,0,NULL,NULL,NULL,0,NULL,NULL,NULL,?)",
                    (
                        p.project,
                        t.task_id,
                        encode(asdict(t)),
                        t.kind,
                        t.parent_task_id,
                        init_dispatch,
                        "idle",
                        "not_started",
                        "not_run",
                        now,
                    ),
                )
        # Register host principal after member roster is ready or if not yet registered.
        if not self.coord._one(
            "SELECT 1 FROM coord_members WHERE project=? AND worker=?",
            p.project,
            p.host_worker,
        ):
            self.coord.register(Principal(p.project, p.host_worker), host_session, peers=())

    def register_member(
        self,
        member: Principal,
        session: SessionRef,
        *,
        peers: Iterable[str],
        operator: str = "operator",
        availability: str = "available",
        quota_status: str = "unknown",
        quota_source: str = "unknown",
        quota_note: str = "",
        priority: int = 0,
        role_affinity: Optional[Mapping[str, int]] = None,
        dispatch_role_tag: str = "peer",
    ) -> None:
        self.coord.register(member, session, peers=list(peers))
        self.team.sm.register_member(member, session)
        self.resources.register_member(
            member,
            session,
            operator=operator,
            availability=availability,
            quota_status=quota_status,
            quota_source=quota_source,
            quota_note=quota_note,
            priority=priority,
            role_affinity=role_affinity,
            dispatch_role_tag=dispatch_role_tag,
        )
        # Ensure host principal can route root tasks to every registered worker.
        host_row = self.coord._one(
            "SELECT peers FROM coord_members WHERE project=? AND worker=?",
            self.plan.project,
            self.plan.host_worker,
        )
        if host_row:
            current_peers = sorted(set(json.loads(host_row["peers"])) | {member.worker})
            with self._tx():
                self.coord.db.execute(
                    "UPDATE coord_members SET peers=? WHERE project=? AND worker=?",
                    (json.dumps(current_peers), self.plan.project, self.plan.host_worker),
                )

    @classmethod
    def restore(
        cls,
        db_path: Path,
        *,
        project: str,
        approval: str,
        registry: AdapterRegistry,
        observe_profile: Callable[[Any, SessionRef], NativePermissionProfile],
    ) -> TeamOrchestrator:
        with closing(sqlite3.connect(str(Path(db_path)))) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT approval, plan_json FROM p4_goals WHERE project=?",
                (project,),
            ).fetchone()
            require(row is not None and row["approval"] == approval, "missing or mismatched goal approval")
            plan = _deserialize_plan(row["plan_json"])
        return cls(
            db_path,
            plan=plan,
            approval=approval,
            registry=registry,
            observe_profile=observe_profile,
        )

    def budget_usage(self) -> Dict[str, Any]:
        row = self.coord._one("SELECT * FROM p4_budget_usage WHERE project=?", self.plan.project)
        require(row is not None, "missing budget usage")
        b = self.plan.budget
        return {
            "turns_used": row["turns_used"],
            "max_turns": b.max_turns,
            "peer_messages_used": row["peer_messages_used"],
            "max_peer_messages": b.max_peer_messages,
            "delegates_used": row["delegates_used"],
            "max_delegates": b.max_delegates,
            "substitutions_used": row["substitutions_used"],
            "max_substitutions": b.max_substitutions,
            "deadline_ns": b.deadline_ns,
            "unverifiable_metrics": b.unverifiable_metrics(),
        }

    def active_concurrency_count(self) -> int:
        row = self.coord._one(
            "SELECT count(*) FROM coord_tasks WHERE project=? AND phase IN ('leased','submitting','busy')",
            self.plan.project,
        )
        return int(row[0]) if row else 0

    def require_concurrency_slot(self, *, task_id: str, actor: str = "orchestrator") -> None:
        if self.active_concurrency_count() >= self.plan.budget.parallel:
            raise Denied("concurrency budget exhausted")

    def task_state(self, task_id: str) -> Dict[str, Any]:
        row = self.coord._one(
            "SELECT * FROM p4_tasks WHERE project=? AND task_id=?",
            self.plan.project,
            task_id,
        )
        if not row:
            raise KeyError(task_id)
        return dict(row)

    def all_task_states(self) -> Dict[str, Dict[str, Any]]:
        rows = self.coord.db.execute(
            "SELECT * FROM p4_tasks WHERE project=? ORDER BY rowid",
            (self.plan.project,),
        ).fetchall()
        return {r["task_id"]: dict(r) for r in rows}

    def _sync_from_coord(self) -> None:
        with self._tx():
            protected_rows = self.coord.db.execute(
                "SELECT DISTINCT task_id FROM p4_reservations WHERE project=? AND status IN ('active', 'frozen')",
                (self.plan.project,),
            ).fetchall()
            protected_tasks = {r["task_id"] for r in protected_rows}
            rows = self.coord.db.execute(
                "SELECT * FROM p4_tasks WHERE project=?",
                (self.plan.project,),
            ).fetchall()
            now = time.time_ns()
            for r in rows:
                if r["task_id"] in protected_tasks or r["dispatch_state"] in (
                    "reserving",
                    "handoff_reserving",
                    "frozen",
                ):
                    continue
                msg_id = r["active_coord_msg_id"]
                if not msg_id:
                    continue
                ct = self.coord._task(self.plan.project, msg_id)
                if not ct:
                    continue
                phase = ct["phase"]
                if phase in ("leased", "submitting", "busy"):
                    d_state, e_state = "running", "running"
                elif phase == "pending":
                    d_state, e_state = "queued", "not_started"
                elif phase == "completed":
                    d_state, e_state = "completed", "completed"
                elif phase in ("failed", "interrupted"):
                    d_state, e_state = "failed", phase
                elif phase == "unknown":
                    d_state, e_state = "unknown", "unknown"
                else:
                    d_state, e_state = r["dispatch_state"], r["exec_state"]
                ev_count = self.coord._one(
                    "SELECT count(*) FROM coord_mailbox_events WHERE project=? AND source_task=?",
                    self.plan.project,
                    msg_id,
                )[0]
                if r["kind"] == "message":
                    read_ev = self.coord._one(
                        "SELECT 1 FROM coord_mailbox_events WHERE project=? AND message_id=? "
                        "AND operation='read' AND actor=? LIMIT 1",
                        self.plan.project,
                        msg_id,
                        r["active_worker"],
                    )
                    comm_state = "read_verified" if read_ev else ("exchanged" if ev_count else r["comm_state"])
                else:
                    comm_state = "exchanged" if ev_count else r["comm_state"]
                self.coord.db.execute(
                    "UPDATE p4_tasks SET dispatch_state=?, exec_state=?, comm_state=?, updated_ns=? "
                    "WHERE project=? AND task_id=?",
                    (d_state, e_state, comm_state, now, self.plan.project, r["task_id"]),
                )

    def _dependencies_satisfied(self, task: TaskSpec, *, team: Optional[TeamWorkspace] = None) -> bool:
        team = team or self.team
        for dep_id in task.dependencies:
            dep_spec = self.tasks[dep_id]
            dep_row = team.db.execute(
                "SELECT * FROM p4_tasks WHERE project=? AND task_id=?", (self.plan.project, dep_id)
            ).fetchone()
            if dep_row is None or dep_row["exec_state"] != "completed":
                return False
            if dep_row["acceptance_state"] != "approved":
                return False
            if not AcceptanceGate.is_dependency_gate_valid(
                team.db,
                project=self.plan.project,
                task_id=dep_id,
                accepted_version=dep_row["accepted_version"],
                accepted_sha256=dep_row["accepted_sha256"],
            ):
                return False
            if dep_spec.expected_artifact_id and not self._revision_matches(
                team, dep_spec.expected_artifact_id, dep_row["accepted_version"], dep_row["accepted_sha256"]
            ):
                return False
        return True

    def _revision_matches(self, team, artifact_id, version, digest):
        project = self.plan.project
        snap = team.sm._row_to_snapshot(team.sm._artifact_row(project, artifact_id))
        if (team.sm._active_intent(project, artifact_id) is not None or snap.state != "active"
                or snap.version != version or snap.content_sha256 != digest):
            return False
        _, path = _validate_rel_path(team.sm._project_root(project), snap.rel_path)
        return path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == digest

    def _delegated_revision_matches(self, team, task, message_id):
        if task.kind != "delegate" or "read_artifact" not in task.required_tools:
            return True
        artifact = self.tasks[task.parent_task_id].expected_artifact_id
        if not artifact:
            return True
        row = team.db.execute(
            "SELECT detail_json FROM p4_adjustments WHERE project=? AND task_id=? "
            "AND kind='delegation' AND decision='ALLOW' ORDER BY seq DESC LIMIT 1",
            (self.plan.project, task.task_id),
        ).fetchone()
        if not row:
            return False
        detail = json.loads(row["detail_json"])
        pin = detail.get("parent_revision")
        return (detail["coord_msg_id"] == message_id and detail["parent"] == task.parent_task_id
                and pin is not None and self._revision_matches(team, artifact, pin["version"], pin["sha256"]))

    def _verify_worker_boundary(self, worker: str, task: TaskSpec) -> NativePermissionProfile:
        res = self.resources.get_member(self.plan.project, worker)
        session = res.session
        adapter = self.registry.resolve(session)
        profile = self.observe_profile(adapter, session)
        require(
            isinstance(profile, NativePermissionProfile)
            and profile.session == session
            and profile.harness == session.harness,
            "native permission profile mismatch",
        )
        effective = self.team.effective_permissions(
            self.plan.project,
            task.task_id,
            project_scope=self.plan.project_scope,
            task_scope=task.task_scope,
            native_scope=profile.scope,
        )
        boundary = evaluate_task_admission_boundary(
            profile,
            effective_scope=effective,
            task_id=task.task_id,
            required_limits=task.required_limits,
            required_tools=task.required_tools,
            required_rel_paths=task.task_scope.allowed_rel_paths,
            require_write=task.task_scope.allow_write,
            now_ns=time.time_ns(),
        )
        require(boundary.status == "PASS", boundary.reason)
        return profile

    def schedule_ready(self, *, now_ns: Optional[int] = None) -> Tuple[str, ...]:
        """Select eligible members for ready root tasks without violating budgets, locks, or permissions."""
        self._sync_from_coord()
        now = time.time_ns() if now_ns is None else now_ns
        if now >= self.plan.budget.deadline_ns:
            return ()
        scheduled = []
        usage = self.budget_usage()
        turns_left = usage["max_turns"] - usage["turns_used"]
        if turns_left <= 0:
            return ()

        # Do not schedule if any existing task is stuck in unknown? Allow independent tasks,
        # while unknown tasks stay frozen!
        for tid, t in self.tasks.items():
            if turns_left <= 0:
                break
            if t.kind != "root":
                continue
            row = self.task_state(tid)
            if row["exec_state"] != "not_started" or row["active_coord_msg_id"] is not None:
                continue
            if not self._dependencies_satisfied(t):
                continue
            if not ReworkController.is_task_dispatch_allowed(self, tid, now_ns=now):
                continue

            load_rows = self.coord.db.execute(
                "SELECT worker, count(*) AS cnt FROM coord_tasks WHERE project=? "
                "AND phase IN ('pending','leased','submitting','busy','unknown') GROUP BY worker",
                (self.plan.project,),
            ).fetchall()
            active_load = {r["worker"]: int(r["cnt"]) for r in load_rows}
            decision: SelectionDecision = self.resources.select_candidate(
                project=self.plan.project,
                task_id=tid,
                role_id=t.role_id,
                project_scope=self.plan.project_scope,
                task_scope=t.task_scope,
                required_limits=t.required_limits,
                required_tools=t.required_tools,
                registry=self.registry,
                observe_profile=self.observe_profile,
                preferred_worker=t.preferred_worker,
                active_load=active_load,
                now_ns=now,
                actor="orchestrator",
            )
            if decision.selected_worker is None or decision.selected_session is None:
                # Only mark 'blocked' if there are non-busy hard rejections; if all eligible members are
                # merely busy with parallel tasks, keep dispatch_state='ready' for the next wave.
                has_hard_block = any(r.category != "busy" for r in decision.rejections)
                new_d_state = "blocked" if has_hard_block or not decision.rejections else "ready"
                with self._tx():
                    self.coord.db.execute(
                        "UPDATE p4_tasks SET dispatch_state=?, updated_ns=? "
                        "WHERE project=? AND task_id=?",
                        (new_d_state, now, self.plan.project, tid),
                    )
                continue

            worker = decision.selected_worker
            session = decision.selected_session
            member = Principal(self.plan.project, worker)
            attempt = row["attempt_index"] + 1
            approach_idx = row["approach_index"]
            require(0 <= approach_idx < len(t.approaches), "no valid local approach")
            approach = t.approaches[approach_idx]
            coord_msg_id = f"{tid}__a{attempt}"

            created_asg = False
            try:
                asg = self.team.active_assignment(self.plan.project, tid)
                require(
                    asg.worker == worker
                    and (asg.harness, asg.runner, asg.native_id)
                    == (session.harness, session.runner, session.native_id),
                    "active assignment mismatch",
                )
            except KeyError:
                asg = self.team.assign_role(
                    project=self.plan.project,
                    task_id=tid,
                    role_id=t.role_id,
                    target=member,
                    target_session=session,
                    note=f"attempt {attempt} ({approach.approach_id})",
                )
                created_asg = True
            try:
                with self._tx():
                    require(time.time_ns() < self.plan.budget.deadline_ns, "goal deadline expired")
                    self._consume_turn_budget_tx(now)
                    self.coord.seed(Principal(self.plan.project, self.plan.host_worker), coord_msg_id, worker, approach.body)
                    cur = self.coord.db.execute(
                        "UPDATE p4_tasks SET dispatch_state='queued', attempt_index=?, active_coord_msg_id=?, "
                        "active_worker=?, active_assignment_id=?, active_epoch=?, updated_ns=? "
                        "WHERE project=? AND task_id=? AND exec_state='not_started' AND active_coord_msg_id IS NULL",
                        (
                            attempt,
                            coord_msg_id,
                            worker,
                            asg.assignment_id,
                            asg.epoch,
                            now,
                            self.plan.project,
                            tid,
                        ),
                    )
                    require(cur.rowcount == 1, "concurrent task scheduling conflict")
                    if ReworkController._freeze_row(self.coord.db, self.plan.project) is not None:
                        ReworkController.record_dispatch_round_tx(self, tid, now_ns=now)
            except BaseException:
                if created_asg:
                    try:
                        self.team.revoke_assignment(
                            self.plan.project,
                            tid,
                            actor="orchestrator",
                            reason="rollback un-enqueued schedule_ready assignment",
                            prior_exited_verified=True,
                            prior_exit_evidence="schedule_ready_aborted_before_enqueue",
                        )
                    except Exception:
                        pass
                raise
            turns_left -= 1
            scheduled.append(tid)
        return tuple(scheduled)

    def make_lanes(
        self,
        guards: Mapping[str, SessionGuard],
        prepare_factory: Callable[[str, SessionGuard, Dict[str, Any]], Callable[[Any], Any]],
        *,
        should_stop: Optional[Callable[[], bool]] = None,
        on_halt: Optional[Callable[[], None]] = None,
        mailbox_instructions: Optional[Mapping[str, str]] = None,
    ) -> Tuple[Lane, ...]:
        """Build Runtime lanes bound to current active/ready members with pre-dispatch double gating."""
        lanes = []

        def _check_halt() -> bool:
            if time.time_ns() >= self.plan.budget.deadline_ns:
                return True
            if should_stop is not None and should_stop():
                return True
            return False

        def _trigger_halt() -> None:
            if on_halt is not None:
                on_halt()

        for worker, guard in guards.items():
            member = Principal(self.plan.project, worker)

            def _ready(w=worker, g=guard) -> bool:
                if _check_halt():
                    return False
                with closing(Coordination(self.path)) as conn:
                    row = conn._one(
                        "SELECT human FROM coord_members WHERE project=? AND worker=?",
                        self.plan.project,
                        w,
                    )
                    if not row or row["human"]:
                        return False
                    in_flight = conn._one(
                        "SELECT count(*) FROM coord_tasks WHERE project=? AND phase IN ('leased','submitting','busy')",
                        self.plan.project,
                    )[0]
                    if in_flight >= self.plan.budget.parallel:
                        return False
                    next_ct = conn._one(
                        "SELECT message_id FROM coord_tasks WHERE project=? AND worker=? AND phase='pending' "
                        "ORDER BY rowid LIMIT 1",
                        self.plan.project,
                        w,
                    )
                    if next_ct is not None:
                        p4_row = conn._one(
                            "SELECT task_id, dispatch_state, active_assignment_id, active_epoch "
                            "FROM p4_tasks WHERE project=? AND active_coord_msg_id=?",
                            self.plan.project,
                            next_ct["message_id"],
                        )
                        if (
                            p4_row is None
                            or p4_row["dispatch_state"] not in ("queued", "ready")
                            or not p4_row["active_assignment_id"]
                            or int(p4_row["active_epoch"]) < 1
                        ):
                            return False
                        rw_st = ReworkController.get_task_status(conn.db, self.plan.project, p4_row["task_id"])
                        if rw_st["rework_state"] in ("EXHAUSTED", "BLOCKED", "CANCELLED"):
                            return False
                        fr_row = ReworkController._freeze_row(conn.db, self.plan.project)
                        if fr_row is not None and (
                            in_flight >= int(fr_row["max_parallel_sessions"])
                            or time.time_ns() >= int(fr_row["frozen_deadline_ns"])
                        ):
                            return False
                with closing(ResourceRegistry(self.path)) as rconn:
                    res = rconn.get_member(self.plan.project, w)
                return res.availability == "available" and res.quota_status != "exhausted"

            def _abort_unsubmitted_lease(lease) -> None:
                with closing(Coordination(self.path)) as conn:
                    with conn.store._tx():
                        conn.db.execute(
                            "UPDATE coord_tasks SET phase='pending', token=NULL, until_ns=NULL "
                            "WHERE project=? AND message_id=? AND phase='leased' AND token=?",
                            (self.plan.project, lease.task, lease.token),
                        )

            def _prepare(lease, w=worker, g=guard):
                if _check_halt():
                    _abort_unsubmitted_lease(lease)
                    return lambda *_: None
                with closing(Coordination(self.path)) as conn:
                    t_row = conn._one(
                        "SELECT * FROM p4_tasks WHERE project=? AND active_coord_msg_id=?",
                        self.plan.project,
                        lease.task,
                    )
                    if t_row is None:
                        if "__a" in lease.task:
                            base_tid = lease.task.rsplit("__a", 1)[0]
                            sup = conn._one(
                                "SELECT active_coord_msg_id, active_epoch FROM p4_tasks WHERE project=? AND task_id=?",
                                self.plan.project,
                                base_tid,
                            )
                            if sup is not None and (sup["active_coord_msg_id"] != lease.task or int(sup["active_epoch"]) > 1):
                                raise PermissionError("stale assignment or superseded delivery")
                        raise PermissionError("unknown managed p4 task")
                    rw_st = ReworkController.get_task_status(conn.db, self.plan.project, t_row["task_id"])
                    if rw_st["rework_state"] in ("EXHAUSTED", "BLOCKED", "CANCELLED"):
                        raise PermissionError(f"task {t_row['task_id']} is {rw_st['rework_state']}")
                    fr_row = ReworkController._freeze_row(conn.db, self.plan.project)
                    if fr_row is not None:
                        if time.time_ns() >= int(fr_row["frozen_deadline_ns"]):
                            raise PermissionError("rework deadline exhausted")
                        other_in_flight = conn._one(
                            "SELECT count(*) FROM coord_tasks WHERE project=? AND message_id!=? AND phase IN ('leased','submitting','busy')",
                            self.plan.project,
                            lease.task,
                        )[0]
                        if other_in_flight >= int(fr_row["max_parallel_sessions"]):
                            raise PermissionError("frozen max_parallel_sessions exhausted")
                tid = t_row["task_id"]
                spec = _deserialize_task_spec(json.loads(t_row["spec_json"]))
                with closing(TeamWorkspace(self.path)) as tconn, closing(ResourceRegistry(self.path)) as rconn:
                    tconn.verify_assignment_epoch(
                        self.plan.project,
                        tid,
                        expected_assignment_id=t_row["active_assignment_id"],
                        expected_epoch=t_row["active_epoch"],
                        worker=Principal(self.plan.project, w),
                        session=g.session,
                    )
                    res = rconn.get_member(self.plan.project, w)
                    session = res.session
                    adapter = self.registry.resolve(session)
                    profile = self.observe_profile(adapter, session)
                    require(
                        isinstance(profile, NativePermissionProfile)
                        and profile.session == session
                        and profile.harness == session.harness,
                        "native permission profile mismatch",
                    )
                    effective = tconn.effective_permissions(
                        self.plan.project,
                        tid,
                        project_scope=self.plan.project_scope,
                        task_scope=spec.task_scope,
                        native_scope=profile.scope,
                    )
                    boundary = evaluate_task_admission_boundary(
                        profile,
                        effective_scope=effective,
                        task_id=tid,
                        required_limits=spec.required_limits,
                        required_tools=spec.required_tools,
                        required_rel_paths=spec.task_scope.allowed_rel_paths,
                        require_write=spec.task_scope.allow_write,
                        now_ns=time.time_ns(),
                    )
                    require(boundary.status == "PASS", boundary.reason)
                with closing(Coordination(self.path)) as conn:
                    in_flight = conn._one(
                        "SELECT count(*) FROM coord_tasks WHERE project=? AND phase IN ('leased','submitting','busy')",
                        self.plan.project,
                    )[0]
                if in_flight > self.plan.budget.parallel:
                    _abort_unsubmitted_lease(lease)
                    raise Denied("concurrency budget exhausted")
                inner_observe = prepare_factory(w, g, dict(t_row))(lease)
                if spec.dependencies or spec.kind == "delegate":
                    try:
                        with closing(TeamWorkspace(self.path)) as current:
                            require(self._dependencies_satisfied(spec, team=current)
                                    and self._delegated_revision_matches(current, spec, lease.task),
                                    "dependency changed before native submission")
                    except Exception:
                        _abort_unsubmitted_lease(lease)
                        raise
                if _check_halt():
                    _abort_unsubmitted_lease(lease)
                    return lambda *_: None

                def _wrapped_observe(l, receipt):
                    return inner_observe(l, receipt)

                return _wrapped_observe

            lanes.append(
                Lane(
                    member,
                    guard,
                    _ready,
                    _prepare,
                    mailbox_instruction=(mailbox_instructions or {}).get(worker),
                )
            )
        return tuple(lanes)

    def run_wave(
        self,
        guards: Mapping[str, SessionGuard],
        prepare_factory: Callable[[str, SessionGuard, Dict[str, Any]], Callable[[Any], Any]],
        *,
        max_seconds: float,
        poll_seconds: float = 0.05,
        lease_seconds: int = 60,
        task_seconds: int = 45,
        recover_fenced_host: bool = False,
        held_lock: Optional[HostLock] = None,
        should_stop: Optional[Callable[[], bool]] = None,
        mailbox_instructions: Optional[Mapping[str, str]] = None,
        single_wave: bool = False,
    ) -> int:
        """Dispatch scheduled tasks in parallel across eligible lanes using Runtime."""
        wave_end_mono = time.monotonic() + float(max_seconds)
        with ExitStack() as lock_stack:
            active_lock = held_lock
            if recover_fenced_host and active_lock is None:
                active_lock = lock_stack.enter_context(HostLock(self.path))
            if recover_fenced_host:
                self.cleanup_aborted_reservations(prior_executor_fenced=True)
            remaining_deadline = (self.plan.budget.deadline_ns - time.time_ns()) / 1e9
            if remaining_deadline <= 0 or (should_stop is not None and should_stop()):
                self._sync_from_coord()
                return 0
            self.schedule_ready()
            remaining_deadline = (self.plan.budget.deadline_ns - time.time_ns()) / 1e9
            if remaining_deadline <= 0 or (should_stop is not None and should_stop()):
                self._sync_from_coord()
                return 0
            runtime_box: list[Optional[Runtime]] = [None]

            def _halt_runtime() -> None:
                rt_obj = runtime_box[0]
                if rt_obj is not None:
                    rt_obj.request_stop()

            lanes = self.make_lanes(
                guards,
                prepare_factory,
                should_stop=should_stop,
                on_halt=_halt_runtime,
                mailbox_instructions=mailbox_instructions,
            )
            if not lanes:
                return 0
            # Filter lanes whose member is not human-paused and has pending work, or pass all non-human lanes
            # so Runtime won't fail if one member is under human takeover while another has work.
            active_lanes = tuple(
                l for l in lanes
                if not self.coord._one(
                    "SELECT human FROM coord_members WHERE project=? AND worker=?",
                    self.plan.project,
                    l.principal.worker,
                )["human"]
            )
            if not active_lanes:
                return 0
            # Only run Runtime if at least one active lane has a pending task.
            has_pending = any(
                self.coord._one(
                    "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? AND phase='pending'",
                    self.plan.project,
                    l.principal.worker,
                )
                for l in active_lanes
            )
            if not has_pending:
                self._sync_from_coord()
                return 0
            before_terminal = self.coord._one(
                "SELECT count(*) FROM coord_tasks WHERE project=? AND phase IN ('completed','failed','interrupted')",
                self.plan.project,
            )[0]
            allowed_tasks: Optional[frozenset[str]] = None
            if single_wave:
                in_flight = self.active_concurrency_count()
                available_slots = max(0, self.plan.budget.parallel - in_flight)
                if available_slots == 0:
                    self._sync_from_coord()
                    return 0
                selected: list[str] = []
                n_lanes = len(active_lanes)
                start_idx = self._wave_cursor % n_lanes
                for offset in range(n_lanes):
                    if len(selected) >= available_slots:
                        break
                    lane = active_lanes[(start_idx + offset) % n_lanes]
                    if lane.ready() is not True:
                        continue
                    nxt = self.coord._one(
                        "SELECT message_id FROM coord_tasks WHERE project=? AND worker=? AND phase='pending' "
                        "ORDER BY rowid LIMIT 1",
                        self.plan.project,
                        lane.principal.worker,
                    )
                    if nxt is not None:
                        selected.append(nxt["message_id"])
                if not selected:
                    self._sync_from_coord()
                    return 0
                self._wave_cursor = (start_idx + 1) % n_lanes
                allowed_tasks = frozenset(selected)
            remaining_deadline = (self.plan.budget.deadline_ns - time.time_ns()) / 1e9
            remaining_wave = wave_end_mono - time.monotonic()
            effective_max = min(remaining_wave, remaining_deadline)
            if effective_max <= 0:
                self._sync_from_coord()
                return 0
            eff_task_seconds = min(task_seconds, max(1, int(effective_max) + 1)) if lease_seconds > 1 else task_seconds
            if eff_task_seconds >= lease_seconds:
                eff_task_seconds = max(0.05, lease_seconds - 0.5)
            rt = Runtime(
                self.path,
                active_lanes,
                parallel=self.plan.budget.parallel,
                poll_seconds=poll_seconds,
                lease_seconds=lease_seconds,
                task_seconds=eff_task_seconds,
            )
            runtime_box[0] = rt
            try:
                rt.run(
                    max_seconds=effective_max,
                    recover_fenced_host=recover_fenced_host,
                    drain=True,
                    held_lock=active_lock,
                    allowed_tasks=allowed_tasks,
                    stop_new_submit=lambda: (
                        time.time_ns() >= self.plan.budget.deadline_ns
                        or (should_stop is not None and should_stop())
                    ),
                    deadline_ns=self.plan.budget.deadline_ns,
                )
            except RuntimeError as exc:
                has_unknown = self.coord._one(
                    "SELECT 1 FROM coord_tasks WHERE project=? AND phase='unknown' LIMIT 1",
                    self.plan.project,
                )
                if not (
                    isinstance(exc.__cause__, RuntimeError)
                    and str(exc.__cause__) == "native turn ended without success"
                    and not has_unknown
                ):
                    raise
            finally:
                runtime_box[0] = None
            self._sync_from_coord()
            after_terminal = self.coord._one(
                "SELECT count(*) FROM coord_tasks WHERE project=? AND phase IN ('completed','failed','interrupted')",
                self.plan.project,
            )[0]
            return max(0, int(after_terminal) - int(before_terminal))

    def cleanup_aborted_reservations(self, *, prior_executor_fenced: bool = True) -> int:
        """Recover or freeze interrupted reservations after verifying no active writer remains."""
        if prior_executor_fenced is not True:
            raise ValueError("prior_executor_fenced=True required")
        rows = self.coord.db.execute(
            "SELECT * FROM p4_reservations WHERE project=? AND status='active' ORDER BY created_ns",
            (self.plan.project,),
        ).fetchall()
        for r in rows:
            if _is_reservation_writer_live(self.path, r["reservation_id"]):
                raise RuntimeError(f"active reservation writer still live: {r['reservation_id']}")

        cleaned = 0
        for r in rows:
            rid = r["reservation_id"]
            tid = r["task_id"]
            kind = r["kind"]
            payload = json.loads(r["payload_json"])
            now = time.time_ns()

            if kind == "peer_message":
                ct = self.coord._task(self.plan.project, tid)
                if ct is not None:
                    try:
                        cur_asg = self.team.active_assignment(self.plan.project, tid)
                        aid, ep = cur_asg.assignment_id, cur_asg.epoch
                    except KeyError:
                        aid, ep = "", 0
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='committed', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='queued', active_coord_msg_id=?, "
                                "active_assignment_id=?, active_epoch=?, updated_ns=? "
                                "WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                                (tid, aid, ep, now, self.plan.project, tid),
                            )
                            cleaned += 1
                else:
                    try:
                        self.team.active_assignment(self.plan.project, tid)
                        self.team.revoke_assignment(
                            self.plan.project,
                            tid,
                            actor="recovery",
                            reason="revoke aborted peer_message reservation",
                            prior_exited_verified=True,
                            prior_exit_evidence=f"aborted_reservation:{rid}",
                        )
                    except KeyError:
                        pass
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "DELETE FROM p4_tasks WHERE project=? AND task_id=? "
                                "AND dispatch_state='reserving' AND active_coord_msg_id IS NULL",
                                (self.plan.project, tid),
                            )
                            self.coord.db.execute(
                                "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-?), "
                                "peer_messages_used=MAX(0, peer_messages_used-?), updated_ns=? WHERE project=?",
                                (
                                    int(r["turns_reserved"]),
                                    int(r["peer_messages_reserved"]),
                                    now,
                                    self.plan.project,
                                ),
                            )
                            cleaned += 1

            elif kind == "delegation":
                cmsg = payload.get("coord_msg_id")
                ct = self.coord._task(self.plan.project, cmsg) if cmsg else None
                if ct is not None:
                    try:
                        cur_asg = self.team.active_assignment(self.plan.project, tid)
                        aid, ep, wk = cur_asg.assignment_id, cur_asg.epoch, cur_asg.worker
                    except KeyError:
                        aid, ep, wk = "", 0, ct["worker"]
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='committed', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='queued', attempt_index=1, "
                                "active_coord_msg_id=?, active_worker=?, active_assignment_id=?, "
                                "active_epoch=?, updated_ns=? WHERE project=? AND task_id=? "
                                "AND dispatch_state='reserving'",
                                (cmsg, wk, aid, ep, now, self.plan.project, tid),
                            )
                            cleaned += 1
                else:
                    try:
                        self.team.active_assignment(self.plan.project, tid)
                        self.team.revoke_assignment(
                            self.plan.project,
                            tid,
                            actor="recovery",
                            reason="revoke aborted delegation reservation",
                            prior_exited_verified=True,
                            prior_exit_evidence=f"aborted_reservation:{rid}",
                        )
                    except KeyError:
                        pass
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='waiting_deps', updated_ns=? "
                                "WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                                (now, self.plan.project, tid),
                            )
                            self.coord.db.execute(
                                "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-?), "
                                "delegates_used=MAX(0, delegates_used-?), updated_ns=? WHERE project=?",
                                (
                                    int(r["turns_reserved"]),
                                    int(r["delegates_reserved"]),
                                    now,
                                    self.plan.project,
                                ),
                            )
                            cleaned += 1

            elif kind == "handoff":
                requeue = bool(payload.get("requeue"))
                new_msg_id = payload.get("new_msg_id")
                ct_new = self.coord._task(self.plan.project, new_msg_id) if (requeue and new_msg_id) else None
                try:
                    cur_asg = self.team.active_assignment(self.plan.project, tid)
                except KeyError:
                    cur_asg = None

                if ct_new is not None and cur_asg is not None:
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='committed', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='queued', exec_state='not_started', "
                                "attempt_index=?, active_coord_msg_id=?, active_worker=?, active_assignment_id=?, "
                                "active_epoch=?, updated_ns=? WHERE project=? AND task_id=?",
                                (
                                    int(payload["attempt"]),
                                    new_msg_id,
                                    cur_asg.worker,
                                    cur_asg.assignment_id,
                                    cur_asg.epoch,
                                    now,
                                    self.plan.project,
                                    tid,
                                ),
                            )
                            cleaned += 1
                elif (
                    cur_asg is not None
                    and cur_asg.assignment_id == payload.get("before_assignment_id")
                    and cur_asg.epoch == payload.get("before_epoch")
                ):
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state=?, updated_ns=? "
                                "WHERE project=? AND task_id=? AND dispatch_state='handoff_reserving'",
                                (payload["prev_dispatch_state"], now, self.plan.project, tid),
                            )
                            if int(r["turns_reserved"]) > 0:
                                self.coord.db.execute(
                                    "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-?), updated_ns=? "
                                    "WHERE project=?",
                                    (int(r["turns_reserved"]), now, self.plan.project),
                                )
                            cleaned += 1
                elif (
                    cur_asg is not None
                    and cur_asg.worker == payload.get("to_worker")
                    and [cur_asg.harness, cur_asg.runner, cur_asg.native_id] == payload.get("to_session")
                    and cur_asg.epoch == int(payload.get("before_epoch", 0)) + 1
                ):
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state=?, active_worker=?, active_assignment_id=?, "
                                "active_epoch=?, updated_ns=? WHERE project=? AND task_id=? "
                                "AND dispatch_state='handoff_reserving'",
                                (
                                    payload["prev_dispatch_state"],
                                    cur_asg.worker,
                                    cur_asg.assignment_id,
                                    cur_asg.epoch,
                                    now,
                                    self.plan.project,
                                    tid,
                                ),
                            )
                            if int(r["turns_reserved"]) > 0:
                                self.coord.db.execute(
                                    "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-?), updated_ns=? "
                                    "WHERE project=?",
                                    (int(r["turns_reserved"]), now, self.plan.project),
                                )
                            self.coord.db.execute(
                                "INSERT INTO p4_adjustments(project, task_id, kind, actor_worker, decision, "
                                "reason, detail_json, at_ns) VALUES (?,?,?,?,?,?,?,?)",
                                (
                                    self.plan.project,
                                    tid,
                                    "handoff_recovery",
                                    "recovery",
                                    "RECOVERED_SYNCED_NO_REQUEUE",
                                    "synced completed tw_assignments handoff and refunded un-enqueued requeue turn",
                                    encode({"reservation_id": rid, "new_epoch": cur_asg.epoch}),
                                    now,
                                ),
                            )
                            cleaned += 1
                else:
                    with self._tx():
                        cur = self.coord.db.execute(
                            "UPDATE p4_reservations SET status='frozen', updated_ns=? "
                            "WHERE reservation_id=? AND project=? AND status='active'",
                            (now, rid, self.plan.project),
                        )
                        if cur.rowcount == 1:
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='frozen', exec_state='unknown', updated_ns=? "
                                "WHERE project=? AND task_id=?",
                                (now, self.plan.project, tid),
                            )
                            self.coord.db.execute(
                                "INSERT INTO p4_adjustments(project, task_id, kind, actor_worker, decision, "
                                "reason, detail_json, at_ns) VALUES (?,?,?,?,?,?,?,?)",
                                (
                                    self.plan.project,
                                    tid,
                                    "handoff_recovery",
                                    "recovery",
                                    "FROZEN_UNKNOWN",
                                    "ambiguous handoff assignment state after crash; frozen without refund",
                                    encode({"reservation_id": rid}),
                                    now,
                                ),
                            )
                            cleaned += 1
            try:
                _reservation_lock_path(self.path, rid).unlink()
            except OSError:
                pass
        return cleaned

    def handoff_task(
        self,
        task_id: str,
        *,
        from_worker: Principal,
        from_session: SessionRef,
        to_worker: Principal,
        to_session: SessionRef,
        artifact_ids: Iterable[str] = (),
        prior_exited_verified: bool = False,
        prior_exit_evidence: str = "",
        note: str = "",
        requeue: bool = False,
    ) -> None:
        """Hand off task & artifact ownership safely; old epoch can never dispatch or write."""
        t = self._task_spec(task_id)
        ReworkController.require_not_terminal(self.coord.db, self.plan.project, task_id)
        row = self.task_state(task_id)
        if row["active_coord_msg_id"]:
            ct = self.coord._task(self.plan.project, row["active_coord_msg_id"])
            if ct is not None and ct["phase"] in ("pending", "leased", "submitting", "busy", "unknown"):
                reason = "cannot handoff task with pending, in-flight, or unknown delivery"
                self._record_adjustment(
                    task_id,
                    "handoff",
                    from_worker.worker,
                    "BLOCKED",
                    reason,
                    {"phase": ct["phase"]},
                )
                raise Denied(reason)
        # Verify target member passes resource/permission hard gates for this task.
        res_to = self.resources.get_member(self.plan.project, to_worker.worker)
        require(
            res_to.session == to_session
            and res_to.availability == "available"
            and res_to.quota_status != "exhausted",
            "handoff target unavailable or exhausted",
        )
        adapter = self.registry.resolve(to_session)
        profile = self.observe_profile(adapter, to_session)
        role = self.roles[t.role_id]
        role_scope = PermissionScope(
            self.plan.project,
            role.allowed_tools,
            role.allowed_paths,
            role.allow_write,
            self.plan.project_scope.allowed_extensions,
            role=t.role_id,
            task_id=task_id,
        )
        effective = intersect_scopes(self.plan.project_scope, role_scope, t.task_scope, profile.scope)
        boundary = evaluate_task_admission_boundary(
            profile,
            effective_scope=effective,
            task_id=task_id,
            required_limits=t.required_limits,
            required_tools=t.required_tools,
            required_rel_paths=t.task_scope.allowed_rel_paths,
            require_write=t.task_scope.allow_write,
            now_ns=time.time_ns(),
        )
        require(boundary.status == "PASS", boundary.reason)

        now = time.time_ns()
        prev_dispatch_state = row["dispatch_state"]
        attempt = row["attempt_index"] + 1
        approach = t.approaches[row["approach_index"]]
        new_msg_id = f"{task_id}__a{attempt}"

        if requeue:
            require(attempt <= t.max_attempts, "max_attempts exhausted")
            usage = self.budget_usage()
            require(usage["turns_used"] < usage["max_turns"], "turn budget exhausted")
            ReworkController.check_handoff_requeue_allowed(self, task_id, now_ns=now)

        reservation_id = uuid.uuid4().hex
        before_asg = self.team.active_assignment(self.plan.project, task_id)
        res_payload = {
            "prev_dispatch_state": prev_dispatch_state,
            "requeue": bool(requeue),
            "from_worker": from_worker.worker,
            "to_worker": to_worker.worker,
            "to_session": [to_session.harness, to_session.runner, to_session.native_id],
            "before_assignment_id": before_asg.assignment_id,
            "before_epoch": before_asg.epoch,
            "new_msg_id": new_msg_id,
            "attempt": attempt,
        }

        with _ReservationLock(self.path, reservation_id):
            # Atomically validate queue/budget & reserve handoff slot BEFORE mutating TeamWorkspace assignment!
            with self._tx():
                live_row = self.task_state(task_id)
                if live_row["active_coord_msg_id"]:
                    live_ct = self.coord._task(self.plan.project, live_row["active_coord_msg_id"])
                    require(
                        live_ct is None or live_ct["phase"] not in ("pending", "leased", "submitting", "busy", "unknown"),
                        "cannot handoff task with pending, in-flight, or unknown delivery",
                    )
                prev_dispatch_state = live_row["dispatch_state"]
                res_payload["prev_dispatch_state"] = prev_dispatch_state
                if requeue:
                    require(time.time_ns() < self.plan.budget.deadline_ns, "goal deadline expired")
                    ct_count = self.coord._one("SELECT count(*) FROM coord_tasks WHERE project=?", self.plan.project)[0]
                    require(ct_count < self.plan.budget.max_turns, "turn budget exhausted")
                    self._consume_turn_budget_tx(now)
                    if ReworkController._freeze_row(self.coord.db, self.plan.project) is not None:
                        ReworkController.record_dispatch_round_tx(self, task_id, now_ns=now)
                h_cur = self.coord.db.execute(
                    "UPDATE p4_tasks SET dispatch_state='handoff_reserving', updated_ns=? "
                    "WHERE project=? AND task_id=? AND active_worker=? AND dispatch_state NOT IN ('handoff_reserving','frozen')",
                    (now, self.plan.project, task_id, from_worker.worker),
                )
                require(h_cur.rowcount == 1, "concurrent handoff conflict")
                self.coord.db.execute(
                    "INSERT INTO p4_reservations VALUES (?,?,?,?,?,?,?,0,0,?,?,?)",
                    (
                        reservation_id,
                        self.plan.project,
                        task_id,
                        "handoff",
                        "active",
                        encode(res_payload),
                        1 if requeue else 0,
                        os.getpid(),
                        now,
                        now,
                    ),
                )

            try:
                new_asg = self.team.handoff_assignment(
                    project=self.plan.project,
                    task_id=task_id,
                    from_worker=from_worker,
                    from_session=from_session,
                    to_worker=to_worker,
                    to_session=to_session,
                    artifact_ids=artifact_ids,
                    prior_exited_verified=prior_exited_verified,
                    prior_exit_evidence=prior_exit_evidence,
                    note=note,
                )
                with self._tx():
                    r_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='committed', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    require(r_cur.rowcount == 1, "handoff reservation aborted or already consumed")
                    if requeue:
                        self.coord.seed(
                            Principal(self.plan.project, self.plan.host_worker),
                            new_msg_id,
                            to_worker.worker,
                            approach.body,
                        )
                        t_cur = self.coord.db.execute(
                            "UPDATE p4_tasks SET dispatch_state='queued', exec_state='not_started', "
                            "attempt_index=?, active_coord_msg_id=?, active_worker=?, active_assignment_id=?, "
                            "active_epoch=?, updated_ns=? WHERE project=? AND task_id=? AND dispatch_state='handoff_reserving'",
                            (
                                attempt,
                                new_msg_id,
                                to_worker.worker,
                                new_asg.assignment_id,
                                new_asg.epoch,
                                now,
                                self.plan.project,
                                task_id,
                            ),
                        )
                    else:
                        t_cur = self.coord.db.execute(
                            "UPDATE p4_tasks SET dispatch_state=?, active_worker=?, active_assignment_id=?, "
                            "active_epoch=?, updated_ns=? WHERE project=? AND task_id=? AND dispatch_state='handoff_reserving'",
                            (
                                prev_dispatch_state,
                                to_worker.worker,
                                new_asg.assignment_id,
                                new_asg.epoch,
                                now,
                                self.plan.project,
                                task_id,
                            ),
                        )
                    require(t_cur.rowcount == 1, "handoff task reservation missing")
            except BaseException:
                try:
                    cur_asg = self.team.active_assignment(self.plan.project, task_id)
                except KeyError:
                    cur_asg = None
                with self._tx():
                    rb_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    if rb_cur.rowcount == 1:
                        if (
                            cur_asg is not None
                            and cur_asg.assignment_id == before_asg.assignment_id
                            and cur_asg.epoch == before_asg.epoch
                        ):
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state=?, updated_ns=? "
                                "WHERE project=? AND task_id=? AND dispatch_state='handoff_reserving'",
                                (prev_dispatch_state, time.time_ns(), self.plan.project, task_id),
                            )
                            if requeue:
                                self.coord.db.execute(
                                    "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-1), updated_ns=? WHERE project=?",
                                    (time.time_ns(), self.plan.project),
                                )
                        elif (
                            cur_asg is not None
                            and cur_asg.worker == to_worker.worker
                            and cur_asg.epoch == before_asg.epoch + 1
                        ):
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state=?, active_worker=?, active_assignment_id=?, "
                                "active_epoch=?, updated_ns=? WHERE project=? AND task_id=? AND dispatch_state='handoff_reserving'",
                                (
                                    prev_dispatch_state,
                                    cur_asg.worker,
                                    cur_asg.assignment_id,
                                    cur_asg.epoch,
                                    time.time_ns(),
                                    self.plan.project,
                                    task_id,
                                ),
                            )
                            if requeue and not self.coord._task(self.plan.project, new_msg_id):
                                self.coord.db.execute(
                                    "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-1), updated_ns=? WHERE project=?",
                                    (time.time_ns(), self.plan.project),
                                )
                        else:
                            self.coord.db.execute(
                                "UPDATE p4_reservations SET status='frozen', updated_ns=? WHERE reservation_id=?",
                                (time.time_ns(), reservation_id),
                            )
                            self.coord.db.execute(
                                "UPDATE p4_tasks SET dispatch_state='frozen', exec_state='unknown', updated_ns=? "
                                "WHERE project=? AND task_id=?",
                                (time.time_ns(), self.plan.project, task_id),
                            )
                raise

        self._record_adjustment(
            task_id,
            "handoff",
            to_worker.worker,
            "ALLOW",
            note or "verified assignment handoff",
            {
                "from_worker": from_worker.worker,
                "to_worker": to_worker.worker,
                "new_epoch": new_asg.epoch,
                "native_write_revoked": False,
            },
        )

    def propose_delegation(
        self,
        *,
        parent_task_id: str,
        child_task_id: str,
        parent_worker: Principal,
        parent_session: SessionRef,
        target_worker: Principal,
        target_session: SessionRef,
        body: Optional[str] = None,
        parent_revision: Optional[Tuple[int, str]] = None,
    ) -> str:
        """Controlled non-recursive delegation that enforces scope narrowing and shared budgets."""
        self._sync_from_coord()
        ReworkController.check_delegation_allowed(self, parent_task_id, child_task_id)
        parent_spec = self.tasks[parent_task_id]
        child_spec = self.tasks[child_task_id]
        require(child_spec.kind == "delegate" and child_spec.parent_task_id == parent_task_id, "invalid delegation spec")
        require(parent_spec.kind != "delegate", "recursive delegation forbidden")
        require(parent_worker.worker != target_worker.worker, "cannot delegate to self")
        require(self._dependencies_satisfied(child_spec), "delegation dependencies not satisfied")
        revision = None
        if parent_spec.expected_artifact_id and "read_artifact" in child_spec.required_tools:
            require(isinstance(parent_revision, tuple) and len(parent_revision) == 2
                    and type(parent_revision[0]) is int and parent_revision[0] > 0
                    and valid_hash(parent_revision[1])
                    and self._revision_matches(self.team, parent_spec.expected_artifact_id, *parent_revision),
                    "missing or stale delegated revision")
            revision = {"version": parent_revision[0], "sha256": parent_revision[1]}
        else:
            require(parent_revision is None, "unexpected delegated revision")

        p_row = self.task_state(parent_task_id)
        require(p_row["exec_state"] == "completed" and p_row["active_coord_msg_id"], "parent task not completed")
        c_row = self.task_state(child_task_id)
        require(c_row["active_coord_msg_id"] is None and c_row["exec_state"] == "not_started", "child already dispatched")

        # Pre-check scope narrowing (pure) and fast budget snapshot before atomic reservation.
        usage = self.budget_usage()
        require(usage["delegates_used"] < usage["max_delegates"], "delegate budget exhausted")
        require(usage["turns_used"] < usage["max_turns"], "turn budget exhausted")
        require(time.time_ns() < self.plan.budget.deadline_ns, "goal deadline expired")

        self.team.verify_assignment_epoch(
            self.plan.project,
            parent_task_id,
            expected_assignment_id=p_row["active_assignment_id"],
            expected_epoch=p_row["active_epoch"],
            worker=parent_worker,
            session=parent_session,
        )
        # Validate target worker satisfies resource/permission hard limits for child task.
        res_target = self.resources.get_member(self.plan.project, target_worker.worker)
        require(
            res_target.session == target_session
            and res_target.availability == "available"
            and res_target.quota_status != "exhausted",
            "delegation target unavailable or exhausted",
        )
        adapter = self.registry.resolve(target_session)
        profile = self.observe_profile(adapter, target_session)
        child_role = self.roles[child_spec.role_id]
        child_role_scope = PermissionScope(
            self.plan.project,
            child_role.allowed_tools,
            child_role.allowed_paths,
            child_role.allow_write,
            self.plan.project_scope.allowed_extensions,
            role=child_spec.role_id,
            task_id=child_task_id,
        )
        effective_child = intersect_scopes(self.plan.project_scope, child_role_scope, child_spec.task_scope, profile.scope)
        boundary = evaluate_task_admission_boundary(
            profile,
            effective_scope=effective_child,
            task_id=child_task_id,
            required_limits=child_spec.required_limits,
            required_tools=child_spec.required_tools,
            required_rel_paths=child_spec.task_scope.allowed_rel_paths,
            require_write=child_spec.task_scope.allow_write,
            now_ns=time.time_ns(),
        )
        require(boundary.status == "PASS", boundary.reason)

        coord_msg_id = f"{child_task_id}__a1"
        payload_body = body if body is not None else child_spec.approaches[0].body
        now = time.time_ns()
        reservation_id = uuid.uuid4().hex
        with _ReservationLock(self.path, reservation_id):
            # Atomic budget & child-slot reservation inside a single BEGIN IMMEDIATE write transaction.
            with self._tx():
                require(time.time_ns() < self.plan.budget.deadline_ns, "goal deadline expired")
                c_cur = self.coord.db.execute(
                    "UPDATE p4_tasks SET dispatch_state='reserving', updated_ns=? "
                    "WHERE project=? AND task_id=? AND active_coord_msg_id IS NULL "
                    "AND exec_state='not_started' AND dispatch_state NOT IN ('reserving','queued','frozen')",
                    (now, self.plan.project, child_task_id),
                )
                require(c_cur.rowcount == 1, "child already dispatched")
                b_cur = self.coord.db.execute(
                    "UPDATE p4_budget_usage SET turns_used=turns_used+1, delegates_used=delegates_used+1, updated_ns=? "
                    "WHERE project=? AND delegates_used < ? AND turns_used < ?",
                    (now, self.plan.project, self.plan.budget.max_delegates, self.plan.budget.max_turns),
                )
                if b_cur.rowcount != 1:
                    row_b = self.coord._one("SELECT turns_used, delegates_used FROM p4_budget_usage WHERE project=?", self.plan.project)
                    if row_b and row_b["delegates_used"] >= self.plan.budget.max_delegates:
                        raise Denied("delegate budget exhausted")
                    raise Denied("turn budget exhausted")
                self.coord.db.execute(
                    "INSERT INTO p4_reservations VALUES (?,?,?,?,?,?,1,0,1,?,?,?)",
                    (
                        reservation_id,
                        self.plan.project,
                        child_task_id,
                        "delegation",
                        "active",
                        encode({"parent_task_id": parent_task_id, "coord_msg_id": coord_msg_id}),
                        os.getpid(),
                        now,
                        now,
                    ),
                )

            asg = None
            try:
                self.team.derive_child_scope(
                    self.plan.project,
                    parent_task_id,
                    parent_scope=parent_spec.task_scope,
                    requested_scope=child_spec.task_scope,
                    parent_required_limits=parent_spec.required_limits,
                    child_required_limits=child_spec.required_limits,
                    child_task_id=child_task_id,
                    child_worker=target_worker.worker,
                    parent_worker=parent_worker,
                    parent_session=parent_session,
                )
                asg = self.team.assign_role(
                    project=self.plan.project,
                    task_id=child_task_id,
                    role_id=child_spec.role_id,
                    target=target_worker,
                    target_session=target_session,
                    note=f"delegated from {parent_task_id}",
                )
                with self._tx():
                    r_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='committed', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    require(r_cur.rowcount == 1, "delegation reservation aborted or already consumed")
                    self.coord.propose(
                        parent_worker,
                        parent_session,
                        p_row["active_coord_msg_id"],
                        {"id": coord_msg_id, "target": target_worker.worker, "kind": "delegate", "body": payload_body},
                    )
                    t_cur = self.coord.db.execute(
                        "UPDATE p4_tasks SET dispatch_state='queued', attempt_index=1, active_coord_msg_id=?, "
                        "active_worker=?, active_assignment_id=?, active_epoch=?, updated_ns=? "
                        "WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                        (
                            coord_msg_id,
                            target_worker.worker,
                            asg.assignment_id,
                            asg.epoch,
                            now,
                            self.plan.project,
                            child_task_id,
                        ),
                    )
                    require(t_cur.rowcount == 1, "delegation task reservation missing")
            except BaseException:
                rolled_back = False
                with self._tx():
                    rb_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    if rb_cur.rowcount == 1:
                        rolled_back = True
                        self.coord.db.execute(
                            "UPDATE p4_tasks SET dispatch_state='waiting_deps', updated_ns=? "
                            "WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                            (time.time_ns(), self.plan.project, child_task_id),
                        )
                        self.coord.db.execute(
                            "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-1), "
                            "delegates_used=MAX(0, delegates_used-1), updated_ns=? WHERE project=?",
                            (time.time_ns(), self.plan.project),
                        )
                if rolled_back and asg is not None and not self.coord._task(self.plan.project, coord_msg_id):
                    try:
                        cur_asg = self.team.active_assignment(self.plan.project, child_task_id)
                        if cur_asg.assignment_id == asg.assignment_id:
                            self.team.revoke_assignment(
                                self.plan.project,
                                child_task_id,
                                actor=parent_worker.worker,
                                reason="rollback un-enqueued delegation reservation",
                                prior_exited_verified=True,
                                prior_exit_evidence="never_enqueued",
                            )
                    except Exception:
                        pass
                raise
        self._record_adjustment(
            child_task_id,
            "delegation",
            parent_worker.worker,
            "ALLOW",
            "bounded delegation accepted",
            {"parent": parent_task_id, "target": target_worker.worker, "coord_msg_id": coord_msg_id,
             "parent_revision": revision},
        )
        return coord_msg_id

    def send_peer_message(
        self,
        *,
        source_task_id: str,
        sender: Principal,
        sender_session: SessionRef,
        delivery_token: str,
        message_id: str,
        recipient: Principal,
        body: str,
    ) -> str:
        """Send a bounded peer message inside an active delivery window under atomic shared budgets."""
        ReworkController.check_peer_message_allowed(self, source_task_id)
        usage = self.budget_usage()
        require(usage["peer_messages_used"] < usage["max_peer_messages"], "peer message budget exhausted")
        require(usage["turns_used"] < usage["max_turns"], "turn budget exhausted")
        require(sender.project == self.plan.project and recipient.project == self.plan.project, "cross-project message forbidden")
        require(not self.coord._one("SELECT 1 FROM p4_tasks WHERE project=? AND task_id=?", self.plan.project, message_id),
                "message_id collides with existing task")

        source_row = self.task_state(source_task_id)
        self.team.verify_assignment_epoch(
            self.plan.project,
            source_task_id,
            expected_assignment_id=source_row["active_assignment_id"],
            expected_epoch=source_row["active_epoch"],
            worker=sender,
            session=sender_session,
        )

        # Ensure recipient session & read-only admission boundary are valid for receiving peer messages.
        rec_res = self.resources.get_member(self.plan.project, recipient.worker)
        require(
            rec_res.availability == "available" and rec_res.quota_status != "exhausted",
            "recipient unavailable or exhausted",
        )
        rec_session = rec_res.session
        rec_adapter = self.registry.resolve(rec_session)
        rec_profile = self.observe_profile(rec_adapter, rec_session)
        peer_role = self._peer_message_role_spec()
        self.team.define_role(peer_role)
        msg_scope = PermissionScope(
            self.plan.project,
            peer_role.allowed_tools,
            frozenset(),
            False,
            self.plan.project_scope.allowed_extensions,
            role=PEER_MESSAGE_ROLE,
            task_id=message_id,
        )
        effective_rec = intersect_scopes(self.plan.project_scope, msg_scope, rec_profile.scope)
        boundary = evaluate_task_admission_boundary(
            rec_profile,
            effective_scope=effective_rec,
            task_id=message_id,
            required_limits=frozenset(),
            required_tools=frozenset({"get_message"}),
            required_rel_paths=frozenset(),
            require_write=False,
            now_ns=time.time_ns(),
        )
        require(boundary.status == "PASS", boundary.reason)

        msg_spec = TaskSpec(
            task_id=message_id,
            role_id=PEER_MESSAGE_ROLE,
            objective=f"Deliver peer message {message_id} from {sender.worker}",
            task_scope=msg_scope,
            required_limits=frozenset(),
            required_tools=frozenset({"get_message"}),
            dependencies=(),
            require_independent_review=False,
            expected_artifact_id=None,
            approaches=(LocalApproach("peer_delivery", "read peer message", body),),
            max_attempts=1,
            preferred_worker=recipient.worker,
            kind="message",
            parent_task_id=source_task_id,
        )

        now = time.time_ns()
        reservation_id = uuid.uuid4().hex
        with _ReservationLock(self.path, reservation_id):
            # Stage 1: Atomically reserve budget and insert placeholder in p4_tasks + p4_reservations.
            with self._tx():
                require(now < self.plan.budget.deadline_ns, "goal deadline expired")
                require(
                    not self.coord._one("SELECT 1 FROM p4_tasks WHERE project=? AND task_id=?", self.plan.project, message_id)
                    and not self.coord._one("SELECT 1 FROM messages WHERE project=? AND message_id=?", self.plan.project, message_id),
                    "message_id collides with existing task",
                )
                src_asg = self.team.active_assignment(self.plan.project, source_task_id)
                require(
                    src_asg.assignment_id == source_row["active_assignment_id"]
                    and src_asg.epoch == source_row["active_epoch"]
                    and src_asg.worker == sender.worker,
                    "stale source assignment",
                )
                b_cur = self.coord.db.execute(
                    "UPDATE p4_budget_usage SET turns_used=turns_used+1, peer_messages_used=peer_messages_used+1, "
                    "updated_ns=? WHERE project=? AND peer_messages_used < ? AND turns_used < ?",
                    (now, self.plan.project, self.plan.budget.max_peer_messages, self.plan.budget.max_turns),
                )
                if b_cur.rowcount != 1:
                    row_b = self.coord._one("SELECT turns_used, peer_messages_used FROM p4_budget_usage WHERE project=?", self.plan.project)
                    if row_b and row_b["peer_messages_used"] >= self.plan.budget.max_peer_messages:
                        raise Denied("peer message budget exhausted")
                    raise Denied("turn budget exhausted")
                self.coord.db.execute(
                    "INSERT INTO p4_tasks VALUES (?,?,?,?,?,'reserving','idle','not_started','not_run',1,0,NULL,?,?,0,NULL,NULL,NULL,?)",
                    (
                        self.plan.project,
                        message_id,
                        encode(asdict(msg_spec)),
                        "message",
                        source_task_id,
                        recipient.worker,
                        "",
                        now,
                    ),
                )
                self.coord.db.execute(
                    "INSERT INTO p4_reservations VALUES (?,?,?,?,?,?,1,1,0,?,?,?)",
                    (
                        reservation_id,
                        self.plan.project,
                        message_id,
                        "peer_message",
                        "active",
                        encode({"source_task_id": source_task_id, "recipient": recipient.worker}),
                        os.getpid(),
                        now,
                        now,
                    ),
                )

            # Stage 2: Bind recipient assignment; Stage 3: Atomically commit reservation, enqueue message & link assignment.
            asg = None
            try:
                asg = self.team.assign_role(
                    project=self.plan.project,
                    task_id=message_id,
                    role_id=PEER_MESSAGE_ROLE,
                    target=recipient,
                    target_session=rec_session,
                    note=f"peer message from {source_task_id}",
                )
                with self._tx():
                    r_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='committed', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    require(r_cur.rowcount == 1, "peer message reservation aborted or already consumed")
                    msg = self.coord.send_from_active(
                        sender,
                        sender_session,
                        delivery_token,
                        message_id,
                        recipient.worker,
                        body,
                    )
                    t_cur = self.coord.db.execute(
                        "UPDATE p4_tasks SET dispatch_state='queued', active_coord_msg_id=?, "
                        "active_assignment_id=?, active_epoch=?, updated_ns=? "
                        "WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                        (msg, asg.assignment_id, asg.epoch, time.time_ns(), self.plan.project, message_id),
                    )
                    require(t_cur.rowcount == 1, "peer message task reservation missing")
                    self.coord.db.execute(
                        "UPDATE p4_tasks SET comm_state='exchanged', updated_ns=? WHERE project=? AND task_id=?",
                        (time.time_ns(), self.plan.project, source_task_id),
                    )
                    return msg
            except BaseException:
                rolled_back = False
                with self._tx():
                    rb_cur = self.coord.db.execute(
                        "UPDATE p4_reservations SET status='aborted', updated_ns=? "
                        "WHERE reservation_id=? AND project=? AND status='active'",
                        (time.time_ns(), reservation_id, self.plan.project),
                    )
                    if rb_cur.rowcount == 1:
                        rolled_back = True
                        self.coord.db.execute(
                            "DELETE FROM p4_tasks WHERE project=? AND task_id=? AND dispatch_state='reserving'",
                            (self.plan.project, message_id),
                        )
                        self.coord.db.execute(
                            "UPDATE p4_budget_usage SET turns_used=MAX(0, turns_used-1), "
                            "peer_messages_used=MAX(0, peer_messages_used-1), updated_ns=? WHERE project=?",
                            (time.time_ns(), self.plan.project),
                        )
                if rolled_back and asg is not None and not self.coord._task(self.plan.project, message_id):
                    try:
                        cur_asg = self.team.active_assignment(self.plan.project, message_id)
                        if cur_asg.assignment_id == asg.assignment_id:
                            self.team.revoke_assignment(
                                self.plan.project,
                                message_id,
                                actor=sender.worker,
                                reason="rollback un-enqueued peer message reservation",
                                prior_exited_verified=True,
                                prior_exit_evidence="never_enqueued",
                            )
                    except Exception:
                        pass
                raise

    def substitute_local_approach(
        self,
        task_id: str,
        *,
        actor: str = "orchestrator",
        failure_reason: str,
        now_ns: Optional[int] = None,
    ) -> LocalApproach:
        """Switch a failed/rejected task to the next bounded local approach atomically."""
        self._sync_from_coord()
        t = self._task_spec(task_id)
        ReworkController.require_not_terminal(self.coord.db, self.plan.project, task_id)
        if ReworkController._freeze_row(self.coord.db, self.plan.project) is not None:
            raise Denied("frozen rework task must use record_rework_failure and request_rework")
        row = self.task_state(task_id)
        require(row["exec_state"] != "unknown", "cannot substitute an unknown task before reconciliation")
        require(
            row["exec_state"] == "failed" or row["acceptance_state"] in ("changes_requested", "blocked"),
            "substitution requires failed execution or rejected review",
        )
        usage = self.budget_usage()
        require(usage["substitutions_used"] < usage["max_substitutions"], "substitution budget exhausted")
        require(usage["turns_used"] < usage["max_turns"], "turn budget exhausted")
        require(row["attempt_index"] < t.max_attempts, "max_attempts reached")
        next_idx = row["approach_index"] + 1
        require(next_idx < len(t.approaches), "no alternative local approach available")

        now = time.time_ns() if now_ns is None else now_ns
        require(now < self.plan.budget.deadline_ns, "goal deadline expired")
        next_ap = t.approaches[next_idx]
        with self._tx():
            now = time.time_ns() if now_ns is None else now_ns
            require(now < self.plan.budget.deadline_ns, "goal deadline expired")
            live_row = self.task_state(task_id)
            require(live_row["exec_state"] != "unknown", "cannot substitute an unknown task before reconciliation")
            require(
                live_row["exec_state"] == "failed" or live_row["acceptance_state"] in ("changes_requested", "blocked"),
                "substitution requires failed execution or rejected review",
            )
            require(live_row["attempt_index"] < t.max_attempts, "max_attempts reached")
            b_cur = self.coord.db.execute(
                "UPDATE p4_budget_usage SET substitutions_used=substitutions_used+1, updated_ns=? "
                "WHERE project=? AND substitutions_used < ? AND turns_used < ?",
                (now, self.plan.project, self.plan.budget.max_substitutions, self.plan.budget.max_turns),
            )
            if b_cur.rowcount != 1:
                row_b = self.coord._one("SELECT turns_used, substitutions_used FROM p4_budget_usage WHERE project=?", self.plan.project)
                if row_b and row_b["substitutions_used"] >= self.plan.budget.max_substitutions:
                    raise Denied("substitution budget exhausted")
                raise Denied("turn budget exhausted")
            t_cur = self.coord.db.execute(
                "UPDATE p4_tasks SET dispatch_state='ready', exec_state='not_started', acceptance_state='not_run', "
                "approach_index=?, active_coord_msg_id=NULL, updated_ns=? "
                "WHERE project=? AND task_id=? AND approach_index=? "
                "AND (exec_state='failed' OR acceptance_state IN ('changes_requested','blocked'))",
                (next_idx, now, self.plan.project, task_id, live_row["approach_index"]),
            )
            require(t_cur.rowcount == 1, "concurrent substitution conflict")
        self._record_adjustment(
            task_id,
            "local_approach_substitution",
            actor,
            "ALLOW",
            failure_reason,
            {
                "previous_approach": t.approaches[row["approach_index"]].approach_id,
                "next_approach": next_ap.approach_id,
                "permissions_unchanged": True,
                "goal_unchanged": True,
            },
        )
        return next_ap

    def mark_review_rejected(
        self,
        task_id: str,
        *,
        verdict: str,
        reason: str,
        actor: str = "reviewer",
    ) -> None:
        require(verdict in ("changes_requested", "blocked"), "invalid rejection verdict")
        now = time.time_ns()
        with self._tx():
            self.coord.db.execute(
                "UPDATE p4_tasks SET acceptance_state=?, updated_ns=? WHERE project=? AND task_id=?",
                (verdict, now, self.plan.project, task_id),
            )
        self._record_adjustment(task_id, "review_rejected", actor, "BLOCKED", reason, {"verdict": verdict})

    def freeze_gate_requirements(
        self,
        task_id: str,
        *,
        contract_version: str,
        expected_source_revision_sha: str,
        expected_config_sha256: str,
        test_plan_sha256: str,
        criteria_specs: Iterable[CriterionSpec],
        require_independent_review: bool = True,
        frozen_by_host: str = "host",
    ) -> None:
        """Host-only persistence of immutable A11 gate requirements for a task."""
        self._task_spec(task_id)
        with self._tx():
            freeze_task_requirements(
                self.coord.db,
                project=self.plan.project,
                task_id=task_id,
                contract_version=contract_version,
                expected_source_revision_sha=expected_source_revision_sha,
                expected_config_sha256=expected_config_sha256,
                test_plan_sha256=test_plan_sha256,
                criteria_specs=tuple(criteria_specs),
                require_independent_review=require_independent_review,
                frozen_by_host=frozen_by_host,
                expected_host_worker=self.plan.host_worker,
            )

    def record_trusted_gate_receipt(
        self,
        task_id: str,
        *,
        receipt_kind: str,
        receipt_key: str,
        expected_sha256: str,
        detail: Mapping[str, Any],
        recorded_by_host: str = "host",
    ) -> None:
        """Host-only persistence of trusted test/evidence/review receipts independent of task submission."""
        self._task_spec(task_id)
        with self._tx():
            record_trusted_receipt(
                self.coord.db,
                project=self.plan.project,
                task_id=task_id,
                receipt_kind=receipt_kind,
                receipt_key=receipt_key,
                expected_sha256=expected_sha256,
                detail=detail,
                recorded_by_host=recorded_by_host,
                expected_host_worker=self.plan.host_worker,
            )

    def accept_task(
        self,
        task_id: str,
        *,
        test_evidence_sha256: str,
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
    ) -> Dict[str, Any]:
        """Objective acceptance gate: requires completed execution, host test digest, disk hash, and non-self review."""
        if has_frozen_requirements(self.coord.db, self.plan.project, task_id):
            raise Denied("task has frozen A11 requirements; direct accept_task bypass forbidden")
        return self._accept_task_internal(
            task_id,
            test_evidence_sha256=test_evidence_sha256,
            artifact_id=artifact_id,
            delegated_review=delegated_review,
        )

    def accept_task_with_gate(
        self,
        task_id: str,
        *,
        submission_id: str,
        contract_version: str,
        source_revision_sha: str,
        config_sha256: str,
        criteria_results: Iterable[CriterionResult],
        test_bundle: TestEvidenceBundle,
        review_attestation: Optional[ReviewAttestation],
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
        evidence_refs: Iterable[str] = (),
    ) -> Tuple[Dict[str, Any], GateEvaluationRecord]:
        """P5-1 (A11) governed acceptance entrypoint: forbids bypassing active A12 rework revalidation."""
        ReworkController.require_direct_gate_allowed(self.coord.db, self.plan.project, task_id)
        return self._accept_task_with_gate_internal(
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
        )

    def _accept_task_with_gate_internal(
        self,
        task_id: str,
        *,
        submission_id: str,
        contract_version: str,
        source_revision_sha: str,
        config_sha256: str,
        criteria_results: Iterable[CriterionResult],
        test_bundle: TestEvidenceBundle,
        review_attestation: Optional[ReviewAttestation],
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
        evidence_refs: Iterable[str] = (),
        on_approved_in_tx: Optional[Callable[[], None]] = None,
    ) -> Tuple[Dict[str, Any], GateEvaluationRecord]:
        """Internal A11 acceptance commit entrypoint shared with A12 revalidation."""
        accepted_row: Dict[str, Any] = {}

        def _commit_in_tx() -> None:
            nonlocal accepted_row
            accepted_row = self._accept_task_internal(
                task_id,
                test_evidence_sha256=test_bundle.report_sha256,
                artifact_id=artifact_id,
                delegated_review=delegated_review,
                in_tx=True,
            )
            if on_approved_in_tx is not None:
                on_approved_in_tx()
            elif ReworkController._freeze_row(self.coord.db, self.plan.project) is not None:
                fin_now = time.time_ns()
                ReworkController._ensure_task_row(self.coord.db, self.plan.project, task_id, fin_now)
                self.coord.db.execute(
                    "UPDATE p5_rework_tasks SET rework_state='ACCEPTED', blocked_reason='', updated_ns=? "
                    "WHERE project=? AND task_id=?",
                    (fin_now, self.plan.project, task_id),
                )

        gate_rec = AcceptanceGate.evaluate_and_record(
            self,
            task_id=task_id,
            submission_id=submission_id,
            contract_version=contract_version,
            source_revision_sha=source_revision_sha,
            config_sha256=config_sha256,
            criteria_results=tuple(criteria_results),
            test_bundle=test_bundle,
            review_attestation=review_attestation,
            artifact_id=artifact_id,
            delegated_review=delegated_review,
            evidence_refs=tuple(evidence_refs),
            commit_in_tx=_commit_in_tx,
        )
        return accepted_row, gate_rec

    def _accept_task_internal(
        self,
        task_id: str,
        *,
        test_evidence_sha256: str,
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
        in_tx: bool = False,
    ) -> Dict[str, Any]:
        """Internal acceptance commit path after P4 or A11 gate checks."""
        if not in_tx:
            self._sync_from_coord()
        require(valid_hash(test_evidence_sha256), "valid 64-hex test_evidence_sha256 required")
        t = self._task_spec(task_id)
        row = self.task_state(task_id)
        require(row["exec_state"] == "completed", "task execution not completed")
        if t.kind == "message":
            read_ev = self.coord._one(
                "SELECT 1 FROM coord_mailbox_events WHERE project=? AND message_id=? "
                "AND operation='read' AND actor=? LIMIT 1",
                self.plan.project,
                row["active_coord_msg_id"],
                row["active_worker"],
            )
            require(read_ev is not None, "peer message recipient read receipt required")

        art_id = artifact_id if artifact_id is not None else t.expected_artifact_id
        version = None
        content_sha = None
        if art_id is not None:
            snap = self.team.sm._row_to_snapshot(self.team.sm._artifact_row(self.plan.project, art_id))
            require(
                self.team.sm._active_intent(self.plan.project, art_id) is None,
                "artifact has unresolved write intent",
            )
            root = self.team.sm._project_root(self.plan.project)
            _, path = _validate_rel_path(root, snap.rel_path)
            require(
                path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == snap.content_sha256,
                "artifact disk content drift",
            )
            if t.require_independent_review:
                require(
                    self.team.has_approved_independent_review(
                        self.plan.project,
                        task_id,
                        art_id,
                        snap.version,
                        expected_sha256=snap.content_sha256,
                    ),
                    "missing approved independent review for latest artifact revision",
                )
            version = snap.version
            content_sha = snap.content_sha256

        now = time.time_ns()
        tx_ctx = nullcontext() if in_tx else self._tx()
        with tx_ctx:
            if delegated_review is not None:
                review_tid, review_id, evidence = delegated_review
                spec = self._task_spec(review_tid)
                reviewer = self.task_state(review_tid)
                require(t.require_independent_review and art_id == t.expected_artifact_id and art_id is not None
                        and spec.kind == "delegate" and spec.parent_task_id == task_id
                        and spec.expected_artifact_id is None and not spec.require_independent_review
                        and reviewer["exec_state"] == "completed" and valid_hash(evidence)
                        and reviewer["acceptance_state"] == self.task_state(task_id)["acceptance_state"] == "not_run"
                        and self._revision_matches(self.team, art_id, version, content_sha)
                        and self._delegated_revision_matches(self.team, spec, reviewer["active_coord_msg_id"]),
                        "invalid delegated review acceptance")
                require(self.coord._one(
                    "SELECT 1 FROM tw_reviews WHERE project=? AND task_id=? AND review_id=? AND artifact_id=? "
                    "AND version=? AND content_sha256=? AND reviewer_worker=? AND author_worker=? AND verdict='approved'",
                    self.plan.project, task_id, review_id, art_id, version, content_sha,
                    reviewer["active_worker"], row["active_worker"],
                ), "delegated review does not match revision")
                self.coord.db.execute(
                    "UPDATE p4_tasks SET acceptance_state='approved', test_evidence_sha256=?, updated_ns=? "
                    "WHERE project=? AND task_id=?", (evidence, now, self.plan.project, review_tid),
                )
            self.coord.db.execute(
                "UPDATE p4_tasks SET acceptance_state='approved', accepted_version=?, accepted_sha256=?, "
                "test_evidence_sha256=?, updated_ns=? WHERE project=? AND task_id=?",
                (version, content_sha, test_evidence_sha256, now, self.plan.project, task_id),
            )
            # Mark goal completed if all tasks are approved.
            pending = self.coord._one(
                "SELECT 1 FROM p4_tasks WHERE project=? AND acceptance_state!='approved' LIMIT 1",
                self.plan.project,
            )
            if not pending:
                self.coord.db.execute(
                    "UPDATE p4_goals SET state='completed', updated_ns=? WHERE project=?",
                    (now, self.plan.project),
                )
        return self.task_state(task_id)

    def freeze_rework_budget(
        self,
        spec: ReworkBudgetSpec,
        *,
        frozen_by_host: str = "host",
        now_ns: Optional[int] = None,
        required_tests_by_task: Optional[Mapping[str, Tuple[Iterable[str], Iterable[str]]]] = None,
    ) -> None:
        """Freeze bounded rework & review/regression reservation budget before first dispatch."""
        ReworkController.freeze_budget(
            self,
            spec,
            frozen_by_host=frozen_by_host,
            now_ns=now_ns,
            required_tests_by_task=required_tests_by_task,
        )

    def record_rework_failure(
        self,
        task_id: str,
        *,
        reason: str,
        gate_id: str = "",
        now_ns: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Record evaluation failure and transition to REWORK_PENDING, BLOCKED, or EXHAUSTED."""
        return ReworkController.record_evaluation_failure(self, task_id, reason=reason, gate_id=gate_id, now_ns=now_ns)

    def request_rework(self, req: ReworkRequest, *, now_ns: Optional[int] = None) -> ReworkRecord:
        """Request bounded rework after verifying frozen budgets, reservations, and affected tests."""
        return ReworkController.request_rework(self, req, now_ns=now_ns)

    def revalidate_rework_with_gate(
        self,
        task_id: str,
        **kwargs: Any,
    ) -> Tuple[Dict[str, Any], GateEvaluationRecord]:
        """Revalidate reworked task via A11 AcceptanceGate with mandatory affected tests and regressions."""
        return ReworkController.revalidate_with_gate(self, task_id, **kwargs)

    def rework_status(self, task_id: str) -> Dict[str, Any]:
        """Return current persisted rework state and monotonic counters for task_id."""
        return ReworkController.get_task_status(self.coord.db, self.plan.project, task_id)
