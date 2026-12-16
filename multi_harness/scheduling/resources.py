"""P4 resource-aware scheduling registry and deterministic candidate selection."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Tuple

from ..adapter import SessionRef
from ..admission import Denied
from ..message_store import Principal
from ..permission_boundary import (
    NativePermissionProfile,
    PermissionScope,
    evaluate_task_admission_boundary,
    intersect_scopes,
)
from ..registry import AdapterRegistry


AVAILABILITIES = ("available", "draining", "paused", "unavailable")
QUOTA_STATUSES = ("abundant", "normal", "low", "exhausted", "unknown")
QUOTA_SOURCES = ("operator_manual", "unknown")
DISPATCH_ROLE_TAGS = ("lead", "support", "peer")
QUOTA_RANK = {"abundant": 3, "normal": 2, "unknown": 1, "low": 0, "exhausted": -1}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS p4_member_resources (
 project TEXT NOT NULL,
 worker TEXT NOT NULL,
 harness TEXT NOT NULL,
 runner TEXT NOT NULL,
 native_id TEXT NOT NULL,
 availability TEXT NOT NULL CHECK(availability IN ('available', 'draining', 'paused', 'unavailable')),
 quota_status TEXT NOT NULL CHECK(quota_status IN ('abundant', 'normal', 'low', 'exhausted', 'unknown')),
 quota_source TEXT NOT NULL CHECK(quota_source IN ('operator_manual', 'unknown')),
 quota_note TEXT NOT NULL,
 quota_updated_ns INTEGER NOT NULL,
 priority INTEGER NOT NULL,
 role_affinity_json TEXT NOT NULL,
 dispatch_role_tag TEXT NOT NULL CHECK(dispatch_role_tag IN ('lead', 'support', 'peer')),
 provider_quota_observable INTEGER NOT NULL DEFAULT 0 CHECK(provider_quota_observable = 0),
 updated_by TEXT NOT NULL,
 updated_ns INTEGER NOT NULL,
 PRIMARY KEY(project, worker),
 UNIQUE(harness, runner, native_id)
);
CREATE TABLE IF NOT EXISTS p4_resource_audit (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 project TEXT NOT NULL,
 task_id TEXT,
 worker TEXT,
 event_type TEXT NOT NULL,
 actor TEXT NOT NULL,
 decision TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 in_flight_leases_untouched INTEGER NOT NULL DEFAULT 1,
 permissions_unchanged INTEGER NOT NULL DEFAULT 1,
 budget_unchanged INTEGER NOT NULL DEFAULT 1,
 at_ns INTEGER NOT NULL
);
"""


def _ident(value: str, label: str = "identifier") -> str:
    if type(value) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value):
        raise ValueError(f"invalid {label}")
    return value


def _check_priority(priority: int) -> int:
    if type(priority) is not int or not -1000 <= priority <= 1000:
        raise ValueError("priority must be an integer in [-1000, 1000]")
    return priority


def _normalize_affinity(
    affinity: Optional[Mapping[str, int]],
) -> Tuple[Tuple[str, int], ...]:
    if not affinity:
        return ()
    items = []
    for role_id, score in affinity.items():
        items.append((_ident(role_id, "role_id"), _check_priority(score)))
    return tuple(sorted(items))


@dataclass(frozen=True)
class MemberResource:
    project: str
    worker: str
    harness: str
    runner: str
    native_id: str
    availability: str
    quota_status: str
    quota_source: str
    quota_note: str
    quota_updated_ns: int
    priority: int
    role_affinity: Tuple[Tuple[str, int], ...]
    dispatch_role_tag: str
    provider_quota_observable: bool
    updated_by: str
    updated_ns: int

    @property
    def session(self) -> SessionRef:
        return SessionRef(self.harness, self.runner, self.project, self.native_id)

    def effective_priority(self, role_id: str) -> int:
        for aff_role, score in self.role_affinity:
            if aff_role == role_id:
                return score
        return self.priority


@dataclass(frozen=True)
class CandidateRejection:
    worker: str
    category: str
    reason: str


@dataclass(frozen=True)
class SelectionDecision:
    project: str
    task_id: str
    role_id: str
    selected_worker: Optional[str]
    selected_session: Optional[SessionRef]
    effective_priority: Optional[int]
    eligible_workers: Tuple[str, ...]
    rejections: Tuple[CandidateRejection, ...]
    reason: str
    at_ns: int


class ResourceRegistry:
    """Persistent operator-adjustable availability, manual quota, and priority registry."""

    def __init__(self, db_path: Path):
        self.path = Path(db_path)
        if self.path.is_symlink():
            raise PermissionError("resource registry database cannot be a symlink")
        self.db = sqlite3.connect(str(self.path), isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        try:
            with self._tx():
                for stmt in _SCHEMA.split(";"):
                    if stmt.strip():
                        self.db.execute(stmt)
        except BaseException:
            self.db.close()
            raise

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> ResourceRegistry:
        return self

    def __exit__(self, *args) -> None:
        self.close()

    @contextmanager
    def _tx(self):
        if self.db.in_transaction:
            yield
            return
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def _row_to_member(self, row: sqlite3.Row) -> MemberResource:
        raw_aff = json.loads(row["role_affinity_json"])
        aff = tuple((str(k), int(v)) for k, v in sorted(raw_aff.items()))
        return MemberResource(
            project=row["project"],
            worker=row["worker"],
            harness=row["harness"],
            runner=row["runner"],
            native_id=row["native_id"],
            availability=row["availability"],
            quota_status=row["quota_status"],
            quota_source=row["quota_source"],
            quota_note=row["quota_note"],
            quota_updated_ns=row["quota_updated_ns"],
            priority=row["priority"],
            role_affinity=aff,
            dispatch_role_tag=row["dispatch_role_tag"],
            provider_quota_observable=bool(row["provider_quota_observable"]),
            updated_by=row["updated_by"],
            updated_ns=row["updated_ns"],
        )

    def _audit(
        self,
        project: str,
        *,
        task_id: Optional[str],
        worker: Optional[str],
        event_type: str,
        actor: str,
        decision: str,
        detail: Mapping[str, Any],
    ) -> None:
        self.db.execute(
            "INSERT INTO p4_resource_audit(project, task_id, worker, event_type, actor, "
            "decision, detail_json, in_flight_leases_untouched, permissions_unchanged, "
            "budget_unchanged, at_ns) VALUES (?,?,?,?,?,?,?,1,1,1,?)",
            (
                project,
                task_id,
                worker,
                event_type,
                actor,
                decision,
                json.dumps(detail, sort_keys=True, separators=(",", ":")),
                time.time_ns(),
            ),
        )

    def _validate_quota(
        self,
        quota_status: str,
        quota_source: str,
        quota_note: str,
    ) -> Tuple[str, str, str]:
        if quota_status not in QUOTA_STATUSES:
            raise ValueError(f"invalid quota_status: {quota_status}")
        if quota_source not in QUOTA_SOURCES:
            raise ValueError(
                "invalid quota_source; provider quotas are not observable and must be 'operator_manual' or 'unknown'"
            )
        if quota_status != "unknown" and quota_source != "operator_manual":
            raise ValueError("non-unknown quota_status requires quota_source='operator_manual'")
        if type(quota_note) is not str or len(quota_note.encode("utf-8")) > 512:
            raise ValueError("invalid quota_note")
        return quota_status, quota_source, quota_note.strip()

    def register_member(
        self,
        member: Principal,
        session: SessionRef,
        *,
        operator: str = "operator",
        availability: str = "available",
        quota_status: str = "unknown",
        quota_source: str = "unknown",
        quota_note: str = "",
        priority: int = 0,
        role_affinity: Optional[Mapping[str, int]] = None,
        dispatch_role_tag: str = "peer",
    ) -> MemberResource:
        _ident(member.project, "project")
        _ident(member.worker, "worker")
        _ident(operator, "operator")
        if session.project != member.project:
            raise PermissionError("cross-project member resource registration forbidden")
        if availability not in AVAILABILITIES:
            raise ValueError(f"invalid availability: {availability}")
        if dispatch_role_tag not in DISPATCH_ROLE_TAGS:
            raise ValueError(f"invalid dispatch_role_tag: {dispatch_role_tag}")
        q_status, q_source, q_note = self._validate_quota(quota_status, quota_source, quota_note)
        prio = _check_priority(priority)
        aff = _normalize_affinity(role_affinity)
        now = time.time_ns()
        with self._tx():
            self.db.execute(
                "INSERT OR REPLACE INTO p4_member_resources VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?)",
                (
                    member.project,
                    member.worker,
                    session.harness,
                    session.runner,
                    session.native_id,
                    availability,
                    q_status,
                    q_source,
                    q_note,
                    now,
                    prio,
                    json.dumps(dict(aff), sort_keys=True),
                    dispatch_role_tag,
                    operator,
                    now,
                ),
            )
            self._audit(
                member.project,
                task_id=None,
                worker=member.worker,
                event_type="member_resource_registered",
                actor=operator,
                decision="ALLOW",
                detail={
                    "availability": availability,
                    "quota_status": q_status,
                    "quota_source": q_source,
                    "priority": prio,
                    "dispatch_role_tag": dispatch_role_tag,
                },
            )
        return self.get_member(member.project, member.worker)

    def update_member(
        self,
        project: str,
        worker: str,
        *,
        operator: str,
        availability: Optional[str] = None,
        quota_status: Optional[str] = None,
        quota_source: Optional[str] = None,
        quota_note: Optional[str] = None,
        priority: Optional[int] = None,
        role_affinity: Optional[Mapping[str, int]] = None,
        dispatch_role_tag: Optional[str] = None,
    ) -> MemberResource:
        """Update dispatch preferences/availability/manual quota without touching leases, roles, or budgets."""
        _ident(project, "project")
        _ident(worker, "worker")
        _ident(operator, "operator")
        with self._tx():
            current = self.get_member(project, worker)
            new_avail = current.availability if availability is None else availability
            if new_avail not in AVAILABILITIES:
                raise ValueError(f"invalid availability: {new_avail}")
            new_tag = current.dispatch_role_tag if dispatch_role_tag is None else dispatch_role_tag
            if new_tag not in DISPATCH_ROLE_TAGS:
                raise ValueError(f"invalid dispatch_role_tag: {new_tag}")
            new_q_status = current.quota_status if quota_status is None else quota_status
            if quota_source is not None:
                new_q_source = quota_source
            elif quota_status is not None:
                new_q_source = "unknown" if new_q_status == "unknown" else "operator_manual"
            else:
                new_q_source = current.quota_source
            new_q_note = current.quota_note if quota_note is None else quota_note
            q_status, q_source, q_note = self._validate_quota(new_q_status, new_q_source, new_q_note)
            new_prio = current.priority if priority is None else _check_priority(priority)
            new_aff = current.role_affinity if role_affinity is None else _normalize_affinity(role_affinity)
            now = time.time_ns()
            q_updated = (
                now
                if (quota_status is not None or quota_source is not None or quota_note is not None)
                else current.quota_updated_ns
            )
            self.db.execute(
                "UPDATE p4_member_resources SET availability=?, quota_status=?, quota_source=?, "
                "quota_note=?, quota_updated_ns=?, priority=?, role_affinity_json=?, "
                "dispatch_role_tag=?, updated_by=?, updated_ns=? WHERE project=? AND worker=?",
                (
                    new_avail,
                    q_status,
                    q_source,
                    q_note,
                    q_updated,
                    new_prio,
                    json.dumps(dict(new_aff), sort_keys=True),
                    new_tag,
                    operator,
                    now,
                    project,
                    worker,
                ),
            )
            self._audit(
                project,
                task_id=None,
                worker=worker,
                event_type="member_resource_updated",
                actor=operator,
                decision="ALLOW",
                detail={
                    "availability": new_avail,
                    "quota_status": q_status,
                    "quota_source": q_source,
                    "priority": new_prio,
                    "dispatch_role_tag": new_tag,
                },
            )
        return self.get_member(project, worker)

    def set_lead_support(
        self,
        project: str,
        *,
        lead_workers: Iterable[str],
        support_workers: Iterable[str],
        operator: str,
        lead_priority: int = 100,
        support_priority: int = 20,
        role_affinities: Optional[Mapping[str, Mapping[str, int]]] = None,
        note: str = "",
    ) -> Tuple[MemberResource, ...]:
        """Rebalance lead/support dispatch priorities for future dispatches only."""
        _ident(project, "project")
        _ident(operator, "operator")
        leads = tuple(_ident(w, "worker") for w in lead_workers)
        supports = tuple(_ident(w, "worker") for w in support_workers)
        if set(leads) & set(supports):
            raise ValueError("worker cannot be both lead and support")
        updated = []
        aff_map = role_affinities or {}
        with self._tx():
            for w in leads:
                updated.append(
                    self.update_member(
                        project,
                        w,
                        operator=operator,
                        priority=lead_priority,
                        dispatch_role_tag="lead",
                        role_affinity=aff_map.get(w),
                        quota_note=note or None,
                    )
                )
            for w in supports:
                updated.append(
                    self.update_member(
                        project,
                        w,
                        operator=operator,
                        priority=support_priority,
                        dispatch_role_tag="support",
                        role_affinity=aff_map.get(w),
                        quota_note=note or None,
                    )
                )
            self._audit(
                project,
                task_id=None,
                worker=None,
                event_type="lead_support_rebalanced",
                actor=operator,
                decision="ALLOW",
                detail={"leads": list(leads), "supports": list(supports), "note": note},
            )
        return tuple(updated)

    def get_member(self, project: str, worker: str) -> MemberResource:
        row = self.db.execute(
            "SELECT * FROM p4_member_resources WHERE project=? AND worker=?",
            (_ident(project, "project"), _ident(worker, "worker")),
        ).fetchone()
        if not row:
            raise KeyError(f"unregistered resource member {project}/{worker}")
        return self._row_to_member(row)

    def list_members(self, project: str) -> Tuple[MemberResource, ...]:
        rows = self.db.execute(
            "SELECT * FROM p4_member_resources WHERE project=? ORDER BY priority DESC, worker ASC",
            (_ident(project, "project"),),
        ).fetchall()
        return tuple(self._row_to_member(r) for r in rows)

    def audit_events(self, project: str) -> Tuple[Dict[str, Any], ...]:
        rows = self.db.execute(
            "SELECT * FROM p4_resource_audit WHERE project=? ORDER BY seq",
            (_ident(project, "project"),),
        ).fetchall()
        return tuple(dict(r) for r in rows)

    def select_candidate(
        self,
        *,
        project: str,
        task_id: str,
        role_id: str,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        required_limits: Iterable[str],
        required_tools: Iterable[str],
        registry: AdapterRegistry,
        observe_profile: Callable[[Any, SessionRef], NativePermissionProfile],
        preferred_worker: Optional[str] = None,
        exclude_workers: Iterable[str] = (),
        exclude_native_ids: Iterable[str] = (),
        active_load: Optional[Mapping[str, int]] = None,
        now_ns: Optional[int] = None,
        actor: str = "scheduler",
    ) -> SelectionDecision:
        """Hard gates (assignment/membership/human/availability/quota/native boundary) always precede priority."""
        _ident(project, "project")
        _ident(task_id, "task_id")
        _ident(role_id, "role_id")
        excluded_w = set(exclude_workers)
        excluded_nid = set(exclude_native_ids)
        req_limits = frozenset(required_limits)
        req_tools = frozenset(required_tools)
        loads = dict(active_load or {})
        now = time.time_ns() if now_ns is None else now_ns

        members = self.list_members(project)
        active_asg = self.db.execute(
            "SELECT worker, harness, runner, native_id, role_id FROM tw_assignments "
            "WHERE project=? AND task_id=? AND state='active'",
            (project, task_id),
        ).fetchone()
        role_row = self.db.execute(
            "SELECT * FROM tw_roles WHERE project=? AND role_id=?",
            (project, role_id),
        ).fetchone()
        if not role_row:
            raise KeyError(f"unknown role {role_id}")
        role_scope = PermissionScope(
            project=project,
            allowed_tools=frozenset(json.loads(role_row["allowed_tools"])),
            allowed_rel_paths=frozenset(json.loads(role_row["allowed_paths"])),
            allow_write=bool(role_row["allow_write"]),
            allowed_extensions=project_scope.allowed_extensions,
            role=role_id,
            task_id=task_id,
        )

        rejections = []
        eligible = []
        for m in members:
            if active_asg is not None and (
                m.worker != active_asg["worker"]
                or (m.harness, m.runner, m.native_id)
                != (active_asg["harness"], active_asg["runner"], active_asg["native_id"])
            ):
                rejections.append(
                    CandidateRejection(m.worker, "assignment_lock", "task locked to active assignment")
                )
                continue

            coord_row = self.db.execute(
                "SELECT harness, runner, native_id, human FROM coord_members WHERE project=? AND worker=?",
                (project, m.worker),
            ).fetchone()
            sm_row = self.db.execute(
                "SELECT harness, runner, native_id FROM sm_members WHERE project=? AND worker=?",
                (project, m.worker),
            ).fetchone()
            if (
                not coord_row
                or not sm_row
                or (coord_row["harness"], coord_row["runner"], coord_row["native_id"])
                != (m.harness, m.runner, m.native_id)
                or (sm_row["harness"], sm_row["runner"], sm_row["native_id"])
                != (m.harness, m.runner, m.native_id)
            ):
                rejections.append(
                    CandidateRejection(m.worker, "membership", "member or session mismatch in ledger")
                )
                continue

            if coord_row["human"]:
                rejections.append(CandidateRejection(m.worker, "human_takeover", "member under human takeover"))
                continue

            if m.worker in excluded_w or m.native_id in excluded_nid:
                rejections.append(CandidateRejection(m.worker, "excluded", "excluded by review or caller constraint"))
                continue

            if m.availability != "available":
                rejections.append(
                    CandidateRejection(m.worker, "availability", f"availability={m.availability}")
                )
                continue

            if m.quota_status == "exhausted":
                rejections.append(
                    CandidateRejection(m.worker, "quota", "manual quota_status=exhausted")
                )
                continue

            in_flight = self.db.execute(
                "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? "
                "AND phase IN ('pending', 'leased', 'submitting', 'busy', 'unknown') LIMIT 1",
                (project, m.worker),
            ).fetchone()
            if in_flight:
                rejections.append(
                    CandidateRejection(m.worker, "busy", "worker already owns an in-flight or unknown task")
                )
                continue

            try:
                adapter = registry.resolve(m.session)
                profile = observe_profile(adapter, m.session)
                if not isinstance(profile, NativePermissionProfile):
                    raise Denied("invalid native permission profile")
                if profile.session != m.session or profile.harness != m.harness:
                    raise Denied("native profile session mismatch")
                effective = intersect_scopes(project_scope, role_scope, task_scope, profile.scope)
                boundary = evaluate_task_admission_boundary(
                    profile,
                    effective_scope=effective,
                    task_id=task_id,
                    required_limits=req_limits,
                    required_tools=req_tools,
                    required_rel_paths=task_scope.allowed_rel_paths,
                    require_write=task_scope.allow_write,
                    now_ns=now,
                )
                if boundary.status != "PASS":
                    rejections.append(
                        CandidateRejection(m.worker, "permission_boundary", boundary.reason)
                    )
                    continue
            except Exception as exc:
                rejections.append(
                    CandidateRejection(m.worker, "permission_probe", str(exc) or type(exc).__name__)
                )
                continue

            eligible.append(m)

        if not eligible:
            decision = SelectionDecision(
                project=project,
                task_id=task_id,
                role_id=role_id,
                selected_worker=None,
                selected_session=None,
                effective_priority=None,
                eligible_workers=(),
                rejections=tuple(rejections),
                reason="no eligible member satisfied hard capability, permission, availability, and quota gates",
                at_ns=now,
            )
            with self._tx():
                self._audit(
                    project,
                    task_id=task_id,
                    worker=None,
                    event_type="candidate_selection",
                    actor=actor,
                    decision="BLOCKED",
                    detail={
                        "role_id": role_id,
                        "rejections": [
                            {"worker": r.worker, "category": r.category, "reason": r.reason}
                            for r in rejections
                        ],
                    },
                )
            return decision

        eligible.sort(
            key=lambda m: (
                -m.effective_priority(role_id),
                -QUOTA_RANK[m.quota_status],
                0 if m.worker == preferred_worker else 1,
                loads.get(m.worker, 0),
                m.worker,
            )
        )
        chosen = eligible[0]
        decision = SelectionDecision(
            project=project,
            task_id=task_id,
            role_id=role_id,
            selected_worker=chosen.worker,
            selected_session=chosen.session,
            effective_priority=chosen.effective_priority(role_id),
            eligible_workers=tuple(m.worker for m in eligible),
            rejections=tuple(rejections),
            reason=f"selected by priority={chosen.effective_priority(role_id)} quota={chosen.quota_status}",
            at_ns=now,
        )
        with self._tx():
            self._audit(
                project,
                task_id=task_id,
                worker=chosen.worker,
                event_type="candidate_selection",
                actor=actor,
                decision="ALLOW",
                detail={
                    "role_id": role_id,
                    "eligible": list(decision.eligible_workers),
                    "effective_priority": decision.effective_priority,
                    "quota_status": chosen.quota_status,
                    "rejections": [
                        {"worker": r.worker, "category": r.category, "reason": r.reason}
                        for r in rejections
                    ],
                },
            )
        return decision
