"""P4 non-overlapping team workspace: dynamic roles, assignments, handoffs, and independent review."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Iterable, Optional, Tuple
import uuid

from .adapter import SessionRef
from .message_store import Principal
from .permission_boundary import PermissionScope, intersect_scopes
from .shared_memory import SharedMemoryStore

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tw_meta (
 key TEXT PRIMARY KEY,
 value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tw_roles (
 project TEXT NOT NULL,
 role_id TEXT NOT NULL,
 responsibilities TEXT NOT NULL,
 allowed_tools TEXT NOT NULL,
 allowed_paths TEXT NOT NULL,
 allow_write INTEGER NOT NULL CHECK(allow_write IN (0, 1)),
 requires_independent_review INTEGER NOT NULL CHECK(requires_independent_review IN (0, 1)),
 created_ns INTEGER NOT NULL,
 PRIMARY KEY(project, role_id)
);
CREATE TABLE IF NOT EXISTS tw_assignments (
 assignment_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 role_id TEXT NOT NULL,
 worker TEXT NOT NULL,
 harness TEXT NOT NULL,
 runner TEXT NOT NULL,
 native_id TEXT NOT NULL,
 epoch INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active', 'handed_off', 'completed', 'revoked')),
 prior_exit_evidence TEXT NOT NULL,
 handoff_note TEXT NOT NULL,
 created_ns INTEGER NOT NULL,
 ended_ns INTEGER,
 FOREIGN KEY(project, role_id) REFERENCES tw_roles(project, role_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tw_active_assignment
 ON tw_assignments(project, task_id)
 WHERE state = 'active';
CREATE TABLE IF NOT EXISTS tw_reviews (
 review_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 artifact_id TEXT NOT NULL,
 version INTEGER NOT NULL,
 author_worker TEXT NOT NULL,
 reviewer_worker TEXT NOT NULL,
 verdict TEXT NOT NULL CHECK(verdict IN ('approved', 'changes_requested', 'blocked')),
 summary TEXT NOT NULL,
 content_sha256 TEXT NOT NULL,
 at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tw_audit (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 project TEXT NOT NULL,
 task_id TEXT,
 assignment_id TEXT,
 epoch INTEGER,
 event_type TEXT NOT NULL,
 actor_worker TEXT NOT NULL,
 decision TEXT NOT NULL,
 detail TEXT NOT NULL,
 native_write_revoked INTEGER NOT NULL DEFAULT 0,
 at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tw_delegations (
 delegation_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 parent_task_id TEXT NOT NULL,
 child_task_id TEXT NOT NULL,
 parent_worker TEXT NOT NULL,
 child_worker TEXT NOT NULL,
 parent_epoch INTEGER NOT NULL,
 granted_scope_json TEXT NOT NULL,
 inherited_limits_json TEXT NOT NULL,
 created_ns INTEGER NOT NULL
);
"""


def _id(value: str) -> str:
    if type(value) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value):
        raise ValueError("invalid identifier")
    return value


@dataclass(frozen=True)
class RoleSpec:
    project: str
    role_id: str
    responsibilities: str
    allowed_tools: frozenset[str]
    allowed_paths: frozenset[str]
    allow_write: bool
    requires_independent_review: bool


@dataclass(frozen=True)
class AssignmentRecord:
    assignment_id: str
    project: str
    task_id: str
    role_id: str
    worker: str
    harness: str
    runner: str
    native_id: str
    epoch: int
    state: str


@dataclass(frozen=True)
class ReviewRecord:
    review_id: str
    project: str
    task_id: str
    artifact_id: str
    version: int
    author_worker: str
    reviewer_worker: str
    verdict: str
    summary: str
    content_sha256: str


class TeamWorkspace:
    """P4 team role/assignment/review layer composed over SharedMemoryStore."""

    def __init__(self, db_path: Path, shared_memory: Optional[SharedMemoryStore] = None):
        self.path = Path(db_path)
        if self.path.is_symlink():
            raise PermissionError("team workspace database cannot be a symlink")
        self._owns_sm = shared_memory is None
        self.sm = shared_memory if shared_memory is not None else SharedMemoryStore(self.path)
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
                row = self.db.execute(
                    "SELECT value FROM tw_meta WHERE key='schema_version'"
                ).fetchone()
                if row is None:
                    self.db.execute("INSERT INTO tw_meta VALUES ('schema_version', '1')")
                elif row["value"] != "1":
                    raise RuntimeError("incompatible team workspace schema version")
        except BaseException:
            self.db.close()
            if self._owns_sm:
                self.sm.close()
            raise

    def close(self) -> None:
        self.db.close()
        if self._owns_sm:
            self.sm.close()

    def __enter__(self) -> TeamWorkspace:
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

    def _record_audit(
        self,
        project: str,
        *,
        task_id: Optional[str] = None,
        assignment_id: Optional[str] = None,
        epoch: Optional[int] = None,
        event_type: str,
        actor_worker: str,
        decision: str,
        detail: str,
        native_write_revoked: bool = False,
    ) -> None:
        self.db.execute(
            "INSERT INTO tw_audit(project, task_id, assignment_id, epoch, event_type, "
            "actor_worker, decision, detail, native_write_revoked, at_ns) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                project,
                task_id,
                assignment_id,
                epoch,
                event_type,
                actor_worker,
                decision,
                detail,
                int(bool(native_write_revoked)),
                time.time_ns(),
            ),
        )

    def _audit_independent(
        self,
        project: str,
        *,
        task_id: Optional[str] = None,
        assignment_id: Optional[str] = None,
        epoch: Optional[int] = None,
        event_type: str,
        actor_worker: str,
        decision: str,
        detail: str,
        native_write_revoked: bool = False,
    ) -> None:
        with self._tx():
            self._record_audit(
                project,
                task_id=task_id,
                assignment_id=assignment_id,
                epoch=epoch,
                event_type=event_type,
                actor_worker=actor_worker,
                decision=decision,
                detail=detail,
                native_write_revoked=native_write_revoked,
            )

    def define_role(self, role: RoleSpec) -> RoleSpec:
        _id(role.project)
        _id(role.role_id)
        if not isinstance(role.responsibilities, str) or not role.responsibilities.strip():
            raise ValueError("responsibilities required")
        with self._tx():
            self.sm._project_root(role.project)
            self.db.execute(
                "INSERT OR IGNORE INTO tw_roles VALUES (?,?,?,?,?,?,?,?)",
                (
                    role.project,
                    role.role_id,
                    role.responsibilities.strip(),
                    json.dumps(sorted(role.allowed_tools)),
                    json.dumps(sorted(role.allowed_paths)),
                    int(bool(role.allow_write)),
                    int(bool(role.requires_independent_review)),
                    time.time_ns(),
                ),
            )
            row = self.db.execute(
                "SELECT * FROM tw_roles WHERE project=? AND role_id=?",
                (role.project, role.role_id),
            ).fetchone()
            if (
                row is None
                or json.loads(row["allowed_tools"]) != sorted(role.allowed_tools)
                or json.loads(row["allowed_paths"]) != sorted(role.allowed_paths)
                or bool(row["allow_write"]) != bool(role.allow_write)
            ):
                raise ValueError("role definition conflict")
        return role

    def assign_role(
        self,
        *,
        project: str,
        task_id: str,
        role_id: str,
        target: Principal,
        target_session: SessionRef,
        note: str = "initial assignment",
    ) -> AssignmentRecord:
        _id(project)
        _id(task_id)
        _id(role_id)
        if target.project != project or target_session.project != project:
            raise PermissionError("cross-project assignment forbidden")
        self.sm._require_member(target, target_session)
        with self._tx():
            role_row = self.db.execute(
                "SELECT 1 FROM tw_roles WHERE project=? AND role_id=?",
                (project, role_id),
            ).fetchone()
            if not role_row:
                raise KeyError(f"unknown role {role_id}")
            if self.db.execute(
                "SELECT 1 FROM tw_assignments WHERE project=? AND task_id=? AND state='active'",
                (project, task_id),
            ).fetchone():
                raise RuntimeError("task already has an active assignment; use handoff_assignment")
            max_epoch = self.db.execute(
                "SELECT coalesce(max(epoch), 0) FROM tw_assignments WHERE project=? AND task_id=?",
                (project, task_id),
            ).fetchone()[0]
            aid = uuid.uuid4().hex
            epoch = int(max_epoch) + 1
            self.db.execute(
                "INSERT INTO tw_assignments VALUES (?,?,?,?,?,?,?,?,?,'active','',?,?,NULL)",
                (
                    aid,
                    project,
                    task_id,
                    role_id,
                    target.worker,
                    target_session.harness,
                    target_session.runner,
                    target_session.native_id,
                    epoch,
                    note,
                    time.time_ns(),
                ),
            )
            self._record_audit(
                project,
                task_id=task_id,
                assignment_id=aid,
                epoch=epoch,
                event_type="role_assigned",
                actor_worker=target.worker,
                decision="ALLOW",
                detail=f"role={role_id} harness={target_session.harness}",
            )
            return AssignmentRecord(
                assignment_id=aid,
                project=project,
                task_id=task_id,
                role_id=role_id,
                worker=target.worker,
                harness=target_session.harness,
                runner=target_session.runner,
                native_id=target_session.native_id,
                epoch=epoch,
                state="active",
            )

    def active_assignment(self, project: str, task_id: str) -> AssignmentRecord:
        row = self.db.execute(
            "SELECT * FROM tw_assignments WHERE project=? AND task_id=? AND state='active'",
            (_id(project), _id(task_id)),
        ).fetchone()
        if not row:
            raise KeyError(f"no active assignment for {task_id}")
        return AssignmentRecord(
            assignment_id=row["assignment_id"],
            project=row["project"],
            task_id=row["task_id"],
            role_id=row["role_id"],
            worker=row["worker"],
            harness=row["harness"],
            runner=row["runner"],
            native_id=row["native_id"],
            epoch=row["epoch"],
            state=row["state"],
        )

    def effective_permissions(
        self,
        project: str,
        task_id: str,
        *,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        native_scope: PermissionScope,
    ) -> PermissionScope:
        """Compute strict intersection of Project, Role, Task, and Native scopes."""
        active = self.active_assignment(project, task_id)
        role_row = self.db.execute(
            "SELECT * FROM tw_roles WHERE project=? AND role_id=?",
            (project, active.role_id),
        ).fetchone()
        role_scope = PermissionScope(
            project=project,
            allowed_tools=frozenset(json.loads(role_row["allowed_tools"])),
            allowed_rel_paths=frozenset(json.loads(role_row["allowed_paths"])),
            allow_write=bool(role_row["allow_write"]),
            allowed_extensions=project_scope.allowed_extensions,
            role=active.role_id,
            task_id=task_id,
        )
        return intersect_scopes(project_scope, role_scope, task_scope, native_scope)

    def handoff_assignment(
        self,
        *,
        project: str,
        task_id: str,
        from_worker: Principal,
        from_session: SessionRef,
        to_worker: Principal,
        to_session: SessionRef,
        new_role_id: Optional[str] = None,
        artifact_ids: Iterable[str] = (),
        prior_exited_verified: bool = False,
        prior_exit_evidence: str = "",
        note: str = "",
    ) -> AssignmentRecord:
        """Hand off role/task ownership and associated SharedMemory artifacts atomically."""
        _id(project)
        _id(task_id)
        if (
            from_worker.project != project
            or from_session.project != project
            or to_worker.project != project
            or to_session.project != project
        ):
            self._audit_independent(
                project,
                task_id=task_id,
                event_type="cross_project_handoff_rejected",
                actor_worker=from_worker.worker,
                decision="BLOCKED",
                detail=f"from={from_worker.project} to={to_worker.project}",
            )
            raise PermissionError("cross-project assignment handoff forbidden")
        if prior_exited_verified is not True or not isinstance(prior_exit_evidence, str) or not prior_exit_evidence.strip():
            raise RuntimeError("verified prior execution exit required before assignment handoff")
        if from_worker.worker == to_worker.worker:
            raise ValueError("cannot handoff assignment to same worker")
        self.sm._require_member(from_worker, from_session)
        self.sm._require_member(to_worker, to_session)

        current = self.active_assignment(project, task_id)
        if (
            current.worker != from_worker.worker
            or (current.harness, current.runner, current.native_id)
            != (from_session.harness, from_session.runner, from_session.native_id)
        ):
            raise PermissionError("handoff initiator does not hold active assignment")

        role_id = new_role_id or current.role_id
        if not self.db.execute(
            "SELECT 1 FROM tw_roles WHERE project=? AND role_id=?", (project, role_id)
        ).fetchone():
            raise KeyError(f"unknown role {role_id}")

        # Pre-validate all artifacts before mutating ownership to minimize partial-handoff risk.
        snapshots = []
        for aid in artifact_ids:
            snap = self.sm._row_to_snapshot(self.sm._artifact_row(project, aid))
            if (
                snap.owner_worker != from_worker.worker
                or snap.state != "active"
                or self.sm._active_intent(project, aid) is not None
            ):
                raise RuntimeError(f"artifact {aid} is not eligible for handoff")
            snapshots.append(snap)

        # Hand off all specified artifacts via SharedMemoryStore first so disk/ledger stay consistent.
        for snap in snapshots:
            aid = snap.artifact_id
            ho = self.sm.initiate_handoff(
                from_worker,
                from_session,
                aid,
                to_worker.worker,
                expected_version=snap.version,
                expected_epoch=snap.ownership_epoch,
                task_id=task_id,
                note=note or f"assignment handoff {task_id}",
                prior_exited_verified=True,
                prior_exit_evidence=prior_exit_evidence,
            )
            self.sm.accept_handoff(
                to_worker,
                to_session,
                ho.handoff_id,
                expected_sha256=snap.content_sha256,
            )

        now = time.time_ns()
        new_aid = uuid.uuid4().hex
        new_epoch = current.epoch + 1
        with self._tx():
            cur = self.db.execute(
                "UPDATE tw_assignments SET state='handed_off', prior_exit_evidence=?, "
                "handoff_note=?, ended_ns=? WHERE assignment_id=? AND state='active'",
                (prior_exit_evidence.strip(), note, now, current.assignment_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("concurrent assignment state change")
            self.db.execute(
                "INSERT INTO tw_assignments VALUES (?,?,?,?,?,?,?,?,?,'active',?,?,?,NULL)",
                (
                    new_aid,
                    project,
                    task_id,
                    role_id,
                    to_worker.worker,
                    to_session.harness,
                    to_session.runner,
                    to_session.native_id,
                    new_epoch,
                    prior_exit_evidence.strip(),
                    note,
                    now,
                ),
            )
            self._record_audit(
                project,
                task_id=task_id,
                assignment_id=new_aid,
                epoch=new_epoch,
                event_type="assignment_handed_off",
                actor_worker=to_worker.worker,
                decision="ALLOW",
                detail=f"{from_worker.worker}->{to_worker.worker} role={role_id}",
                native_write_revoked=False,
            )
            return AssignmentRecord(
                assignment_id=new_aid,
                project=project,
                task_id=task_id,
                role_id=role_id,
                worker=to_worker.worker,
                harness=to_session.harness,
                runner=to_session.runner,
                native_id=to_session.native_id,
                epoch=new_epoch,
                state="active",
            )

    def record_independent_review(
        self,
        reviewer: Principal,
        session: SessionRef,
        *,
        task_id: str,
        artifact_id: str,
        expected_version: int,
        verdict: str,
        summary: str,
    ) -> ReviewRecord:
        """Record an independent review; enforces author != reviewer against SharedMemory revisions."""
        _id(task_id)
        _id(artifact_id)
        if verdict not in ("approved", "changes_requested", "blocked"):
            raise ValueError("invalid review verdict")
        if type(summary) is not str or not summary.strip() or len(summary.encode("utf-8")) > 1024:
            raise ValueError("invalid review summary")

        snap = self.sm.read_artifact(
            reviewer, session, artifact_id, expected_version=expected_version
        )
        revs = self.sm.revisions(reviewer, session, artifact_id)
        target_rev = [r for r in revs if r["version"] == expected_version]
        if not target_rev:
            raise KeyError(f"revision v{expected_version} not found for {artifact_id}")
        author_worker = target_rev[-1]["author_worker"]
        author_native_id = target_rev[-1]["native_id"]
        if author_worker == reviewer.worker or author_native_id == session.native_id:
            self._audit_independent(
                reviewer.project,
                task_id=task_id,
                event_type="self_review_rejected",
                actor_worker=reviewer.worker,
                decision="BLOCKED",
                detail=f"artifact={artifact_id} v{expected_version} author={author_worker}",
            )
            raise PermissionError("independent review forbids self-review of own artifact revision")

        rid = uuid.uuid4().hex
        with self._tx():
            self.db.execute(
                "INSERT INTO tw_reviews VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    rid,
                    reviewer.project,
                    task_id,
                    artifact_id,
                    expected_version,
                    author_worker,
                    reviewer.worker,
                    verdict,
                    summary.strip(),
                    snap.content_sha256,
                    time.time_ns(),
                ),
            )
            self._record_audit(
                reviewer.project,
                task_id=task_id,
                event_type="independent_review_recorded",
                actor_worker=reviewer.worker,
                decision="ALLOW",
                detail=f"artifact={artifact_id} v{expected_version} verdict={verdict}",
            )
        return ReviewRecord(
            review_id=rid,
            project=reviewer.project,
            task_id=task_id,
            artifact_id=artifact_id,
            version=expected_version,
            author_worker=author_worker,
            reviewer_worker=reviewer.worker,
            verdict=verdict,
            summary=summary.strip(),
            content_sha256=snap.content_sha256,
        )

    def verify_assignment_epoch(
        self,
        project: str,
        task_id: str,
        *,
        expected_assignment_id: str,
        expected_epoch: int,
        worker: Principal,
        session: SessionRef,
    ) -> AssignmentRecord:
        """Verify active assignment, generation epoch, worker, and bound SessionRef."""
        _id(project)
        _id(task_id)
        _id(expected_assignment_id)
        if type(expected_epoch) is not int or expected_epoch < 1:
            raise ValueError("invalid expected_epoch")
        if worker.project != project or session.project != project:
            raise PermissionError("cross-project assignment check forbidden")
        self.sm._require_member(worker, session)
        try:
            current = self.active_assignment(project, task_id)
        except KeyError as exc:
            self._audit_independent(
                project,
                task_id=task_id,
                assignment_id=expected_assignment_id,
                epoch=expected_epoch,
                event_type="stale_epoch_rejected",
                actor_worker=worker.worker,
                decision="BLOCKED",
                detail="no active assignment",
            )
            raise PermissionError(f"no active assignment for {task_id}") from exc
        if (
            current.assignment_id != expected_assignment_id
            or current.epoch != expected_epoch
            or current.worker != worker.worker
            or (current.harness, current.runner, current.native_id)
            != (session.harness, session.runner, session.native_id)
        ):
            self._audit_independent(
                project,
                task_id=task_id,
                assignment_id=expected_assignment_id,
                epoch=expected_epoch,
                event_type="stale_epoch_rejected",
                actor_worker=worker.worker,
                decision="BLOCKED",
                detail=f"active={current.assignment_id}@epoch{current.epoch}({current.worker})",
            )
            raise PermissionError("stale or mismatched assignment epoch")
        return current

    def revoke_assignment(
        self,
        project: str,
        task_id: str,
        *,
        actor: str,
        reason: str,
        prior_exited_verified: bool = False,
        prior_exit_evidence: str = "",
    ) -> AssignmentRecord:
        """Revoke active assignment after verified exit; never claims native OS write revocation."""
        _id(project)
        _id(task_id)
        _id(actor)
        if prior_exited_verified is not True or type(prior_exit_evidence) is not str or not prior_exit_evidence.strip():
            raise RuntimeError("verified prior execution exit required before revocation")
        if type(reason) is not str or not reason.strip():
            raise ValueError("nonempty reason required")
        with self._tx():
            current = self.active_assignment(project, task_id)
            now = time.time_ns()
            cur = self.db.execute(
                "UPDATE tw_assignments SET state='revoked', prior_exit_evidence=?, "
                "handoff_note=?, ended_ns=? WHERE assignment_id=? AND state='active'",
                (prior_exit_evidence.strip(), reason.strip(), now, current.assignment_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("concurrent assignment state change")
            self._record_audit(
                project,
                task_id=task_id,
                assignment_id=current.assignment_id,
                epoch=current.epoch,
                event_type="assignment_revoked",
                actor_worker=actor,
                decision="ALLOW",
                detail=reason.strip(),
                native_write_revoked=False,
            )
            return AssignmentRecord(
                assignment_id=current.assignment_id,
                project=current.project,
                task_id=current.task_id,
                role_id=current.role_id,
                worker=current.worker,
                harness=current.harness,
                runner=current.runner,
                native_id=current.native_id,
                epoch=current.epoch,
                state="revoked",
            )

    def has_approved_independent_review(
        self,
        project: str,
        task_id: str,
        artifact_id: str,
        version: int,
        *,
        expected_sha256: Optional[str] = None,
    ) -> bool:
        """Check whether the exact artifact version/sha has an approved non-self review."""
        _id(project)
        _id(task_id)
        _id(artifact_id)
        rows = self.db.execute(
            "SELECT * FROM tw_reviews WHERE project=? AND task_id=? AND artifact_id=? "
            "AND version=? AND verdict='approved' ORDER BY at_ns DESC",
            (project, task_id, artifact_id, version),
        ).fetchall()
        for row in rows:
            if row["author_worker"] == row["reviewer_worker"]:
                continue
            if expected_sha256 is not None and row["content_sha256"] != expected_sha256:
                continue
            return True
        return False

    def complete_assignment(
        self,
        project: str,
        task_id: str,
        *,
        worker: Principal,
        session: SessionRef,
        expected_epoch: int,
        artifact_ids: Iterable[str] = (),
        require_independent_review: Optional[bool] = None,
    ) -> AssignmentRecord:
        """Complete an assignment; blocks when role requires independent review without approved latest revision."""
        current = self.verify_assignment_epoch(
            project,
            task_id,
            expected_assignment_id=self.active_assignment(project, task_id).assignment_id,
            expected_epoch=expected_epoch,
            worker=worker,
            session=session,
        )
        role_row = self.db.execute(
            "SELECT * FROM tw_roles WHERE project=? AND role_id=?",
            (project, current.role_id),
        ).fetchone()
        must_review = (
            bool(role_row["requires_independent_review"])
            if require_independent_review is None
            else bool(require_independent_review)
        )
        aids = tuple(artifact_ids)
        if must_review:
            if not aids:
                self._audit_independent(
                    project,
                    task_id=task_id,
                    assignment_id=current.assignment_id,
                    epoch=current.epoch,
                    event_type="completion_blocked_unreviewed",
                    actor_worker=worker.worker,
                    decision="BLOCKED",
                    detail="requires_independent_review=True but no artifact_ids provided",
                )
                raise PermissionError("independent review required before completion")
            for aid in aids:
                snap = self.sm._row_to_snapshot(self.sm._artifact_row(project, aid))
                if not self.has_approved_independent_review(
                    project,
                    task_id,
                    aid,
                    snap.version,
                    expected_sha256=snap.content_sha256,
                ):
                    self._audit_independent(
                        project,
                        task_id=task_id,
                        assignment_id=current.assignment_id,
                        epoch=current.epoch,
                        event_type="completion_blocked_unreviewed",
                        actor_worker=worker.worker,
                        decision="BLOCKED",
                        detail=f"missing approved independent review for {aid}@v{snap.version}",
                    )
                    raise PermissionError(f"missing approved independent review for {aid}@v{snap.version}")
        with self._tx():
            now = time.time_ns()
            cur = self.db.execute(
                "UPDATE tw_assignments SET state='completed', ended_ns=? "
                "WHERE assignment_id=? AND state='active'",
                (now, current.assignment_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("concurrent assignment state change")
            self._record_audit(
                project,
                task_id=task_id,
                assignment_id=current.assignment_id,
                epoch=current.epoch,
                event_type="assignment_completed",
                actor_worker=worker.worker,
                decision="ALLOW",
                detail=f"artifacts={','.join(aids) if aids else 'none'}",
            )
            return AssignmentRecord(
                assignment_id=current.assignment_id,
                project=current.project,
                task_id=current.task_id,
                role_id=current.role_id,
                worker=current.worker,
                harness=current.harness,
                runner=current.runner,
                native_id=current.native_id,
                epoch=current.epoch,
                state="completed",
            )

    def derive_child_scope(
        self,
        project: str,
        parent_task_id: str,
        *,
        parent_scope: PermissionScope,
        requested_scope: PermissionScope,
        parent_required_limits: Iterable[str] = (),
        child_required_limits: Iterable[str] = (),
        child_task_id: str,
        child_worker: str,
        parent_worker: Principal,
        parent_session: SessionRef,
    ) -> Tuple[PermissionScope, frozenset[str]]:
        """Derive and persist non-escalating child delegation scope and inherited hard limits."""
        _id(project)
        _id(parent_task_id)
        _id(child_task_id)
        _id(child_worker)
        if child_worker == parent_worker.worker:
            raise ValueError("cannot delegate to self")
        parent_active = self.verify_assignment_epoch(
            project,
            parent_task_id,
            expected_assignment_id=self.active_assignment(project, parent_task_id).assignment_id,
            expected_epoch=self.active_assignment(project, parent_task_id).epoch,
            worker=parent_worker,
            session=parent_session,
        )
        parent_reqs = frozenset(parent_required_limits)
        child_reqs = frozenset(child_required_limits)
        if not isinstance(parent_scope, PermissionScope) or not isinstance(requested_scope, PermissionScope):
            raise ValueError("PermissionScope required")
        if parent_scope.project != project or requested_scope.project != project:
            raise PermissionError("cross-project delegation scope forbidden")
        if (
            not requested_scope.allowed_tools.issubset(parent_scope.allowed_tools)
            or not requested_scope.allowed_rel_paths.issubset(parent_scope.allowed_rel_paths)
            or not requested_scope.allowed_extensions.issubset(parent_scope.allowed_extensions)
            or (requested_scope.allow_write and not parent_scope.allow_write)
            or not parent_reqs.issubset(child_reqs)
        ):
            self._audit_independent(
                project,
                task_id=parent_task_id,
                assignment_id=parent_active.assignment_id,
                epoch=parent_active.epoch,
                event_type="permission_escalation_rejected",
                actor_worker=parent_worker.worker,
                decision="BLOCKED",
                detail=f"child={child_task_id} target={child_worker}",
            )
            raise PermissionError("child delegation cannot expand parent permissions or weaken hard limits")
        narrowed = intersect_scopes(parent_scope, requested_scope)
        did = uuid.uuid4().hex
        with self._tx():
            self.db.execute(
                "INSERT INTO tw_delegations VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    did,
                    project,
                    parent_task_id,
                    child_task_id,
                    parent_worker.worker,
                    child_worker,
                    parent_active.epoch,
                    json.dumps(
                        {
                            "allowed_tools": sorted(narrowed.allowed_tools),
                            "allowed_rel_paths": sorted(narrowed.allowed_rel_paths),
                            "allow_write": narrowed.allow_write,
                            "allowed_extensions": sorted(narrowed.allowed_extensions),
                        },
                        sort_keys=True,
                    ),
                    json.dumps(sorted(child_reqs)),
                    time.time_ns(),
                ),
            )
            self._record_audit(
                project,
                task_id=child_task_id,
                assignment_id=parent_active.assignment_id,
                epoch=parent_active.epoch,
                event_type="delegation_scope_derived",
                actor_worker=parent_worker.worker,
                decision="ALLOW",
                detail=f"parent={parent_task_id} child_worker={child_worker}",
            )
        return narrowed, child_reqs

    def _require_explicit_tool(
        self,
        worker: Principal,
        *,
        task_id: str,
        assignment_id: str,
        epoch: int,
        required_tool: Optional[str],
    ) -> str:
        if type(required_tool) is not str or not required_tool.strip():
            self._audit_independent(
                worker.project,
                task_id=task_id,
                assignment_id=assignment_id,
                epoch=epoch,
                event_type="missing_required_tool_rejected",
                actor_worker=worker.worker,
                decision="BLOCKED",
                detail="managed workspace entry requires explicit required_tool",
            )
            raise PermissionError("managed workspace entry requires explicit required_tool")
        return required_tool.strip()

    def scoped_claim_artifact(
        self,
        worker: Principal,
        session: SessionRef,
        *,
        task_id: str,
        expected_assignment_id: str,
        expected_epoch: int,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        native_scope: PermissionScope,
        artifact_id: str,
        rel_path: str,
        required_tool: str = "claim_artifact",
        summary: str = "",
    ):
        self.verify_assignment_epoch(
            worker.project,
            task_id,
            expected_assignment_id=expected_assignment_id,
            expected_epoch=expected_epoch,
            worker=worker,
            session=session,
        )
        tool = self._require_explicit_tool(
            worker,
            task_id=task_id,
            assignment_id=expected_assignment_id,
            epoch=expected_epoch,
            required_tool=required_tool,
        )
        effective = self.effective_permissions(
            worker.project,
            task_id,
            project_scope=project_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        return self.sm.claim_artifact(
            worker,
            session,
            artifact_id,
            rel_path,
            task_id=task_id,
            summary=summary,
            scope=effective,
            required_tool=tool,
        )

    def scoped_write_artifact(
        self,
        worker: Principal,
        session: SessionRef,
        *,
        task_id: str,
        expected_assignment_id: str,
        expected_epoch: int,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        native_scope: PermissionScope,
        artifact_id: str,
        content: str,
        expected_version: int,
        expected_epoch_sm: int,
        required_tool: str = "write_artifact",
        summary: str = "",
    ):
        self.verify_assignment_epoch(
            worker.project,
            task_id,
            expected_assignment_id=expected_assignment_id,
            expected_epoch=expected_epoch,
            worker=worker,
            session=session,
        )
        tool = self._require_explicit_tool(
            worker,
            task_id=task_id,
            assignment_id=expected_assignment_id,
            epoch=expected_epoch,
            required_tool=required_tool,
        )
        effective = self.effective_permissions(
            worker.project,
            task_id,
            project_scope=project_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        return self.sm.write_artifact(
            worker,
            session,
            artifact_id,
            content,
            expected_version=expected_version,
            expected_epoch=expected_epoch_sm,
            task_id=task_id,
            summary=summary,
            scope=effective,
            required_tool=tool,
        )

    def scoped_read_artifact(
        self,
        worker: Principal,
        session: SessionRef,
        *,
        task_id: str,
        expected_assignment_id: str,
        expected_epoch: int,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        native_scope: PermissionScope,
        artifact_id: str,
        expected_version: Optional[int] = None,
        expected_sha256: Optional[str] = None,
        required_tool: str = "read_artifact",
    ):
        self.verify_assignment_epoch(
            worker.project,
            task_id,
            expected_assignment_id=expected_assignment_id,
            expected_epoch=expected_epoch,
            worker=worker,
            session=session,
        )
        tool = self._require_explicit_tool(
            worker,
            task_id=task_id,
            assignment_id=expected_assignment_id,
            epoch=expected_epoch,
            required_tool=required_tool,
        )
        effective = self.effective_permissions(
            worker.project,
            task_id,
            project_scope=project_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        return self.sm.read_artifact(
            worker,
            session,
            artifact_id,
            expected_version=expected_version,
            expected_sha256=expected_sha256,
            scope=effective,
            required_tool=tool,
        )

    def scoped_reconcile_artifact(
        self,
        worker: Principal,
        session: SessionRef,
        *,
        task_id: str,
        expected_assignment_id: str,
        expected_epoch: int,
        project_scope: PermissionScope,
        task_scope: PermissionScope,
        native_scope: PermissionScope,
        artifact_id: str,
        policy: str = "rollback",
        evidence: str = "",
        prior_writer_fenced: bool = False,
        required_tool: str = "reconcile_artifact",
    ):
        self.verify_assignment_epoch(
            worker.project,
            task_id,
            expected_assignment_id=expected_assignment_id,
            expected_epoch=expected_epoch,
            worker=worker,
            session=session,
        )
        tool = self._require_explicit_tool(
            worker,
            task_id=task_id,
            assignment_id=expected_assignment_id,
            epoch=expected_epoch,
            required_tool=required_tool,
        )
        effective = self.effective_permissions(
            worker.project,
            task_id,
            project_scope=project_scope,
            task_scope=task_scope,
            native_scope=native_scope,
        )
        return self.sm.reconcile_artifact(
            worker,
            session,
            artifact_id,
            policy=policy,
            evidence=evidence,
            prior_writer_fenced=prior_writer_fenced,
            scope=effective,
            required_tool=tool,
        )

    def list_assignments(self, project: str, task_id: Optional[str] = None) -> Tuple[AssignmentRecord, ...]:
        _id(project)
        if task_id is None:
            rows = self.db.execute(
                "SELECT * FROM tw_assignments WHERE project=? ORDER BY created_ns, epoch",
                (project,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM tw_assignments WHERE project=? AND task_id=? ORDER BY epoch",
                (project, _id(task_id)),
            ).fetchall()
        return tuple(
            AssignmentRecord(
                assignment_id=r["assignment_id"],
                project=r["project"],
                task_id=r["task_id"],
                role_id=r["role_id"],
                worker=r["worker"],
                harness=r["harness"],
                runner=r["runner"],
                native_id=r["native_id"],
                epoch=r["epoch"],
                state=r["state"],
            )
            for r in rows
        )

    def list_reviews(self, project: str, task_id: Optional[str] = None) -> Tuple[ReviewRecord, ...]:
        _id(project)
        if task_id is None:
            rows = self.db.execute(
                "SELECT * FROM tw_reviews WHERE project=? ORDER BY at_ns",
                (project,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM tw_reviews WHERE project=? AND task_id=? ORDER BY at_ns",
                (project, _id(task_id)),
            ).fetchall()
        return tuple(
            ReviewRecord(
                review_id=r["review_id"],
                project=r["project"],
                task_id=r["task_id"],
                artifact_id=r["artifact_id"],
                version=r["version"],
                author_worker=r["author_worker"],
                reviewer_worker=r["reviewer_worker"],
                verdict=r["verdict"],
                summary=r["summary"],
                content_sha256=r["content_sha256"],
            )
            for r in rows
        )

    def audit_events(self, project: str, task_id: Optional[str] = None) -> Tuple[dict, ...]:
        _id(project)
        if task_id is None:
            rows = self.db.execute(
                "SELECT * FROM tw_audit WHERE project=? ORDER BY seq",
                (project,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM tw_audit WHERE project=? AND task_id=? ORDER BY seq",
                (project, _id(task_id)),
            ).fetchall()
        return tuple(dict(r) for r in rows)
