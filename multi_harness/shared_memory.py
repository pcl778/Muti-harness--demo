"""Project-scoped shared memory index, artifact ownership, and handoff ledger.

Stores project-level artifact metadata, revision history, ownership epochs,
handoffs, write-ahead intents, and incremental read cursors in SQLite without
copying private native conversation histories or introducing external vector
stores.

Trust boundary: file ownership and write intents fence cooperating processes
under the same OS user. They cannot prevent or revoke writes by non-cooperating
native processes running under the same OS user; uncontrolled external disk
modifications are detected by SHA-256 verification and quarantined fail-closed.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import time
from typing import Optional, Tuple
import uuid

from .adapter import SessionRef
from .message_store import Principal
from .permission_boundary import PermissionScope

MAX_ARTIFACT_BYTES = 256 * 1024
_FORBIDDEN_TOP_SEGMENTS = frozenset({".git", ".local"})

_SCHEMA = """
CREATE TABLE IF NOT EXISTS sm_meta (
 key TEXT PRIMARY KEY,
 value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sm_projects (
 project TEXT PRIMARY KEY,
 workspace_root TEXT NOT NULL,
 created_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sm_members (
 project TEXT NOT NULL,
 worker TEXT NOT NULL,
 harness TEXT NOT NULL,
 runner TEXT NOT NULL,
 native_id TEXT NOT NULL,
 PRIMARY KEY(project, worker),
 UNIQUE(harness, runner, native_id),
 FOREIGN KEY(project) REFERENCES sm_projects(project)
);
CREATE TABLE IF NOT EXISTS sm_artifacts (
 project TEXT NOT NULL,
 artifact_id TEXT NOT NULL,
 rel_path TEXT NOT NULL,
 kind TEXT NOT NULL,
 task_id TEXT,
 owner_worker TEXT NOT NULL,
 ownership_epoch INTEGER NOT NULL,
 version INTEGER NOT NULL,
 content_sha256 TEXT NOT NULL,
 summary TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active', 'handoff_pending', 'frozen')),
 updated_ns INTEGER NOT NULL,
 PRIMARY KEY(project, artifact_id),
 UNIQUE(project, rel_path),
 FOREIGN KEY(project, owner_worker) REFERENCES sm_members(project, worker)
);
CREATE TABLE IF NOT EXISTS sm_revisions (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 project TEXT NOT NULL,
 artifact_id TEXT NOT NULL,
 version INTEGER NOT NULL,
 ownership_epoch INTEGER NOT NULL,
 author_worker TEXT NOT NULL,
 harness TEXT NOT NULL,
 runner TEXT NOT NULL,
 native_id TEXT NOT NULL,
 task_id TEXT,
 content_sha256 TEXT NOT NULL,
 byte_size INTEGER NOT NULL,
 summary TEXT NOT NULL,
 created_ns INTEGER NOT NULL,
 UNIQUE(project, artifact_id, version),
 FOREIGN KEY(project, artifact_id) REFERENCES sm_artifacts(project, artifact_id)
);
CREATE TABLE IF NOT EXISTS sm_handoffs (
 handoff_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 artifact_id TEXT NOT NULL,
 from_worker TEXT NOT NULL,
 to_worker TEXT NOT NULL,
 from_epoch INTEGER NOT NULL,
 expected_version INTEGER NOT NULL,
 expected_sha256 TEXT NOT NULL,
 task_id TEXT,
 note TEXT NOT NULL,
 prior_exited_verified INTEGER NOT NULL CHECK(prior_exited_verified IN (0, 1)),
 prior_exit_evidence TEXT NOT NULL,
 expires_ns INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending', 'accepted', 'rejected', 'expired', 'cancelled')),
 created_ns INTEGER NOT NULL,
 resolved_ns INTEGER,
 FOREIGN KEY(project, artifact_id) REFERENCES sm_artifacts(project, artifact_id)
);
CREATE TABLE IF NOT EXISTS sm_events (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 project TEXT NOT NULL,
 artifact_id TEXT,
 event_type TEXT NOT NULL,
 actor_worker TEXT NOT NULL,
 task_id TEXT,
 version INTEGER,
 ownership_epoch INTEGER,
 content_sha256 TEXT,
 detail TEXT NOT NULL,
 at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sm_events_project_seq ON sm_events(project, seq);
CREATE TABLE IF NOT EXISTS sm_read_cursors (
 project TEXT NOT NULL,
 worker TEXT NOT NULL,
 last_seq INTEGER NOT NULL,
 updated_ns INTEGER NOT NULL,
 PRIMARY KEY(project, worker),
 FOREIGN KEY(project, worker) REFERENCES sm_members(project, worker)
);
CREATE TABLE IF NOT EXISTS sm_write_intents (
 intent_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 artifact_id TEXT NOT NULL,
 worker TEXT NOT NULL,
 harness TEXT NOT NULL,
 runner TEXT NOT NULL,
 native_id TEXT NOT NULL,
 task_id TEXT,
 expected_version INTEGER NOT NULL,
 expected_epoch INTEGER NOT NULL,
 base_sha256 TEXT NOT NULL,
 target_sha256 TEXT NOT NULL,
 target_byte_size INTEGER NOT NULL,
 summary TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('prepared', 'committed', 'aborted', 'needs_recovery')),
 created_ns INTEGER NOT NULL,
 resolved_ns INTEGER,
 FOREIGN KEY(project, artifact_id) REFERENCES sm_artifacts(project, artifact_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sm_active_intent
 ON sm_write_intents(project, artifact_id)
 WHERE state IN ('prepared', 'needs_recovery');
"""


def _id(value: str) -> str:
    if type(value) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value):
        raise ValueError("invalid identifier")
    return value


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _validate_summary(value: str) -> str:
    if type(value) is not str or len(value.encode("utf-8")) > 1024:
        raise ValueError("invalid summary")
    return value


def _validate_optional_task(task_id: Optional[str]) -> Optional[str]:
    if task_id is None:
        return None
    return _id(task_id)


def _validate_workspace_root(path: Path) -> Path:
    p = Path(path)
    if not p.is_absolute():
        raise ValueError("workspace_root must be absolute")
    if p.is_symlink() or not p.is_dir():
        raise PermissionError("workspace_root must be a non-symlink directory")
    resolved = p.resolve(strict=True)
    if resolved != p:
        # Ensure no parent component is a symlink causing alias confusion.
        for parent in [p, *p.parents]:
            if parent.is_symlink():
                raise PermissionError("workspace_root path cannot traverse symlink")
    return resolved


def _validate_rel_path(workspace_root: Path, rel_path: str) -> Tuple[str, Path]:
    if type(rel_path) is not str or not rel_path or "\\" in rel_path or "\x00" in rel_path:
        raise PermissionError("invalid relative artifact path")
    posix = PurePosixPath(rel_path)
    if posix.is_absolute():
        raise PermissionError("absolute artifact path forbidden")
    parts = posix.parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise PermissionError("path traversal or empty segment forbidden")
    if parts[0] in _FORBIDDEN_TOP_SEGMENTS:
        raise PermissionError("forbidden top-level directory")
    normalized = posix.as_posix()
    if normalized != rel_path:
        raise PermissionError("non-canonical relative path")
    cur = workspace_root
    for part in parts:
        cur = cur / part
        if cur.is_symlink():
            raise PermissionError("symlink path component forbidden")
    if cur.exists() and cur.is_dir():
        raise PermissionError("artifact path cannot be a directory")
    resolved = cur.resolve(strict=False)
    if not resolved.is_relative_to(workspace_root):
        raise PermissionError("artifact path escapes workspace")
    return normalized, cur


def _fsync_dir(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_bytes(workspace_root: Path, target: Path, data: bytes) -> None:
    if len(data) > MAX_ARTIFACT_BYTES:
        raise ValueError("artifact content exceeds maximum byte limit")
    # Re-verify every directory from workspace_root down to target.parent.
    rel = target.relative_to(workspace_root)
    cur = workspace_root
    for part in rel.parts[:-1]:
        cur = cur / part
        if cur.is_symlink():
            raise PermissionError("symlink directory forbidden")
        if not cur.exists():
            cur.mkdir(mode=0o755)
            _fsync_dir(cur.parent)
        elif not cur.is_dir():
            raise PermissionError("non-directory parent")
    if target.is_symlink():
        raise PermissionError("target artifact cannot be a symlink")
    tmp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if target.is_symlink():
            raise PermissionError("target became symlink before replace")
        os.replace(tmp, target)
        _fsync_dir(target.parent)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


@dataclass(frozen=True)
class RecoveryResult:
    project: str
    artifact_id: str
    status: str  # already_consistent, inspect_only, aborted, rolled_back, rolled_forward
    action: str
    disk_matches: str  # base, target, missing, external_drift
    version: int
    ownership_epoch: int
    content_sha256: str
    preserved_target_sha256: Optional[str] = None
    intent_id: Optional[str] = None


@dataclass(frozen=True)
class ArtifactSnapshot:
    project: str
    artifact_id: str
    rel_path: str
    kind: str
    task_id: Optional[str]
    owner_worker: str
    ownership_epoch: int
    version: int
    content_sha256: str
    summary: str
    state: str
    content: Optional[str] = None


@dataclass(frozen=True)
class HandoffRecord:
    handoff_id: str
    project: str
    artifact_id: str
    from_worker: str
    to_worker: str
    from_epoch: int
    expected_version: int
    expected_sha256: str
    task_id: Optional[str]
    note: str
    expires_ns: int
    state: str


class SharedMemoryStore:
    """Durable project-level artifact index, ownership, and handoff store."""

    def __init__(self, path: Path, *, require_scope: bool = False):
        self.path = Path(path)
        self.require_scope = bool(require_scope)
        if self.path.is_symlink():
            raise PermissionError("shared memory database cannot be a symlink")
        self.objects_dir = self.path.parent / f".{self.path.stem}.objects"
        if self.objects_dir.is_symlink():
            raise PermissionError("shared memory objects directory cannot be a symlink")
        self.objects_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(self.path), isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        try:
            with self._tx():
                for statement in _SCHEMA.split(";"):
                    if statement.strip():
                        self.db.execute(statement)
                row = self.db.execute(
                    "SELECT value FROM sm_meta WHERE key='schema_version'"
                ).fetchone()
                if row is None:
                    self.db.execute(
                        "INSERT INTO sm_meta(key, value) VALUES ('schema_version', '2')"
                    )
                elif row["value"] == "1":
                    self.db.execute(
                        "UPDATE sm_meta SET value='2' WHERE key='schema_version'"
                    )
                elif row["value"] != "2":
                    raise RuntimeError("incompatible shared memory schema version")
        except BaseException:
            self.db.close()
            raise

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> SharedMemoryStore:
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

    def _record_event(
        self,
        project: str,
        artifact_id: Optional[str],
        event_type: str,
        actor_worker: str,
        *,
        task_id: Optional[str] = None,
        version: Optional[int] = None,
        ownership_epoch: Optional[int] = None,
        content_sha256: Optional[str] = None,
        detail: str = "",
    ) -> None:
        self.db.execute(
            "INSERT INTO sm_events(project, artifact_id, event_type, actor_worker, task_id, "
            "version, ownership_epoch, content_sha256, detail, at_ns) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                project,
                artifact_id,
                event_type,
                actor_worker,
                task_id,
                version,
                ownership_epoch,
                content_sha256,
                detail,
                time.time_ns(),
            ),
        )

    def _audit_independent(
        self,
        project: str,
        artifact_id: Optional[str],
        event_type: str,
        actor_worker: str,
        *,
        task_id: Optional[str] = None,
        version: Optional[int] = None,
        ownership_epoch: Optional[int] = None,
        content_sha256: Optional[str] = None,
        detail: str = "",
    ) -> None:
        with self._tx():
            self._record_event(
                project,
                artifact_id,
                event_type,
                actor_worker,
                task_id=task_id,
                version=version,
                ownership_epoch=ownership_epoch,
                content_sha256=content_sha256,
                detail=detail,
            )

    def _project_root(self, project: str) -> Path:
        row = self.db.execute(
            "SELECT workspace_root FROM sm_projects WHERE project=?", (_id(project),)
        ).fetchone()
        if not row:
            raise PermissionError("unknown project")
        return _validate_workspace_root(Path(row["workspace_root"]))

    def _require_member(self, principal: Principal, session: SessionRef) -> sqlite3.Row:
        if not isinstance(principal, Principal) or not isinstance(session, SessionRef):
            raise PermissionError("principal and SessionRef required")
        if principal.project != session.project:
            if type(principal.project) is str and re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", principal.project):
                try:
                    if self.db.execute("SELECT 1 FROM sm_projects WHERE project=?", (principal.project,)).fetchone():
                        self._audit_independent(
                            principal.project,
                            None,
                            "auth_rejected",
                            principal.worker if isinstance(principal.worker, str) else "unknown",
                            detail=f"cross-project session mismatch ({session.project})",
                        )
                except Exception:
                    pass
            raise PermissionError("cross-project session mismatch")
        row = self.db.execute(
            "SELECT * FROM sm_members WHERE project=? AND worker=?",
            (_id(principal.project), _id(principal.worker)),
        ).fetchone()
        if not row or (
            row["harness"],
            row["runner"],
            row["native_id"],
        ) != (session.harness, session.runner, session.native_id):
            try:
                if self.db.execute("SELECT 1 FROM sm_projects WHERE project=?", (principal.project,)).fetchone():
                    self._audit_independent(
                        principal.project,
                        None,
                        "auth_rejected",
                        principal.worker,
                        detail=f"unauthorized member or session ({session.harness}:{session.native_id[:12]})",
                    )
            except Exception:
                pass
            raise PermissionError("unauthorized member or session")
        return row

    def _enforce_scope(
        self,
        principal: Principal,
        scope: Optional[PermissionScope],
        *,
        artifact_id: str,
        rel_path: str,
        write_required: bool,
        required_tool: Optional[str] = None,
        task_id: Optional[str] = None,
    ) -> None:
        if self.require_scope:
            if scope is None:
                reason = "managed entry requires explicit PermissionScope"
                self._audit_independent(
                    principal.project,
                    artifact_id,
                    "permission_rejected",
                    principal.worker,
                    task_id=task_id,
                    detail=reason,
                )
                raise PermissionError(reason)
            if type(required_tool) is not str or not required_tool.strip():
                reason = "managed entry requires explicit required_tool"
                self._audit_independent(
                    principal.project,
                    artifact_id,
                    "permission_rejected",
                    principal.worker,
                    task_id=task_id,
                    detail=reason,
                )
                raise PermissionError(reason)
        if scope is None:
            return
        reason = None
        if not isinstance(scope, PermissionScope):
            reason = "invalid PermissionScope"
        elif scope.project != principal.project:
            reason = f"cross-project scope mismatch ({scope.project} != {principal.project})"
        elif rel_path not in scope.allowed_rel_paths:
            reason = f"artifact path '{rel_path}' outside allowed_rel_paths"
        elif write_required and not scope.allow_write:
            reason = "write forbidden by effective PermissionScope (allow_write=False)"
        elif required_tool is not None and required_tool not in scope.allowed_tools:
            reason = f"tool '{required_tool}' outside allowed_tools"
        if reason is not None:
            self._audit_independent(
                principal.project,
                artifact_id,
                "permission_rejected",
                principal.worker,
                task_id=task_id,
                detail=reason,
            )
            raise PermissionError(reason)

    def _artifact_row(self, project: str, artifact_id: str) -> sqlite3.Row:
        row = self.db.execute(
            "SELECT * FROM sm_artifacts WHERE project=? AND artifact_id=?",
            (_id(project), _id(artifact_id)),
        ).fetchone()
        if not row:
            raise KeyError(artifact_id)
        return row

    def _active_intent(self, project: str, artifact_id: str) -> Optional[sqlite3.Row]:
        return self.db.execute(
            "SELECT * FROM sm_write_intents WHERE project=? AND artifact_id=? "
            "AND state IN ('prepared', 'needs_recovery')",
            (_id(project), _id(artifact_id)),
        ).fetchone()

    def _store_blob(self, data: bytes) -> str:
        digest = _sha256_bytes(data)
        if self.objects_dir.is_symlink() or not self.objects_dir.is_dir():
            raise PermissionError("invalid shared memory objects directory")
        dest = self.objects_dir / f"{digest}.blob"
        if dest.is_symlink():
            raise PermissionError("blob path cannot be a symlink")
        if dest.is_file():
            if _sha256_bytes(dest.read_bytes()) != digest:
                raise RuntimeError("corrupt blob detected in object store")
            return digest
        tmp = self.objects_dir / f".{digest}.{uuid.uuid4().hex}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(tmp, dest)
                _fsync_dir(self.objects_dir)
            except FileExistsError:
                if dest.is_symlink() or _sha256_bytes(dest.read_bytes()) != digest:
                    raise RuntimeError("corrupt blob detected in object store")
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass
        return digest

    def _load_blob(self, digest: str) -> bytes:
        if type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid sha256 digest")
        if self.objects_dir.is_symlink() or not self.objects_dir.is_dir():
            raise PermissionError("invalid shared memory objects directory")
        dest = self.objects_dir / f"{digest}.blob"
        if dest.is_symlink() or not dest.is_file():
            raise KeyError(digest)
        raw = dest.read_bytes()
        if _sha256_bytes(raw) != digest:
            raise RuntimeError("blob checksum mismatch")
        return raw

    def register_project(self, project: str, workspace_root: Path) -> Path:
        _id(project)
        root = _validate_workspace_root(workspace_root)
        with self._tx():
            self.db.execute(
                "INSERT OR IGNORE INTO sm_projects VALUES (?,?,?)",
                (project, str(root), time.time_ns()),
            )
            row = self.db.execute(
                "SELECT workspace_root FROM sm_projects WHERE project=?", (project,)
            ).fetchone()
            if not row or row["workspace_root"] != str(root):
                raise ValueError("project workspace_root conflict")
        return root

    def register_member(self, principal: Principal, session: SessionRef) -> None:
        if principal.project != session.project:
            raise PermissionError("cross-project member binding")
        identity = (
            _id(principal.project),
            _id(principal.worker),
            _id(session.harness),
            _id(session.runner),
            _id(session.native_id),
        )
        with self._tx():
            self._project_root(principal.project)
            self.db.execute("INSERT OR IGNORE INTO sm_members VALUES (?,?,?,?,?)", identity)
            row = self.db.execute(
                "SELECT * FROM sm_members WHERE project=? AND worker=?",
                (principal.project, principal.worker),
            ).fetchone()
            if not row or tuple(row) != identity:
                raise ValueError("member or native session already bound")

    def claim_artifact(
        self,
        principal: Principal,
        session: SessionRef,
        artifact_id: str,
        rel_path: str,
        *,
        kind: str = "file",
        task_id: Optional[str] = None,
        summary: str = "",
        scope: Optional[PermissionScope] = None,
        required_tool: Optional[str] = None,
    ) -> ArtifactSnapshot:
        _id(artifact_id)
        _id(kind)
        _validate_optional_task(task_id)
        _validate_summary(summary)
        with self._tx():
            self._require_member(principal, session)
            root = self._project_root(principal.project)
        try:
            norm_path, full_path = _validate_rel_path(root, rel_path)
        except PermissionError as exc:
            self._audit_independent(
                principal.project,
                artifact_id,
                "path_rejected",
                principal.worker,
                task_id=task_id,
                detail=f"{rel_path}: {exc}",
            )
            raise
        self._enforce_scope(
            principal,
            scope,
            artifact_id=artifact_id,
            rel_path=norm_path,
            write_required=True,
            required_tool=required_tool,
            task_id=task_id,
        )

        with self._tx():
            self._require_member(principal, session)
            existing = self.db.execute(
                "SELECT * FROM sm_artifacts WHERE project=? AND artifact_id=?",
                (principal.project, artifact_id),
            ).fetchone()
            if existing is not None:
                if (
                    existing["owner_worker"] == principal.worker
                    and existing["rel_path"] == norm_path
                    and existing["kind"] == kind
                ):
                    return self._row_to_snapshot(existing)
                raise PermissionError("artifact already claimed")
            by_path = self.db.execute(
                "SELECT 1 FROM sm_artifacts WHERE project=? AND rel_path=?",
                (principal.project, norm_path),
            ).fetchone()
            if by_path is not None:
                raise PermissionError("artifact path already claimed")
            now = time.time_ns()
            if full_path.is_file():
                raw = full_path.read_bytes()
                if len(raw) > MAX_ARTIFACT_BYTES:
                    raise ValueError("existing artifact exceeds byte limit")
                version = 1
                digest = self._store_blob(raw)
            else:
                version = 0
                digest = _sha256_bytes(b"")
            self.db.execute(
                "INSERT INTO sm_artifacts VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    principal.project,
                    artifact_id,
                    norm_path,
                    kind,
                    task_id,
                    principal.worker,
                    1,
                    version,
                    digest,
                    summary,
                    "active",
                    now,
                ),
            )
            if version == 1:
                self.db.execute(
                    "INSERT INTO sm_revisions(project, artifact_id, version, ownership_epoch, "
                    "author_worker, harness, runner, native_id, task_id, content_sha256, "
                    "byte_size, summary, created_ns) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        principal.project,
                        artifact_id,
                        1,
                        1,
                        principal.worker,
                        session.harness,
                        session.runner,
                        session.native_id,
                        task_id,
                        digest,
                        len(raw),
                        summary,
                        now,
                    ),
                )
            self._record_event(
                principal.project,
                artifact_id,
                "claimed",
                principal.worker,
                task_id=task_id,
                version=version,
                ownership_epoch=1,
                content_sha256=digest,
                detail=norm_path,
            )
            return self._row_to_snapshot(self._artifact_row(principal.project, artifact_id))

    def write_artifact(
        self,
        principal: Principal,
        session: SessionRef,
        artifact_id: str,
        content: str,
        *,
        expected_version: int,
        expected_epoch: int,
        task_id: Optional[str] = None,
        summary: str = "",
        scope: Optional[PermissionScope] = None,
        required_tool: Optional[str] = None,
    ) -> ArtifactSnapshot:
        _id(artifact_id)
        _validate_optional_task(task_id)
        _validate_summary(summary)
        if type(content) is not str:
            raise ValueError("content must be str")
        data = content.encode("utf-8")
        if len(data) > MAX_ARTIFACT_BYTES:
            raise ValueError("content exceeds maximum byte limit")
        if type(expected_version) is not int or expected_version < 0:
            raise ValueError("invalid expected_version")
        if type(expected_epoch) is not int or expected_epoch < 1:
            raise ValueError("invalid expected_epoch")

        # Validate member & project before reading artifact.
        self._require_member(principal, session)
        root = self._project_root(principal.project)
        row = self._artifact_row(principal.project, artifact_id)
        self._enforce_scope(
            principal,
            scope,
            artifact_id=artifact_id,
            rel_path=row["rel_path"],
            write_required=True,
            required_tool=required_tool,
            task_id=task_id,
        )

        def reject(reason: str, exc_cls=PermissionError):
            self._audit_independent(
                principal.project,
                artifact_id,
                "write_conflict_rejected",
                principal.worker,
                task_id=task_id,
                version=row["version"],
                ownership_epoch=row["ownership_epoch"],
                content_sha256=row["content_sha256"],
                detail=reason,
            )
            raise exc_cls(reason)

        if row["owner_worker"] != principal.worker:
            reject(f"not current owner (owner={row['owner_worker']})")
        if row["state"] != "active":
            reject(f"artifact state is {row['state']}", RuntimeError)
        if row["ownership_epoch"] != expected_epoch:
            reject(
                f"stale ownership epoch {expected_epoch} != {row['ownership_epoch']}",
                RuntimeError,
            )
        if row["version"] != expected_version:
            reject(
                f"stale version {expected_version} != {row['version']}",
                RuntimeError,
            )

        _, full_path = _validate_rel_path(root, row["rel_path"])
        if row["version"] > 0:
            if not full_path.is_file():
                reject("backing file missing on disk", RuntimeError)
            disk_digest = _sha256_bytes(full_path.read_bytes())
            if disk_digest != row["content_sha256"]:
                reject("disk content drift detected before write", RuntimeError)

        new_digest = self._store_blob(data)
        base_digest = row["content_sha256"]
        if row["version"] > 0:
            self._store_blob(full_path.read_bytes())

        intent_id = uuid.uuid4().hex
        conflict_reason = None
        # Phase 1 (Tx1): persist write-ahead intent before touching the working file.
        with self._tx():
            locked = self._artifact_row(principal.project, artifact_id)
            if self._active_intent(principal.project, artifact_id) is not None or locked["state"] == "frozen":
                conflict_reason = "artifact has pending write recovery; call reconcile_artifact first"
            elif (
                locked["owner_worker"] != principal.worker
                or locked["state"] != "active"
                or locked["ownership_epoch"] != expected_epoch
                or locked["version"] != expected_version
            ):
                conflict_reason = "concurrent state change during write"
            elif locked["version"] > 0 and (
                not full_path.is_file() or _sha256_bytes(full_path.read_bytes()) != locked["content_sha256"]
            ):
                conflict_reason = "disk content drift detected during write"
            elif locked["version"] == 0 and full_path.exists():
                conflict_reason = "unexpected file exists on disk for version 0"

            if conflict_reason is None:
                now = time.time_ns()
                self.db.execute(
                    "INSERT INTO sm_write_intents VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'prepared',?,NULL)",
                    (
                        intent_id,
                        principal.project,
                        artifact_id,
                        principal.worker,
                        session.harness,
                        session.runner,
                        session.native_id,
                        task_id if task_id is not None else locked["task_id"],
                        expected_version,
                        expected_epoch,
                        base_digest,
                        new_digest,
                        len(data),
                        summary or locked["summary"],
                        now,
                    ),
                )
                self._record_event(
                    principal.project,
                    artifact_id,
                    "write_intent_prepared",
                    principal.worker,
                    task_id=task_id if task_id is not None else locked["task_id"],
                    version=expected_version,
                    ownership_epoch=expected_epoch,
                    content_sha256=new_digest,
                    detail=intent_id,
                )
        if conflict_reason is not None:
            self._audit_independent(
                principal.project,
                artifact_id,
                "write_conflict_rejected",
                principal.worker,
                task_id=task_id,
                version=locked["version"],
                ownership_epoch=locked["ownership_epoch"],
                content_sha256=locked["content_sha256"],
                detail=conflict_reason,
            )
            raise RuntimeError(conflict_reason)

        # Phase 2 & Phase 3: atomic file replacement followed by ledger commit (Tx2).
        try:
            _atomic_write_bytes(root, full_path, data)
            with self._tx():
                locked = self._artifact_row(principal.project, artifact_id)
                intent_row = self.db.execute(
                    "SELECT * FROM sm_write_intents WHERE intent_id=?", (intent_id,)
                ).fetchone()
                if (
                    intent_row is None
                    or intent_row["state"] != "prepared"
                    or locked["owner_worker"] != principal.worker
                    or locked["ownership_epoch"] != expected_epoch
                    or locked["version"] != expected_version
                ):
                    raise RuntimeError("write intent invalidated before commit")
                new_version = locked["version"] + 1
                now = time.time_ns()
                self.db.execute(
                    "UPDATE sm_artifacts SET version=?, content_sha256=?, task_id=?, "
                    "summary=?, updated_ns=? WHERE project=? AND artifact_id=?",
                    (
                        new_version,
                        new_digest,
                        task_id if task_id is not None else locked["task_id"],
                        summary or locked["summary"],
                        now,
                        principal.project,
                        artifact_id,
                    ),
                )
                self.db.execute(
                    "INSERT INTO sm_revisions(project, artifact_id, version, ownership_epoch, "
                    "author_worker, harness, runner, native_id, task_id, content_sha256, "
                    "byte_size, summary, created_ns) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        principal.project,
                        artifact_id,
                        new_version,
                        locked["ownership_epoch"],
                        principal.worker,
                        session.harness,
                        session.runner,
                        session.native_id,
                        task_id if task_id is not None else locked["task_id"],
                        new_digest,
                        len(data),
                        summary or locked["summary"],
                        now,
                    ),
                )
                self.db.execute(
                    "UPDATE sm_write_intents SET state='committed', resolved_ns=? WHERE intent_id=?",
                    (now, intent_id),
                )
                self._record_event(
                    principal.project,
                    artifact_id,
                    "written",
                    principal.worker,
                    task_id=task_id if task_id is not None else locked["task_id"],
                    version=new_version,
                    ownership_epoch=locked["ownership_epoch"],
                    content_sha256=new_digest,
                    detail=summary or locked["rel_path"],
                )
                updated = self._artifact_row(principal.project, artifact_id)
            return self._row_to_snapshot(updated)
        except BaseException as exc:
            try:
                with self._tx():
                    self.db.execute(
                        "UPDATE sm_write_intents SET state='needs_recovery' "
                        "WHERE intent_id=? AND state='prepared'",
                        (intent_id,),
                    )
                    self.db.execute(
                        "UPDATE sm_artifacts SET state='frozen', updated_ns=? "
                        "WHERE project=? AND artifact_id=?",
                        (time.time_ns(), principal.project, artifact_id),
                    )
                    self._record_event(
                        principal.project,
                        artifact_id,
                        "write_commit_failed",
                        principal.worker,
                        task_id=task_id,
                        version=expected_version,
                        ownership_epoch=expected_epoch,
                        content_sha256=new_digest,
                        detail=f"{intent_id}:{type(exc).__name__}",
                    )
            except BaseException:
                pass
            raise

    def initiate_handoff(
        self,
        principal: Principal,
        session: SessionRef,
        artifact_id: str,
        to_worker: str,
        *,
        expected_version: int,
        expected_epoch: int,
        task_id: Optional[str] = None,
        note: str = "",
        prior_exited_verified: bool = False,
        prior_exit_evidence: str = "",
        ttl_seconds: int = 300,
        now_ns: Optional[int] = None,
    ) -> HandoffRecord:
        _id(artifact_id)
        _id(to_worker)
        _validate_optional_task(task_id)
        _validate_summary(note)
        if prior_exited_verified is not True or type(prior_exit_evidence) is not str or not prior_exit_evidence.strip():
            raise RuntimeError("verified prior execution exit required before handoff")
        if type(ttl_seconds) is not int or not 1 <= ttl_seconds <= 86400:
            raise ValueError("invalid handoff ttl_seconds")
        if to_worker == principal.worker:
            raise ValueError("cannot handoff to self")

        now = time.time_ns() if now_ns is None else now_ns
        with self._tx():
            self._require_member(principal, session)
            root = self._project_root(principal.project)
            target = self.db.execute(
                "SELECT 1 FROM sm_members WHERE project=? AND worker=?",
                (principal.project, to_worker),
            ).fetchone()
            if not target:
                raise PermissionError("handoff target not registered in project")
            row = self._artifact_row(principal.project, artifact_id)
            if self._active_intent(principal.project, artifact_id) is not None or row["state"] == "frozen":
                raise RuntimeError("artifact has pending write recovery; call reconcile_artifact first")
            if (
                row["owner_worker"] != principal.worker
                or row["state"] != "active"
                or row["version"] != expected_version
                or row["ownership_epoch"] != expected_epoch
            ):
                raise RuntimeError("artifact not eligible for handoff")
            _, full_path = _validate_rel_path(root, row["rel_path"])
            if row["version"] > 0:
                if not full_path.is_file():
                    raise RuntimeError("backing file missing on disk")
                if _sha256_bytes(full_path.read_bytes()) != row["content_sha256"]:
                    raise RuntimeError("disk content drift detected before handoff")
            hid = uuid.uuid4().hex
            expires_ns = now + ttl_seconds * 10**9
            self.db.execute(
                "UPDATE sm_artifacts SET state='handoff_pending', updated_ns=? "
                "WHERE project=? AND artifact_id=?",
                (now, principal.project, artifact_id),
            )
            self.db.execute(
                "INSERT INTO sm_handoffs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)",
                (
                    hid,
                    principal.project,
                    artifact_id,
                    principal.worker,
                    to_worker,
                    row["ownership_epoch"],
                    row["version"],
                    row["content_sha256"],
                    task_id,
                    note,
                    1,
                    prior_exit_evidence.strip(),
                    expires_ns,
                    "pending",
                    now,
                ),
            )
            self._record_event(
                principal.project,
                artifact_id,
                "handoff_initiated",
                principal.worker,
                task_id=task_id,
                version=row["version"],
                ownership_epoch=row["ownership_epoch"],
                content_sha256=row["content_sha256"],
                detail=f"{principal.worker}->{to_worker}:{hid}",
            )
            return HandoffRecord(
                handoff_id=hid,
                project=principal.project,
                artifact_id=artifact_id,
                from_worker=principal.worker,
                to_worker=to_worker,
                from_epoch=row["ownership_epoch"],
                expected_version=row["version"],
                expected_sha256=row["content_sha256"],
                task_id=task_id,
                note=note,
                expires_ns=expires_ns,
                state="pending",
            )

    def accept_handoff(
        self,
        recipient: Principal,
        session: SessionRef,
        handoff_id: str,
        *,
        expected_sha256: Optional[str] = None,
        now_ns: Optional[int] = None,
    ) -> ArtifactSnapshot:
        _id(handoff_id)
        now = time.time_ns() if now_ns is None else now_ns
        expired = False
        with self._tx():
            self._require_member(recipient, session)
            h = self.db.execute(
                "SELECT * FROM sm_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            if not h:
                raise KeyError(handoff_id)
            if h["project"] != recipient.project or h["to_worker"] != recipient.worker:
                raise PermissionError("handoff outside recipient scope")
            if h["state"] != "pending":
                raise RuntimeError(f"handoff not pending ({h['state']})")
            art = self._artifact_row(h["project"], h["artifact_id"])
            if art["state"] != "handoff_pending" or art["ownership_epoch"] != h["from_epoch"]:
                raise RuntimeError("artifact state inconsistent with handoff")
            if now > h["expires_ns"]:
                self.db.execute(
                    "UPDATE sm_handoffs SET state='expired', resolved_ns=? WHERE handoff_id=?",
                    (now, handoff_id),
                )
                self.db.execute(
                    "UPDATE sm_artifacts SET state='active', updated_ns=? "
                    "WHERE project=? AND artifact_id=?",
                    (now, h["project"], h["artifact_id"]),
                )
                self._record_event(
                    h["project"],
                    h["artifact_id"],
                    "handoff_rejected",
                    recipient.worker,
                    task_id=h["task_id"],
                    version=art["version"],
                    ownership_epoch=art["ownership_epoch"],
                    content_sha256=art["content_sha256"],
                    detail=f"expired:{handoff_id}",
                )
                expired = True
            else:
                if expected_sha256 is not None and expected_sha256 != h["expected_sha256"]:
                    raise RuntimeError("expected_sha256 mismatch")
                root = self._project_root(h["project"])
                _, full_path = _validate_rel_path(root, art["rel_path"])
                if art["version"] > 0:
                    if not full_path.is_file():
                        raise RuntimeError("backing file missing on disk")
                    if _sha256_bytes(full_path.read_bytes()) != h["expected_sha256"]:
                        raise RuntimeError("disk content changed during handoff")
                new_epoch = art["ownership_epoch"] + 1
                self.db.execute(
                    "UPDATE sm_handoffs SET state='accepted', resolved_ns=? WHERE handoff_id=?",
                    (now, handoff_id),
                )
                self.db.execute(
                    "UPDATE sm_artifacts SET owner_worker=?, ownership_epoch=?, state='active', "
                    "task_id=?, updated_ns=? WHERE project=? AND artifact_id=?",
                    (
                        recipient.worker,
                        new_epoch,
                        h["task_id"] if h["task_id"] is not None else art["task_id"],
                        now,
                        h["project"],
                        h["artifact_id"],
                    ),
                )
                self._record_event(
                    h["project"],
                    h["artifact_id"],
                    "handoff_accepted",
                    recipient.worker,
                    task_id=h["task_id"],
                    version=art["version"],
                    ownership_epoch=new_epoch,
                    content_sha256=art["content_sha256"],
                    detail=f"{h['from_worker']}->{recipient.worker}:{handoff_id}",
                )
                updated = self._artifact_row(h["project"], h["artifact_id"])
        if expired:
            raise RuntimeError("handoff expired")
        return self._row_to_snapshot(updated)

    def cancel_handoff(
        self,
        principal: Principal,
        session: SessionRef,
        handoff_id: str,
        *,
        reason: str = "cancelled by owner",
    ) -> ArtifactSnapshot:
        _id(handoff_id)
        _validate_summary(reason)
        now = time.time_ns()
        with self._tx():
            self._require_member(principal, session)
            h = self.db.execute(
                "SELECT * FROM sm_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            if not h:
                raise KeyError(handoff_id)
            if h["project"] != principal.project or h["from_worker"] != principal.worker:
                raise PermissionError("only initiating owner can cancel handoff")
            if h["state"] != "pending":
                raise RuntimeError(f"handoff not pending ({h['state']})")
            self.db.execute(
                "UPDATE sm_handoffs SET state='cancelled', resolved_ns=? WHERE handoff_id=?",
                (now, handoff_id),
            )
            self.db.execute(
                "UPDATE sm_artifacts SET state='active', updated_ns=? "
                "WHERE project=? AND artifact_id=?",
                (now, h["project"], h["artifact_id"]),
            )
            art = self._artifact_row(h["project"], h["artifact_id"])
            self._record_event(
                h["project"],
                h["artifact_id"],
                "handoff_cancelled",
                principal.worker,
                task_id=h["task_id"],
                version=art["version"],
                ownership_epoch=art["ownership_epoch"],
                content_sha256=art["content_sha256"],
                detail=reason,
            )
            return self._row_to_snapshot(art)

    def read_artifact(
        self,
        principal: Principal,
        session: SessionRef,
        artifact_id: str,
        *,
        expected_version: Optional[int] = None,
        expected_sha256: Optional[str] = None,
        scope: Optional[PermissionScope] = None,
        required_tool: Optional[str] = None,
    ) -> ArtifactSnapshot:
        _id(artifact_id)
        self._require_member(principal, session)
        root = self._project_root(principal.project)
        row = self._artifact_row(principal.project, artifact_id)
        self._enforce_scope(
            principal,
            scope,
            artifact_id=artifact_id,
            rel_path=row["rel_path"],
            write_required=False,
            required_tool=required_tool,
            task_id=row["task_id"],
        )
        if self._active_intent(principal.project, artifact_id) is not None or row["state"] == "frozen":
            raise RuntimeError("artifact has pending write recovery; call reconcile_artifact first")
        if expected_version is not None and row["version"] != expected_version:
            raise RuntimeError("artifact version mismatch")
        if expected_sha256 is not None and row["content_sha256"] != expected_sha256:
            raise RuntimeError("artifact sha256 mismatch")
        _, full_path = _validate_rel_path(root, row["rel_path"])
        content: Optional[str] = None
        if row["version"] > 0:
            if not full_path.is_file():
                raise RuntimeError("backing file missing on disk")
            raw = full_path.read_bytes()
            if _sha256_bytes(raw) != row["content_sha256"]:
                raise RuntimeError("disk content drift detected on read")
            content = raw.decode("utf-8")
        with self._tx():
            self._record_event(
                principal.project,
                artifact_id,
                "read_verified",
                principal.worker,
                task_id=row["task_id"],
                version=row["version"],
                ownership_epoch=row["ownership_epoch"],
                content_sha256=row["content_sha256"],
                detail=row["rel_path"],
            )
        return self._row_to_snapshot(row, content=content)

    def index(self, principal: Principal, session: SessionRef) -> Tuple[ArtifactSnapshot, ...]:
        self._require_member(principal, session)
        rows = self.db.execute(
            "SELECT * FROM sm_artifacts WHERE project=? ORDER BY artifact_id",
            (principal.project,),
        ).fetchall()
        return tuple(self._row_to_snapshot(r) for r in rows)

    def revisions(
        self, principal: Principal, session: SessionRef, artifact_id: str
    ) -> Tuple[dict, ...]:
        _id(artifact_id)
        self._require_member(principal, session)
        rows = self.db.execute(
            "SELECT * FROM sm_revisions WHERE project=? AND artifact_id=? ORDER BY version",
            (principal.project, artifact_id),
        ).fetchall()
        return tuple(dict(r) for r in rows)

    def events(
        self, principal: Principal, session: SessionRef, *, artifact_id: Optional[str] = None
    ) -> Tuple[dict, ...]:
        self._require_member(principal, session)
        if artifact_id is None:
            rows = self.db.execute(
                "SELECT * FROM sm_events WHERE project=? ORDER BY seq",
                (principal.project,),
            ).fetchall()
        else:
            rows = self.db.execute(
                "SELECT * FROM sm_events WHERE project=? AND artifact_id=? ORDER BY seq",
                (principal.project, _id(artifact_id)),
            ).fetchall()
        return tuple(dict(r) for r in rows)

    def get_cursor(self, principal: Principal, session: SessionRef) -> int:
        self._require_member(principal, session)
        row = self.db.execute(
            "SELECT last_seq FROM sm_read_cursors WHERE project=? AND worker=?",
            (principal.project, principal.worker),
        ).fetchone()
        return int(row["last_seq"]) if row else 0

    def read_incremental(
        self,
        principal: Principal,
        session: SessionRef,
        *,
        after_seq: Optional[int] = None,
        limit: int = 100,
        advance_cursor: bool = False,
    ) -> Tuple[int, Tuple[dict, ...]]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid limit")
        if after_seq is not None and (type(after_seq) is not int or after_seq < 0):
            raise ValueError("invalid after_seq")
        with self._tx():
            self._require_member(principal, session)
            start = (
                after_seq
                if after_seq is not None
                else self.get_cursor(principal, session)
            )
            rows = self.db.execute(
                "SELECT * FROM sm_events WHERE project=? AND seq>? ORDER BY seq LIMIT ?",
                (principal.project, start, limit),
            ).fetchall()
            events = tuple(dict(r) for r in rows)
            next_seq = events[-1]["seq"] if events else start
            if advance_cursor and events:
                self.db.execute(
                    "INSERT INTO sm_read_cursors(project, worker, last_seq, updated_ns) "
                    "VALUES (?,?,?,?) ON CONFLICT(project, worker) DO UPDATE SET "
                    "last_seq=excluded.last_seq, updated_ns=excluded.updated_ns",
                    (principal.project, principal.worker, next_seq, time.time_ns()),
                )
            return next_seq, events

    def pending_intents(self, principal: Principal, session: SessionRef) -> Tuple[dict, ...]:
        self._require_member(principal, session)
        rows = self.db.execute(
            "SELECT * FROM sm_write_intents WHERE project=? AND state IN ('prepared', 'needs_recovery') "
            "ORDER BY created_ns",
            (principal.project,),
        ).fetchall()
        return tuple(dict(r) for r in rows)

    def read_blob(self, principal: Principal, session: SessionRef, sha256_hex: str) -> str:
        """Read preserved immutable blob content (e.g., failed write target) for auditing."""
        self._require_member(principal, session)
        self._project_root(principal.project)
        if type(sha256_hex) is not str or not re.fullmatch(r"[0-9a-f]{64}", sha256_hex):
            raise ValueError("invalid sha256 digest")
        in_project = self.db.execute(
            "SELECT 1 FROM sm_artifacts WHERE project=? AND content_sha256=? "
            "UNION ALL "
            "SELECT 1 FROM sm_revisions WHERE project=? AND content_sha256=? "
            "UNION ALL "
            "SELECT 1 FROM sm_write_intents WHERE project=? AND (base_sha256=? OR target_sha256=?) "
            "LIMIT 1",
            (
                principal.project,
                sha256_hex,
                principal.project,
                sha256_hex,
                principal.project,
                sha256_hex,
                sha256_hex,
            ),
        ).fetchone()
        if not in_project:
            raise PermissionError("blob outside project scope")
        return self._load_blob(sha256_hex).decode("utf-8")

    def reconcile_artifact(
        self,
        principal: Principal,
        session: SessionRef,
        artifact_id: str,
        *,
        policy: str = "rollback",
        evidence: str = "",
        prior_writer_fenced: bool = False,
        trusted_host_override: bool = False,
        scope: Optional[PermissionScope] = None,
        required_tool: Optional[str] = None,
    ) -> RecoveryResult:
        """Deterministically inspect or recover an artifact after a write-commit crash."""
        _id(artifact_id)
        if policy not in ("rollback", "roll_forward", "inspect_only"):
            raise ValueError("policy must be rollback, roll_forward, or inspect_only")
        if prior_writer_fenced is not True or type(evidence) is not str or not evidence.strip() or len(evidence) > 1024:
            raise ValueError("verified prior_writer_fenced=True and nonempty evidence required")

        self._require_member(principal, session)
        root = self._project_root(principal.project)
        pre_row = self._artifact_row(principal.project, artifact_id)
        self._enforce_scope(
            principal,
            scope,
            artifact_id=artifact_id,
            rel_path=pre_row["rel_path"],
            write_required=(policy != "inspect_only"),
            required_tool=required_tool,
            task_id=pre_row["task_id"],
        )
        quarantine_msg = None
        with self._tx():
            row = self._artifact_row(principal.project, artifact_id)
            intent = self._active_intent(principal.project, artifact_id)
            if not trusted_host_override:
                if row["owner_worker"] != principal.worker:
                    raise PermissionError("only current artifact owner or trusted host may reconcile")
                if intent is not None and (
                    intent["worker"] != principal.worker
                    or (intent["harness"], intent["runner"], intent["native_id"])
                    != (session.harness, session.runner, session.native_id)
                    or intent["expected_epoch"] != row["ownership_epoch"]
                    or intent["expected_version"] != row["version"]
                ):
                    raise PermissionError("write intent owner, session, epoch, or version mismatch")
            _, full_path = _validate_rel_path(root, row["rel_path"])

            if full_path.is_file():
                disk_sha = _sha256_bytes(full_path.read_bytes())
                disk_exists = True
            else:
                disk_sha = _sha256_bytes(b"")
                disk_exists = False

            if intent is None and row["state"] != "frozen":
                if (row["version"] == 0 and not disk_exists) or (
                    row["version"] > 0 and disk_exists and disk_sha == row["content_sha256"]
                ):
                    return RecoveryResult(
                        project=principal.project,
                        artifact_id=artifact_id,
                        status="already_consistent",
                        action="noop",
                        disk_matches="base" if disk_exists else "missing",
                        version=row["version"],
                        ownership_epoch=row["ownership_epoch"],
                        content_sha256=row["content_sha256"],
                    )
                quarantine_msg = "uncontrolled external modification detected; manual quarantine required"
            elif intent is None:
                quarantine_msg = "frozen artifact missing active write intent; manual quarantine required"
            else:
                base_sha = intent["base_sha256"]
                target_sha = intent["target_sha256"]
                if (intent["expected_version"] == 0 and not disk_exists) or (
                    intent["expected_version"] > 0 and disk_exists and disk_sha == base_sha
                ):
                    disk_matches = "base" if disk_exists else "missing"
                    if policy == "inspect_only":
                        return RecoveryResult(
                            project=principal.project,
                            artifact_id=artifact_id,
                            status="inspect_only",
                            action="none",
                            disk_matches=disk_matches,
                            version=row["version"],
                            ownership_epoch=row["ownership_epoch"],
                            content_sha256=row["content_sha256"],
                            preserved_target_sha256=target_sha,
                            intent_id=intent["intent_id"],
                        )
                    now = time.time_ns()
                    self.db.execute(
                        "UPDATE sm_write_intents SET state='aborted', resolved_ns=? WHERE intent_id=?",
                        (now, intent["intent_id"]),
                    )
                    self.db.execute(
                        "UPDATE sm_artifacts SET state='active', updated_ns=? WHERE project=? AND artifact_id=?",
                        (now, principal.project, artifact_id),
                    )
                    self._record_event(
                        principal.project,
                        artifact_id,
                        "write_recovered_aborted",
                        principal.worker,
                        task_id=intent["task_id"],
                        version=row["version"],
                        ownership_epoch=row["ownership_epoch"],
                        content_sha256=row["content_sha256"],
                        detail=f"{intent['intent_id']}:{evidence.strip()}",
                    )
                    return RecoveryResult(
                        project=principal.project,
                        artifact_id=artifact_id,
                        status="aborted",
                        action="cleared_unapplied_intent",
                        disk_matches=disk_matches,
                        version=row["version"],
                        ownership_epoch=row["ownership_epoch"],
                        content_sha256=row["content_sha256"],
                        preserved_target_sha256=target_sha,
                        intent_id=intent["intent_id"],
                    )

                if disk_exists and disk_sha == target_sha:
                    # Preserve target in object store before any rollback.
                    self._store_blob(full_path.read_bytes())
                    if policy == "inspect_only":
                        return RecoveryResult(
                            project=principal.project,
                            artifact_id=artifact_id,
                            status="inspect_only",
                            action="none",
                            disk_matches="target",
                            version=row["version"],
                            ownership_epoch=row["ownership_epoch"],
                            content_sha256=row["content_sha256"],
                            preserved_target_sha256=target_sha,
                            intent_id=intent["intent_id"],
                        )
                    now = time.time_ns()
                    if policy == "rollback":
                        if intent["expected_version"] == 0:
                            full_path.unlink(missing_ok=True)
                            _fsync_dir(full_path.parent)
                        else:
                            base_bytes = self._load_blob(base_sha)
                            _atomic_write_bytes(root, full_path, base_bytes)
                        self.db.execute(
                            "UPDATE sm_write_intents SET state='aborted', resolved_ns=? WHERE intent_id=?",
                            (now, intent["intent_id"]),
                        )
                        self.db.execute(
                            "UPDATE sm_artifacts SET state='active', updated_ns=? WHERE project=? AND artifact_id=?",
                            (now, principal.project, artifact_id),
                        )
                        self._record_event(
                            principal.project,
                            artifact_id,
                            "write_recovered_rollback",
                            principal.worker,
                            task_id=intent["task_id"],
                            version=row["version"],
                            ownership_epoch=row["ownership_epoch"],
                            content_sha256=row["content_sha256"],
                            detail=f"{intent['intent_id']}:preserved={target_sha}:{evidence.strip()}",
                        )
                        return RecoveryResult(
                            project=principal.project,
                            artifact_id=artifact_id,
                            status="rolled_back",
                            action="restored_base_file",
                            disk_matches="target",
                            version=row["version"],
                            ownership_epoch=row["ownership_epoch"],
                            content_sha256=row["content_sha256"],
                            preserved_target_sha256=target_sha,
                            intent_id=intent["intent_id"],
                        )
                    # policy == "roll_forward"
                    if (
                        row["owner_worker"] != intent["worker"]
                        or row["ownership_epoch"] != intent["expected_epoch"]
                        or row["version"] != intent["expected_version"]
                    ):
                        raise RuntimeError("ownership or version expired; cannot roll_forward")
                    new_version = row["version"] + 1
                    self.db.execute(
                        "UPDATE sm_artifacts SET version=?, content_sha256=?, task_id=?, "
                        "summary=?, state='active', updated_ns=? WHERE project=? AND artifact_id=?",
                        (
                            new_version,
                            target_sha,
                            intent["task_id"] if intent["task_id"] is not None else row["task_id"],
                            intent["summary"] or row["summary"],
                            now,
                            principal.project,
                            artifact_id,
                        ),
                    )
                    self.db.execute(
                        "INSERT INTO sm_revisions(project, artifact_id, version, ownership_epoch, "
                        "author_worker, harness, runner, native_id, task_id, content_sha256, "
                        "byte_size, summary, created_ns) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            principal.project,
                            artifact_id,
                            new_version,
                            row["ownership_epoch"],
                            intent["worker"],
                            intent["harness"],
                            intent["runner"],
                            intent["native_id"],
                            intent["task_id"] if intent["task_id"] is not None else row["task_id"],
                            target_sha,
                            intent["target_byte_size"],
                            intent["summary"] or row["summary"],
                            now,
                        ),
                    )
                    self.db.execute(
                        "UPDATE sm_write_intents SET state='committed', resolved_ns=? WHERE intent_id=?",
                        (now, intent["intent_id"]),
                    )
                    self._record_event(
                        principal.project,
                        artifact_id,
                        "write_recovered_roll_forward",
                        principal.worker,
                        task_id=intent["task_id"],
                        version=new_version,
                        ownership_epoch=row["ownership_epoch"],
                        content_sha256=target_sha,
                        detail=f"{intent['intent_id']}:{evidence.strip()}",
                    )
                    return RecoveryResult(
                        project=principal.project,
                        artifact_id=artifact_id,
                        status="rolled_forward",
                        action="committed_target_version",
                        disk_matches="target",
                        version=new_version,
                        ownership_epoch=row["ownership_epoch"],
                        content_sha256=target_sha,
                        preserved_target_sha256=target_sha,
                        intent_id=intent["intent_id"],
                    )
                quarantine_msg = "uncontrolled external modification detected; manual quarantine required"

        if quarantine_msg is not None:
            self._audit_independent(
                principal.project,
                artifact_id,
                "external_drift_quarantined",
                principal.worker,
                version=row["version"],
                ownership_epoch=row["ownership_epoch"],
                content_sha256=disk_sha,
                detail=f"{quarantine_msg}:{evidence.strip()}",
            )
            raise RuntimeError(quarantine_msg)
        raise RuntimeError("unreachable recovery state")

    @staticmethod
    def _row_to_snapshot(row: sqlite3.Row, *, content: Optional[str] = None) -> ArtifactSnapshot:
        return ArtifactSnapshot(
            project=row["project"],
            artifact_id=row["artifact_id"],
            rel_path=row["rel_path"],
            kind=row["kind"],
            task_id=row["task_id"],
            owner_worker=row["owner_worker"],
            ownership_epoch=row["ownership_epoch"],
            version=row["version"],
            content_sha256=row["content_sha256"],
            summary=row["summary"],
            state=row["state"],
            content=content,
        )
