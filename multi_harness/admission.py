"""Host-only, version-pinned task plans for already registered sessions."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from graphlib import TopologicalSorter
import hashlib
import json
from pathlib import PurePosixPath
import re
import time
from types import MappingProxyType

from .adapter import SessionRef
from .message_store import Principal
from .permission_boundary import PermissionScope, intersect_scopes
from .team_workspace import AssignmentRecord
from .shared_memory import _validate_rel_path


class Denied(PermissionError):
    pass


def require(ok, reason):
    if not ok:
        raise Denied(reason)


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=sorted,
                      allow_nan=False)


def fingerprint(value):
    return hashlib.sha256(encode(asdict(value)).encode()).hexdigest()


def valid_hash(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}", value) and value != "0"*64


@dataclass(frozen=True)
class Evidence:
    session: SessionRef
    version: str
    config_sha256: str
    proof_sha256: str
    expires_ns: int
    scope: PermissionScope
    enforced: frozenset[str]


@dataclass(frozen=True)
class Task:
    assignment: AssignmentRecord
    body: str | None
    scope: PermissionScope
    evidence: Evidence
    required: frozenset[str] = frozenset()
    dependencies: tuple[tuple[str, str], ...] = ()
    kind: str = "root"
    parent: str | None = None
    instruction: str | None = None


@dataclass(frozen=True)
class Plan:
    host: Principal
    scope: PermissionScope
    deadline_ns: int
    parallel: int
    budget: int
    delegates: int
    hops: int
    tasks: tuple[Task, ...]


def check_scope(scope, project):
    require(type(scope) is PermissionScope and scope.project == project and
            type(scope.allow_write) is bool, "invalid permission scope")
    for names in (scope.allowed_tools, scope.allowed_rel_paths, scope.allowed_extensions):
        require(type(names) is frozenset and all(type(x) is str and x.strip() for x in names),
                "invalid permission set")
    for path in scope.allowed_rel_paths:
        p = PurePosixPath(path)
        require(p.parts and not p.is_absolute() and ".." not in p.parts and str(p) == path
                and "\\" not in path and "\0" not in path, "unsafe resource path")


class Admission:
    """The host supplies the approved digest and independent live adapter reader."""

    def __init__(self, plan, approval, registry, observe):
        require(fingerprint(plan) == approval, "plan approval mismatch")
        self.plan, self.approval = plan, approval
        self.registry, self.observe = registry, observe
        self.check_live = None
        self.tasks = MappingProxyType({t.assignment.task_id: t for t in plan.tasks})
        require(len(self.tasks) == len(plan.tasks) > 0, "duplicate or empty task plan")
        project = plan.host.project
        check_scope(plan.scope, project)
        require(type(plan.deadline_ns) is int and plan.deadline_ns < 2**63,
                "invalid plan deadline")
        require(type(plan.tasks) is tuple and all(type(v) is int and 0 <= v <= 2**31-1
                for v in (plan.budget, plan.hops, plan.delegates, plan.parallel))
                and 1 <= plan.parallel <= 32, "invalid budget")
        graph = {}
        for key, task in self.tasks.items():
            a = task.assignment
            check_scope(task.scope, project)
            check_scope(task.evidence.scope, project)
            require(a.project == project and a.worker != plan.host.worker and
                    type(a.epoch) is int and a.epoch > 0 and a.state == "active" and
                    task.scope.task_id == key and task.scope.role == a.role_id,
                    "wrong task binding")
            require(type(task.required) is frozenset and
                    all(type(x) is str and x.strip() for x in task.required),
                    "invalid hard limits")
            require(task.kind in ("root", "delegate", "message") and
                    (task.parent is None) == (task.kind == "root"), "invalid task origin")
            require((task.kind == "message" and task.body is None) or
                    (type(task.body) is str and task.body.strip() and len(task.body.encode()) <= 4096),
                    "invalid planned content")
            require(task.instruction is None or (type(task.instruction) is str and
                    1 <= len(task.instruction.encode()) <= 1024), "invalid instruction")
            deps = dict(task.dependencies)
            require(len(deps) == len(task.dependencies) and deps.keys() <= self.tasks.keys()
                    and all(valid_hash(v) for v in deps.values()), "invalid dependencies")
            graph[key] = set(deps)
            if task.parent is not None:
                require(task.parent in self.tasks, "unknown parent")
                graph[key].add(task.parent)
                if task.kind == "delegate":
                    parent = self.tasks[task.parent]
                    require(task.required >= parent.required and
                            intersect_scopes(task.scope, parent.scope).allowed_tools == task.scope.allowed_tools
                            and task.scope.allowed_rel_paths <= parent.scope.allowed_rel_paths
                            and task.scope.allowed_extensions <= parent.scope.allowed_extensions
                            and (not task.scope.allow_write or parent.scope.allow_write),
                            "delegation expands permissions")
        tuple(TopologicalSorter(graph).static_order())

    def install(self, c):
        """One approved plan per dedicated ledger. Never upgrade a live queue."""
        p = self.plan
        with c.store._tx():
            require(c.admission is self and not c._one("SELECT 1 FROM coord_tasks")
                    and not c._one("SELECT 1 FROM messages"), "dedicated empty ledger required")
            c.configure(p.host.project, parallel=p.parallel, budget=p.budget,
                        delegates=p.delegates, hops=p.hops)
            c.db.execute("CREATE TABLE managed_plan(project TEXT PRIMARY KEY, digest TEXT NOT NULL,"
                         " header TEXT NOT NULL)")
            header = asdict(p)
            del header["tasks"]
            c.db.execute("INSERT INTO managed_plan VALUES (?,?,?)",
                         (p.host.project, self.approval, encode(header)))
            c.db.execute("CREATE TABLE managed_tasks(task TEXT PRIMARY KEY, spec TEXT NOT NULL)")
            c.db.executemany("INSERT INTO managed_tasks VALUES (?,?)",
                             [(key, encode(asdict(t))) for key,t in self.tasks.items()])
            c.db.execute("CREATE UNIQUE INDEX managed_no_retry ON dispatch_attempts(project,message_id)")
            c.db.execute("CREATE TABLE managed_reviews(task TEXT, version TEXT NOT NULL,"
                         " evidence TEXT NOT NULL, review_id TEXT UNIQUE NOT NULL,"
                         " at_ns INTEGER NOT NULL, PRIMARY KEY(task,review_id))")
            c.db.execute("CREATE TABLE managed_audit(task TEXT, operation TEXT, decision TEXT,"
                         " reason TEXT, binding TEXT, at_ns INTEGER)")

    @classmethod
    def restore(cls, c, approval, registry, observe):
        def scope(raw):
            for field in ("allowed_tools","allowed_rel_paths","allowed_extensions"):
                raw[field] = frozenset(raw[field])
            return PermissionScope(**raw)
        rows = c.db.execute("SELECT project,header FROM managed_plan WHERE digest=?", (approval,)).fetchall()
        require(len(rows) == 1, "missing or ambiguous plan approval")
        project, header = rows[0]
        fields = json.loads(header)
        require(fields["host"]["project"] == project, "plan project mismatch")
        fields["host"] = Principal(**fields["host"])
        fields["scope"] = scope(fields["scope"])
        tasks = []
        for row in c.db.execute("SELECT spec FROM managed_tasks ORDER BY rowid"):
            t = json.loads(row[0])
            t["scope"] = scope(t["scope"])
            t["assignment"] = AssignmentRecord(**t["assignment"])
            t["dependencies"] = tuple(tuple(item) for item in t["dependencies"])
            t["required"] = frozenset(t["required"])
            e = t["evidence"]
            e["session"] = SessionRef(**e["session"])
            e["scope"] = scope(e["scope"])
            e["enforced"] = frozenset(e["enforced"])
            t["evidence"] = Evidence(**e)
            tasks.append(Task(**t))
        return cls(Plan(tasks=tuple(tasks), **fields),approval,registry,observe)

    def validate(self, c, key, operation, guard=None):
        p = self.plan
        project = p.host.project
        require(fingerprint(p) == self.approval and key in self.tasks, "unapproved task")
        require(tuple(c._policy(project))[1:] == (p.parallel, p.budget, p.delegates, p.hops),
                "budget drift")
        t = self.tasks[key]
        require(c._one("SELECT 1 FROM managed_tasks WHERE task=? AND spec=?",
                       key, encode(asdict(t))), "task definition drift")
        a = t.assignment
        s = SessionRef(a.harness, a.runner, project, a.native_id)
        member = Principal(project, a.worker)
        c._member(member, s)
        c.team.sm._require_member(member, s)
        try:
            current = c.team.active_assignment(project,key)
        except KeyError as exc:
            raise Denied("stale appointment") from exc
        require(current == a, "stale appointment")
        for dep, version in t.dependencies:
            require(self.accepted(c, dep, version),
                    "dependency not accepted")
        adapter = self.registry.resolve(s)
        if guard is not None:
            require(guard.session == s and guard.adapter is adapter, "wrong native adapter")
        e = self.observe(adapter, s)
        require(type(e) is Evidence and e == t.evidence and e.session == s and
                type(e.version) is str and e.version.strip() and valid_hash(e.config_sha256)
                and valid_hash(e.proof_sha256), "native evidence drift")
        check_scope(e.scope, project)
        require(type(e.enforced) is frozenset and t.required <= e.enforced,
                "native restriction unverified")
        effective = c.team.effective_permissions(project, key, project_scope=p.scope,
                                                task_scope=t.scope, native_scope=e.scope)
        require(effective == t.scope and "get_message" in effective.allowed_tools,
                "permission intersection insufficient")
        if operation == "discover":
            require("list_workers" in effective.allowed_tools, "discovery not authorized")
        if operation == "send":
            require("send_message" in effective.allowed_tools, "send not authorized")
        if operation in ("intent", "deliver", "read", "send", "parent", "discover"):
            row = c._task(project, key)
            msg = c.store._read(project, key)
            sender = p.host.worker if t.parent is None else self.tasks[t.parent].assignment.worker
            require(row and (row["worker"], row["parent"], row["kind"]) == (a.worker,t.parent,t.kind)
                    and (msg.sender, msg.recipient) == (sender,a.worker)
                    and (t.body is None or msg.body == t.body),
                    "delivery binding drift")
            if operation in ("intent", "deliver"):
                used = c._one("SELECT count(*) FROM dispatch_attempts WHERE project=?", project)[0]
                require(used < p.budget + int(operation == "deliver"), "turn budget exhausted")
        require(type(e.expires_ns) is int and time.time_ns() < min(e.expires_ns, p.deadline_ns),
                "expired authorization")
        return t

    def ready_roots(self, c):
        require(c.admission is self and c._one("SELECT 1 FROM managed_plan WHERE digest=?",
                self.approval), "wrong plan")
        return tuple(key for key,t in self.tasks.items() if t.kind == "root"
                     and not c._task(self.plan.host.project, key)
                     and all(self.accepted(c,dep,version) for dep,version in t.dependencies))

    def submit_ready(self, c):
        submitted = []
        for key in self.ready_roots(c):
            task = self.tasks[key]
            submitted.append(c.seed(self.plan.host,key,task.assignment.worker,task.body))
        return tuple(submitted)

    def _review(self, c, key, version):
        a = self.tasks[key].assignment
        row = c._one("""
            SELECT r.review_id, r.verdict, f.rel_path
            FROM tw_reviews r JOIN sm_artifacts f USING(project,artifact_id)
            JOIN sm_revisions v USING(project,artifact_id,version)
            WHERE r.project=? AND r.task_id=? AND r.content_sha256=?
              AND r.version=f.version AND r.content_sha256=f.content_sha256
              AND v.content_sha256=r.content_sha256 AND v.task_id=r.task_id
              AND f.state='active' AND r.author_worker=v.author_worker
              AND v.author_worker=? AND v.native_id=? AND v.runner=? AND v.harness=?
              AND r.reviewer_worker<>v.author_worker
              AND NOT EXISTS (SELECT 1 FROM sm_write_intents i WHERE i.project=f.project
                              AND i.artifact_id=f.artifact_id AND i.state IN ('prepared','needs_recovery'))
            ORDER BY r.rowid DESC LIMIT 1
        """,a.project,key,version,a.worker,a.native_id,a.runner,a.harness)
        if not row or row["verdict"] != "approved" or row["rel_path"] not in self.tasks[key].scope.allowed_rel_paths:
            return None
        root = c.team.sm._project_root(a.project)
        _, path = _validate_rel_path(root,row["rel_path"])
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != version:
            return None
        return row["review_id"]

    def accepted(self, c, task, version):
        row = c._one("SELECT version,review_id FROM managed_reviews WHERE task=? ORDER BY rowid DESC LIMIT 1",
                     task)
        return bool(row and row["version"] == version and row["review_id"] == self._review(c,task,version))

    def accept_version(self, c, task, version, evidence):
        """Record host test evidence only for an independently approved live revision."""
        with c._checked(task,"accept"):
            require(c.admission is self and valid_hash(version) and valid_hash(evidence),
                    "missing acceptance evidence")
            project = self.plan.host.project
            c._authorize(project, task, "parent")
            require(c.inspect(project, task)["phase"] == "completed", "unfinished task")
            review = self._review(c,task,version)
            require(review is not None, "current independent review required")
            require(not c._one("SELECT 1 FROM managed_reviews WHERE task=? AND review_id=?",task,review),
                    "duplicate acceptance")
            c.db.execute("INSERT INTO managed_reviews VALUES (?,?,?,?,?)",
                         (task, version, evidence, review, time.time_ns()))
