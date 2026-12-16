"""Trusted local host API. Only proposal payloads originate from models."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import re
import time
import uuid

from .adapter import Outcome, SessionRef
from .admission import Denied, encode, require
from .team_workspace import TeamWorkspace
from .dispatch import Dispatcher, notification, result_handoff
from .message_store import MessageStore, Principal
from .session_guard import SessionGuard, SessionState, TerminalEvidence


_SCHEMA = """
CREATE TABLE IF NOT EXISTS coord_projects(
 project TEXT PRIMARY KEY, parallel INTEGER NOT NULL, budget INTEGER NOT NULL,
 delegates INTEGER NOT NULL, hops INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS coord_members(
 project TEXT, worker TEXT, harness TEXT NOT NULL, runner TEXT NOT NULL,
 native_id TEXT NOT NULL, peers TEXT NOT NULL, human INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(project,worker), UNIQUE(harness,runner,native_id),
 FOREIGN KEY(project) REFERENCES coord_projects(project),
 FOREIGN KEY(project,worker) REFERENCES workers(project,worker));
CREATE TABLE IF NOT EXISTS coord_tasks(
 project TEXT, message_id TEXT, worker TEXT NOT NULL, parent TEXT,
 kind TEXT NOT NULL, path TEXT NOT NULL, delegated INTEGER NOT NULL,
 request_id TEXT NOT NULL UNIQUE, phase TEXT NOT NULL, token TEXT, until_ns INTEGER,
 PRIMARY KEY(project,message_id),
 FOREIGN KEY(project,message_id) REFERENCES messages(project,message_id),
 FOREIGN KEY(project,parent) REFERENCES coord_tasks(project,message_id),
 FOREIGN KEY(project,worker) REFERENCES coord_members(project,worker));
CREATE UNIQUE INDEX IF NOT EXISTS coord_owner ON coord_tasks(project,worker)
 WHERE phase IN ('leased','submitting','busy','unknown');
CREATE TABLE IF NOT EXISTS coord_observations(
 project TEXT NOT NULL, task TEXT NOT NULL, request_id TEXT NOT NULL,
 kind TEXT NOT NULL, payload TEXT NOT NULL, at_ns INTEGER NOT NULL,
 PRIMARY KEY(project,task,request_id,kind,payload),
 FOREIGN KEY(project,task) REFERENCES coord_tasks(project,message_id));
CREATE TABLE IF NOT EXISTS coord_mailbox_events(
 project TEXT NOT NULL, request_id TEXT NOT NULL, source_task TEXT NOT NULL,
 message_id TEXT NOT NULL, actor TEXT NOT NULL, harness TEXT NOT NULL,
 runner TEXT NOT NULL, native_id TEXT NOT NULL,
 operation TEXT NOT NULL CHECK(operation IN ('send','read')),
 body_sha256 TEXT NOT NULL, at_ns INTEGER NOT NULL,
 PRIMARY KEY(project,request_id,message_id,operation),
 FOREIGN KEY(project,source_task) REFERENCES coord_tasks(project,message_id),
 FOREIGN KEY(project,message_id) REFERENCES messages(project,message_id));


"""


class _Ledger(MessageStore):
    @contextmanager
    def _tx(self):
        # Nested ledger operations join the outer transaction. Errors propagate.
        if self.db.in_transaction:
            require(getattr(self,"after_transaction",None) is not None, "unmanaged transaction")
            yield
        else:
            self.after_transaction = []
            try:
                with super()._tx():
                    yield
            finally:
                callbacks, self.after_transaction = self.after_transaction, None
                if callbacks:
                    with super()._tx():
                        for callback in callbacks:
                            callback()


@dataclass(frozen=True)
class Lease:
    member: Principal
    task: str
    request_id: str
    token: str
    until_ns: int


def _name(value):
    if type(value) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value):
        raise ValueError("invalid identifier")
    return value


class Coordination:
    """One connection per thread. Attach freely, call restart only at host startup."""

    def __init__(self, path, *, admission=None):
        self.admission = admission
        self.team = None
        self.store = _Ledger(path)
        self.db = self.store.db
        try:
            self.dispatcher = Dispatcher(self.store, ())
            with self.store._tx():
                for statement in _SCHEMA.split(";"):
                    if statement.strip():
                        self.db.execute(statement)
            if admission is not None:
                self.team = TeamWorkspace(path)
        except BaseException:
            self.store.close()
            raise

    def close(self):
        if self.team is not None:
            self.team.close()
        self.store.close()

    def _managed(self):
        return self._one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='managed_plan'")

    def _audit(self, task, operation, decision, reason):
        binding = {}
        if self.admission and type(task) is str and task in self.admission.tasks:
            t = self.admission.tasks[task]
            binding = dict(worker=t.assignment.worker, epoch=t.assignment.epoch,
                           assignment=t.assignment.assignment_id, role=t.assignment.role_id,
                           tools=t.scope.allowed_tools, paths=t.scope.allowed_rel_paths,
                           write=t.scope.allow_write, extensions=t.scope.allowed_extensions,
                           required=t.required, proof=t.evidence.proof_sha256,
                           config=t.evidence.config_sha256, version=t.evidence.version,
                           approval=self.admission.approval)
        self.db.execute("INSERT INTO managed_audit VALUES (?,?,?,?,?,?)",
                        (str(task)[:128], operation, decision, reason, encode(binding), time.time_ns()))

    @contextmanager
    def _checked(self, task, operation):
        failure = checked_at = None
        policy = self.admission
        if (policy and policy.check_live and operation in ("enqueue","intent","deliver")
                and type(task) is str and task in policy.tasks):
            try:
                require(not self.db.in_transaction, "live check requires standalone transaction")
                session = policy.tasks[task].evidence.session
                observed = policy.check_live(policy.registry.resolve(session),session)
                require(observed == policy.tasks[task].evidence, "live evidence mismatch")
                checked_at = time.monotonic()
            except Exception as exc:
                failure = exc
        with self.store._tx():
            self.db.execute("SAVEPOINT checked_operation")
            try:
                if failure is not None:
                    raise failure
                if checked_at is not None:
                    require(time.monotonic()-checked_at < 1, "live check stale after lock wait")
                yield
            except Exception as exc:
                self.db.execute("ROLLBACK TO checked_operation")
                if self._managed():
                    reason = str(exc) if isinstance(exc, Denied) else type(exc).__name__
                    self.store.after_transaction.append(
                        lambda: self._audit(task, operation, "BLOCKED", reason))
                raise
            finally:
                self.db.execute("RELEASE checked_operation")

    def _authorize(self, project, key, operation, guard=None):
        if not self._managed():
            require(self.admission is None, "missing managed plan")
            return None
        a = self.admission
        require(a is not None and a.plan.host.project == project and
                self._one("SELECT 1 FROM managed_plan WHERE project=? AND digest=?",
                          project, a.approval), "missing or wrong host approval")
        task = a.validate(self, key, operation, guard)
        self._audit(key, operation, "ALLOW", "")
        return task

    def _one(self, sql, *args):
        return self.db.execute(sql, args).fetchone()

    def configure(self, project, *, parallel, budget, delegates, hops):
        limits = (parallel, budget, delegates, hops)
        if any(type(n) is not int or not 0 <= n <= 2**31-1 for n in limits) or not parallel:
            raise ValueError("invalid project limits")
        with self.store._tx():
            self.db.execute("INSERT OR IGNORE INTO coord_projects VALUES (?,?,?,?,?)",
                            (_name(project), *limits))
            if tuple(self._policy(project))[1:] != limits:
                raise ValueError("project policy conflict")

    def _policy(self, project):
        row = self._one("SELECT * FROM coord_projects WHERE project=?", project)
        if not row:
            raise PermissionError("unknown project")
        return row

    def register(self, p: Principal, session: SessionRef, *, peers):
        if p.project != session.project or isinstance(peers, str):
            raise ValueError("invalid binding")
        allowed = sorted(set(_name(w) for w in peers))
        if p.worker in allowed:
            raise ValueError("self route")
        identity = (_name(p.project), _name(p.worker), _name(session.harness),
                    _name(session.runner), _name(session.native_id), json.dumps(allowed))
        with self.store._tx():
            self._policy(p.project)
            self.store.register(p)
            self.db.execute("INSERT OR IGNORE INTO coord_members VALUES (?,?,?,?,?,?,0)", identity)
            row = self._one("SELECT * FROM coord_members WHERE project=? AND worker=?", *identity[:2])
            if not row or tuple(row)[:6] != identity:
                raise ValueError("member or native session already bound")

    def _member(self, p, session=None):
        row = self._one("SELECT * FROM coord_members WHERE project=? AND worker=?",
                        p.project, p.worker)
        if not row or (session is not None and session != SessionRef(
                row["harness"], row["runner"], p.project, row["native_id"])):
            raise PermissionError("unauthorized session")
        return row

    def discover(self, p, session):
        if not isinstance(session, SessionRef):
            raise PermissionError("session required")
        return self._peers(p, session)

    def _peers(self, p, session):
        allowed = json.loads(self._member(p, session)["peers"])
        return tuple(w for w in allowed if self._one(
            "SELECT 1 FROM coord_members WHERE project=? AND worker=?", p.project, w))

    def seed(self, sender: Principal, task, target, body):
        """Host-only root assignment."""
        return self._enqueue(sender, None, None, task, target, "root", body)

    def propose(self, sender: Principal, session: SessionRef, parent, payload):
        if type(payload) is not dict or set(payload) != {"id", "target", "kind", "body"}:
            raise ValueError("invalid proposal fields")
        if payload["kind"] not in ("message", "delegate") or not isinstance(session, SessionRef):
            raise ValueError("invalid proposal")
        return self._enqueue(sender, session, _name(parent), payload["id"],
                             payload["target"], payload["kind"], payload["body"])

    def _active_delivery(self, p, session, request_id):
        """Validate the active delivery in the caller's write transaction."""
        _name(request_id)
        if not isinstance(session, SessionRef):
            raise PermissionError("native session required")
        member = self._member(p, session)
        source = self._one(
            "SELECT * FROM coord_tasks WHERE project=? AND worker=? AND request_id=?",
            p.project, p.worker, request_id)
        if (member["human"] or not source or source["phase"] not in ("submitting", "busy")
                or source["until_ns"] is None or source["until_ns"] <= time.time_ns()):
            raise PermissionError("no active authorized delivery")
        if self._one("SELECT 1 FROM coord_observations WHERE request_id=? AND kind='observer_stopped'",
                     request_id):
            raise PermissionError("delivery observation stopped")
        attempt = self._one(
            "SELECT * FROM dispatch_attempts WHERE request_id=? AND project=? AND message_id=?",
            request_id, p.project, source["message_id"])
        if (not attempt or attempt["state"] not in ("intent","accepted")
                or (attempt["harness"],attempt["runner"],attempt["native_id"])
                != (session.harness,session.runner,session.native_id)):
            raise PermissionError("native delivery attempt not established")
        return source, attempt

    def _mailbox_event(self, p, session, source, message_id, operation, body):
        # Durable server-side evidence, not evidence of a native model tool call,
        # nor proof the MCP response arrived at the model.
        self.db.execute(
            "INSERT OR IGNORE INTO coord_mailbox_events VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (p.project,source["request_id"],source["message_id"],message_id,p.worker,
             session.harness,session.runner,session.native_id,operation,
             hashlib.sha256(body.encode("utf-8")).hexdigest(),time.time_ns()))

    def mailbox_events(self, project, message_id):
        """Trusted audit view; correlate with independent native client records."""
        return tuple(dict(r) for r in self.db.execute(
            "SELECT * FROM coord_mailbox_events WHERE project=? AND message_id=? "
            "ORDER BY at_ns,request_id,operation", (_name(project),_name(message_id))))

    def send_from_active(self, sender: Principal, session: SessionRef, request_id,
                         message_id, recipient, body, *, before_send=None):
        """Atomically bind message, task, and server-side send evidence."""
        return self._enqueue(sender,session,None,message_id,recipient,"message",body,
                             active_request=_name(request_id),before_send=before_send)

    def read_from_active(self, recipient: Principal, session: SessionRef, request_id,
                         message_id):
        """Read only the active inbound envelope, with independent durable evidence.

        The legacy mailbox retains its historical-read behavior. Coordinated
        deliveries require the exact current token, including after submission
        ACK. A successful read here is not overall task completion.
        """
        from .worker_mailbox import WorkerMailbox
        with self._checked(message_id, "read"):
            source, attempt = self._active_delivery(recipient,session,request_id)
            self._authorize(recipient.project, source["message_id"], "read")
            if source["message_id"] != _name(message_id):
                raise PermissionError("message not bound to active delivery")
            m = self.store.get(recipient,message_id)
            if m.recipient != recipient.worker or m.claim_id != attempt["claim_id"]:
                raise PermissionError("message delivery fence mismatch")
            data = WorkerMailbox(self.store,recipient,
                frozenset(self._peers(recipient,session))).get_message(message_id,request_id)
            self._mailbox_event(recipient,session,source,message_id,"read",data["body"])
            return data

    def _enqueue(self, p, session, parent, task, target, kind, body, *, active_request=None, before_send=None):
        _name(task)
        _name(target)
        if type(body) is not str or not body.strip() or len(body.encode()) > 4096:
            raise ValueError("invalid body")
        with self._checked(task, "enqueue"):
            if active_request is not None:
                source, _ = self._active_delivery(p,session,active_request)
                parent = source["message_id"]
                if before_send is not None:
                    before_send(source)
            planned = self._authorize(p.project, task, "enqueue")
            if planned:
                require((target, parent, kind) == (planned.assignment.worker, planned.parent,
                        planned.kind) and (planned.body is None or planned.body == body), "unapproved route or content")
                require(not self._task(p.project, task), "duplicate managed task")
                if parent is None:
                    require(p == self.admission.plan.host, "wrong assignment issuer")
                else:
                    self._authorize(p.project, parent, "send" if kind == "message" else "parent")
            policy = self._policy(p.project)
            if target not in self._peers(p, session):
                raise PermissionError("target not authorized")
            prior = self._task(p.project, task)
            if prior:
                if (prior["parent"], prior["kind"]) != (parent, kind):
                    raise ValueError("task conflict")
                self.store.enqueue(p, Principal(p.project, target), task, body)
                return task
            if self.store._read(p.project, task):
                raise ValueError("reserved message ID")
            if self._member(p)["human"] or (kind != "message" and
                    self._member(Principal(p.project, target))["human"]):
                raise RuntimeError("human takeover")
            path, delegated = [], False
            if parent is not None:
                source = self._task(p.project, parent)
                if not source or source["worker"] != p.worker:
                    raise PermissionError("invalid proposal origin")
                if active_request is None:
                    if source["phase"] != "completed":
                        raise PermissionError("proposal requires a completed source")
                elif (kind != "message" or source["request_id"] != active_request
                        or source["phase"] not in ("submitting","busy")):
                    raise PermissionError("invalid active message origin")
                path = json.loads(source["path"])
                delegated = bool(source["delegated"])
                if len(path) > policy["hops"] or (kind == "delegate" and target in path):
                    raise RuntimeError("cycle or hop limit")
                if kind == "delegate" and delegated:
                    raise RuntimeError("recursive delegation")
            used = self._one("SELECT count(*),count(CASE WHEN kind='delegate' THEN 1 END) "
                             "FROM coord_tasks WHERE project=?", p.project)
            if used[0] >= policy["budget"] or (kind == "delegate" and used[1] >= policy["delegates"]):
                raise RuntimeError("project budget exhausted")
            self.store.enqueue(p, Principal(p.project, target), task, body)
            self.db.execute("INSERT INTO coord_tasks VALUES (?,?,?,?,?,?,?,?,'pending',NULL,NULL)",
                            (p.project, task, target, parent, kind, json.dumps(path + [target]),
                             delegated or kind == "delegate", uuid.uuid4().hex))
            if active_request is not None:
                self._mailbox_event(p,session,source,task,"send",body)
            return task

    def _task(self, project, task):
        return self._one("SELECT * FROM coord_tasks WHERE project=? AND message_id=?", project, task)

    def inspect(self, project, task):
        row = self._task(project, task)
        if not row:
            raise KeyError(task)
        return dict(row)

    def _change(self, row, phase, reason, token=None, until=None):
        key = row["project"], row["message_id"]
        self.db.execute("UPDATE coord_tasks SET phase=?,token=?,until_ns=? "
                        "WHERE project=? AND message_id=?", (phase, token, until, *key))
        self.store._log(*key, "task." + phase, reason + " " + row["request_id"])

    def _freeze(self, row, reason):
        p = Principal(row["project"], row["worker"])
        m = self.store._read(p.project, row["message_id"])
        if m.state == "claimed":
            self.store.mark_unknown(p, m.message_id, m.claim_id)
        self.db.execute("UPDATE dispatch_attempts SET state='unknown' WHERE request_id=? "
                        "AND state='intent'", (row["request_id"],))
        self._change(row, "unknown", reason)

    def _sweep(self, project, restart=False):
        rows = self.db.execute("SELECT * FROM coord_tasks WHERE project=? AND "
                               "phase IN ('leased','submitting','busy') AND (? OR until_ns<=?)",
                               (project, restart, time.time_ns())).fetchall()
        reason = "host restart" if restart else "lease expired"
        for row in rows:
            if row["phase"] == "leased":
                self._change(row, "pending", reason)
            else:
                self._freeze(row, reason)

    def expire(self, project):
        if not self._one("SELECT 1 FROM coord_tasks WHERE project=? AND "
                         "phase IN ('leased','submitting','busy') AND until_ns<=? LIMIT 1",
                         project,time.time_ns()):
            return
        with self.store._tx():
            self._sweep(project)

    def restart(self, project, *, prior_executor_fenced=False):
        if prior_executor_fenced is not True:
            raise ValueError("former host must be independently isolated")
        with self.store._tx():
            self._sweep(project, True)
            return tuple(dict(r) for r in self.db.execute(
                "SELECT * FROM coord_tasks WHERE project=? AND phase='unknown'", (project,)))

    def claim(self, p, guard: SessionGuard, seconds=60):
        if type(seconds) is not int or not 1 <= seconds <= 3600:
            raise ValueError("invalid lease")
        with self.store._tx():
            self._sweep(p.project)
            if self._member(p, guard.session)["human"] or guard.state != SessionState.IDLE:
                return None
            active = self._one("SELECT count(*),coalesce(max(worker=?),0) FROM coord_tasks "
                               "WHERE project=? AND phase IN ('leased','submitting','busy','unknown')",
                               p.worker, p.project)
            if active[1] or active[0] >= self._policy(p.project)["parallel"]:
                return None
            row = self._one("SELECT * FROM coord_tasks WHERE project=? AND worker=? "
                            "AND phase='pending' ORDER BY rowid LIMIT 1", p.project, p.worker)
            if not row:
                return None
            lease = Lease(p, row["message_id"], row["request_id"], uuid.uuid4().hex,
                          time.time_ns() + seconds * 10**9)
            self._change(row, "leased", "claim", lease.token, lease.until_ns)
            return lease

    def renew(self, lease, guard, *, seconds=60):
        """Trusted lease extension for a claimed or acknowledged running task.

        Renewal extends ownership, not the authorized runtime/resource budget.
        A pending native RPC must be reconciled, not renewed indefinitely.
        """
        if type(seconds) is not int or not 1 <= seconds <= 3600:
            raise ValueError("invalid lease duration")
        with self.store._tx():
            row = self._task(lease.member.project, lease.task)
            if not row or row["phase"] not in ("leased", "busy"):
                raise RuntimeError("lease cannot be renewed in this phase")
            self._owned(lease, guard, row["phase"])
            if self._member(lease.member)["human"]:
                raise RuntimeError("human takeover")
            if row["phase"] == "busy" and guard.state != SessionState.BUSY:
                raise RuntimeError("managed busy evidence required")
            until = time.time_ns() + seconds * 10**9
            if until <= lease.until_ns:
                return lease
            self._change(row, row["phase"], "renew", lease.token, until)
            return Lease(lease.member, lease.task, lease.request_id, lease.token, until)

    def takeover(self, p, guard):
        with self.store._tx():
            self._member(p, guard.session)
            state = guard.request_takeover()
            self.db.execute("UPDATE coord_members SET human=1 WHERE project=? AND worker=?",
                            (p.project, p.worker))
            row = self._one("SELECT * FROM coord_tasks WHERE project=? AND worker=? "
                            "AND phase='leased'", p.project, p.worker)
            if row:
                self._change(row, "pending", "takeover")
        return state

    @contextmanager
    def _guard_change(self, guard):
        try:
            with self.store._tx():
                yield
        except BaseException:
            if guard.state == SessionState.IDLE:
                guard.request_takeover()
            raise

    def release(self, p, guard, *, native_idle, history_reconciled):
        with self._guard_change(guard):
            if (not self._member(p, guard.session)["human"] or native_idle is not True
                    or history_reconciled is not True or self._one(
                    "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? "
                    "AND phase IN ('submitting','busy','unknown')", p.project, p.worker)):
                raise RuntimeError("unsafe release")
            guard.activate(native_idle=True, history_reconciled=True)
            self.db.execute("UPDATE coord_members SET human=0 WHERE project=? AND worker=?",
                            (p.project, p.worker))

    def _observation(self, lease, guard, kind, payload):
        """Persist observations independently of the state-transition transaction.

        A late or candidate observation does not release a task or certify
        delivery. Trusted reconciliation still needs native proof and fencing.
        """
        with self.store._tx():
            self._member(lease.member, guard.session)
            row = self._task(lease.member.project, lease.task)
            attempt = self._one(
                "SELECT harness,runner,native_id FROM dispatch_attempts "
                "WHERE project=? AND message_id=? AND request_id=?",
                lease.member.project, lease.task, lease.request_id)
            if (not row or row["worker"] != lease.member.worker or not attempt
                    or tuple(attempt) != (guard.session.harness, guard.session.runner, guard.session.native_id)):
                raise RuntimeError("observation does not match a native attempt")
            self.db.execute("INSERT OR IGNORE INTO coord_observations VALUES (?,?,?,?,?,?)",
                            (lease.member.project, lease.task, lease.request_id, kind,
                             json.dumps(payload,sort_keys=True,separators=(",",":")),time.time_ns()))

    def observations(self, project, task):
        """Trusted read-only recovery view; these records are not release authority."""
        return tuple(dict(r) for r in self.db.execute(
            "SELECT * FROM coord_observations WHERE project=? AND task=? ORDER BY at_ns",
            (project,task)))

    def _owned(self, lease, guard, phase):
        p = lease.member
        member = self._member(p, guard.session)
        row = self._task(p.project, lease.task)
        if (not row or row["worker"] != p.worker or row["phase"] != phase or
                row["request_id"] != lease.request_id or row["token"] != lease.token or
                row["until_ns"] != lease.until_ns or row["until_ns"] <= time.time_ns()):
            raise RuntimeError("stale lease")
        if phase == "leased" and (member["human"] or guard.state != SessionState.IDLE):
            raise RuntimeError("session unavailable")
        return row

    def submit(self, lease, guard, *, handoff_instruction=None, mailbox_instruction=None):
        """Trusted host only. Explicit text-result route is not a substitute for
        a refused MCP tool call. No model-supplied instructions or tool grants.
        """
        p, rid = lease.member, lease.request_id
        nested = self.db.in_transaction
        with self._checked(lease.task, "intent"):
            require(not nested, "dispatch requires durable standalone intent")
            row = self._owned(lease, guard, "leased")
            planned = self._authorize(p.project, lease.task, "intent", guard)
            if planned:
                require(handoff_instruction is None and mailbox_instruction == planned.instruction,
                        "unapproved delivery instruction")
            self._owned(lease, guard, "leased")
            seconds = max(1, (lease.until_ns - time.time_ns() + 999999999) // 10**9)
            m = self.store.claim(p, seconds)
            if not m or m.message_id != lease.task:
                raise RuntimeError("mailbox FIFO mismatch")
            self.dispatcher._record_intent(p, m, guard.session, rid)
            self._change(row, "submitting", "intent", lease.token, lease.until_ns)
        try:
            with self._checked(lease.task, "deliver"):
                self._owned(lease, guard, "submitting")
                self._authorize(p.project, lease.task, "deliver", guard)
                self._owned(lease, guard, "submitting")
                if self._member(p)["human"]:
                    raise RuntimeError("takeover pending")
                self.store.fence_before_delivery(p, m.message_id, m.claim_id)
            prompt = (notification(m, rid, mailbox_instruction=mailbox_instruction) if handoff_instruction is None
                      else result_handoff(m, rid, handoff_instruction))
            receipt = guard.submit(rid, prompt)
            self._observation(lease, guard, "receipt", {
                "outcome":receipt.outcome.value, "native_turn_id":receipt.native_turn_id,
                "reason":receipt.reason})
            with self.store._tx():
                row = self._owned(lease, guard, "submitting")
                self.dispatcher._record_receipt(p, m, receipt)
                if receipt.outcome == Outcome.ACCEPTED:
                    self.store.acknowledge(p, m.message_id, m.claim_id)
                    self._change(row, "busy", "accepted", lease.token, lease.until_ns)
                else:
                    self._freeze(row, receipt.outcome.value)
            return receipt
        except Exception:
            with self.store._tx():
                current = self._task(p.project, lease.task)
                if current["phase"] == "submitting" and current["token"] == lease.token:
                    self._freeze(current, "submission interrupted")
            raise

    def finish(self, lease, guard, evidence):
        from .ag_completion import CorrelatedStop
        if (not isinstance(evidence, (TerminalEvidence, CorrelatedStop))
                or evidence.session != guard.session
                or evidence.request_id != lease.request_id
                or evidence.status not in ("completed","failed","interrupted")):
            raise RuntimeError("terminal observation identity or type mismatch")
        if isinstance(evidence, TerminalEvidence):
            if not evidence.native_turn_id or not evidence.source:
                raise RuntimeError("native terminal evidence required")
            attempt = self._one("SELECT native_turn_id FROM dispatch_attempts WHERE request_id=?",
                                lease.request_id)
            if not attempt or attempt[0] != evidence.native_turn_id:
                raise RuntimeError("native terminal ID does not match receipt")
            payload = {"status":evidence.status,"native_turn_id":evidence.native_turn_id,
                       "source":evidence.source}
        else:
            if guard.session.harness!="antigravity" or not evidence.event_id or not evidence.input_sha256:
                raise RuntimeError("native Stop evidence required")
            payload = {"status":evidence.status,"event_id":evidence.event_id,
                       "input_sha256":evidence.input_sha256}
        # Candidate is retained even if a lease expires or the subsequent
        # transaction fails. It is never an automatic completion authority.
        self._observation(lease, guard, "terminal_candidate",payload)
        with self._guard_change(guard):
            row = self._owned(lease, guard, "busy")
            if isinstance(evidence, TerminalEvidence):
                guard.observe_terminal(evidence)
            else:
                guard.observe_ag_stop(evidence)
            self._change(row, evidence.status, "verified terminal")

    def reconcile(self, p, session, task, request_id, *, result, evidence,
                  authoritative=False, prior_executor_fenced=False, retire_exhausted=False):
        """Trusted, independently verified terminal or non-delivery finding only."""
        if (authoritative is not True or prior_executor_fenced is not True or
                type(evidence) is not str or not evidence.strip() or len(evidence) > 1024 or
                result not in ("completed", "failed", "interrupted", "not_delivered")):
            raise ValueError("verified finding and prior executor isolation required")
        with self.store._tx():
            self.discover(p, session)
            row = self._task(p.project, task)
            if (not row or row["phase"] != "unknown" or row["worker"] != p.worker
                    or row["request_id"] != request_id):
                raise RuntimeError("unknown request mismatch")
            m = self.store._read(p.project, task)
            delivered = result != "not_delivered"
            if m.state not in ("unknown","acknowledged"):
                raise RuntimeError("mailbox and task recovery states disagree")
            if m.state == "acknowledged" and not delivered:
                raise RuntimeError("contradicts acceptance")
            if not delivered:
                receipts=self.db.execute(
                    "SELECT payload FROM coord_observations WHERE project=? AND task=? AND request_id=? AND kind='receipt'",
                    (p.project,task,request_id)).fetchall()
                if any(json.loads(r[0]).get("outcome")=="accepted" for r in receipts):
                    raise RuntimeError("contradicts retained native acceptance")
                if self._one(
                        "SELECT 1 FROM coord_mailbox_events WHERE project=? AND source_task=? AND request_id=?",
                        p.project,task,request_id):
                    raise RuntimeError("contradicts retained mailbox activity")
            if not delivered and self._one(
                    "SELECT count(*) FROM dispatch_attempts WHERE project=? AND message_id=?",
                    p.project, task)[0] >= (1 if self._managed() else 2):
                if retire_exhausted is not True:
                    raise RuntimeError("retry limit reached")
                self.db.execute("INSERT INTO retired_messages VALUES (?,?,?)",
                                (p.project,task,evidence))
                self.store._log(p.project,task,"retired",evidence)
                self._change(row,"failed",evidence)
                return
            if m.state == "unknown":
                self.store.reconcile(p, task, m.claim_id, delivered=delivered,
                                     evidence=evidence, prior_sender_fenced=True)
            self._change(row, result if delivered else "pending", evidence)
            if not delivered:
                self.db.execute("UPDATE coord_tasks SET request_id=? WHERE project=? AND message_id=?",
                                (uuid.uuid4().hex, p.project, task))
