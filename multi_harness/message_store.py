"""Isolated P3-01 prototype: durable local message ledger, not native delivery.

Only trusted control-plane code may register workers and pass authenticated
Principal objects. No automatic replay after an ambiguous native side effect.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import sqlite3
from pathlib import Path
import time
import uuid
from typing import Optional


@dataclass(frozen=True)
class Principal:
    project: str
    worker: str


@dataclass(frozen=True)
class Message:
    seq: int
    message_id: str
    project: str
    sender: str
    recipient: str
    body: str
    state: str
    claim_id: Optional[str]
    deadline_ns: Optional[int]


SCHEMA = """
CREATE TABLE IF NOT EXISTS workers (
 project TEXT NOT NULL, worker TEXT NOT NULL,
 PRIMARY KEY(project,worker)
);
CREATE TABLE IF NOT EXISTS messages (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 message_id TEXT NOT NULL,
 project TEXT NOT NULL,
 sender TEXT NOT NULL, recipient TEXT NOT NULL,
 body TEXT NOT NULL, digest TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','claimed','acknowledged','unknown')),
 claim_id TEXT, deadline_ns INTEGER,
 UNIQUE(project,message_id),
 FOREIGN KEY(project,sender) REFERENCES workers(project,worker),
 FOREIGN KEY(project,recipient) REFERENCES workers(project,worker)
);
CREATE INDEX IF NOT EXISTS delivery_queue ON messages(project,recipient,seq);
CREATE TABLE IF NOT EXISTS retired_messages (
 project TEXT NOT NULL, message_id TEXT NOT NULL, evidence TEXT NOT NULL,
 PRIMARY KEY(project,message_id),
 FOREIGN KEY(project,message_id) REFERENCES messages(project,message_id)
);
CREATE TABLE IF NOT EXISTS transitions (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT NOT NULL, message_id TEXT NOT NULL,
 state TEXT NOT NULL, reason TEXT NOT NULL, at_ns INTEGER NOT NULL,
 FOREIGN KEY(project,message_id) REFERENCES messages(project,message_id)
);
"""


class MessageStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.db = sqlite3.connect(str(self.path), isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        # Versioned isolated prototype. Do not silently reinterpret old DBs.
        try:
            with self._tx():
                version = self.db.execute("PRAGMA user_version").fetchone()[0]
                present = self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages'").fetchone()
                if version not in (0, 2) or (version == 0 and present):
                    raise RuntimeError("incompatible prototype database; explicit migration required")
                for statement in SCHEMA.split(";"):
                    if statement.strip():
                        self.db.execute(statement)
                self.db.execute("PRAGMA user_version=2")
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    @contextmanager
    def _tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    @staticmethod
    def _id(value):
        if not isinstance(value,str) or not 1<=len(value)<=128:
            raise ValueError("invalid identifier")

    def register(self, principal: Principal):
        """Administrative API; never directly exposed as a worker tool."""
        self._id(principal.project); self._id(principal.worker)
        with self._tx():
            self.db.execute("INSERT OR IGNORE INTO workers VALUES (?,?)",
                            (principal.project,principal.worker))

    def _require(self, p: Principal):
        if not self.db.execute("SELECT 1 FROM workers WHERE project=? AND worker=?",
                               (p.project,p.worker)).fetchone():
            raise PermissionError("unregistered principal")

    def _read(self, project, mid):
        row=self.db.execute("SELECT seq,message_id,project,sender,recipient,body,"
                            "CASE WHEN EXISTS (SELECT 1 FROM retired_messages r WHERE r.project=m.project AND r.message_id=m.message_id) "
                            "THEN 'retired' ELSE state END AS state,claim_id,deadline_ns FROM messages m WHERE project=? AND message_id=?", (project,mid)).fetchone()
        return Message(**dict(row)) if row else None

    def _log(self, project, mid, state, reason):
        self.db.execute("INSERT INTO transitions(project,message_id,state,reason,at_ns) VALUES (?,?,?,?,?)",
                        (project,mid,state,reason,time.time_ns()))

    def enqueue(self, sender: Principal, recipient: Principal, message_id: str, body: str):
        self._id(message_id)
        if not isinstance(body,str) or not 1<=len(body.encode("utf-8"))<=65536:
            raise ValueError("message body out of bounds")
        if sender.project!=recipient.project:
            raise PermissionError("cross-project delivery")
        # Bind idempotency to the complete immutable envelope.
        digest=hashlib.sha256(json.dumps([sender.project,sender.worker,recipient.worker,body],
                                         ensure_ascii=False,separators=(",",":")).encode()).hexdigest()
        with self._tx():
            self._require(sender); self._require(recipient)
            prev=self.db.execute("SELECT project,sender,digest FROM messages WHERE project=? AND message_id=?",(sender.project,message_id)).fetchone()
            if prev:
                if prev["project"]!=sender.project or prev["sender"]!=sender.worker:
                    raise PermissionError("message identity is outside sender scope")
                if prev["digest"]!=digest:
                    raise ValueError("message ID already bound to different envelope")
                return self._read(sender.project,message_id)
            self.db.execute("INSERT INTO messages(message_id,project,sender,recipient,body,digest,state) VALUES (?,?,?,?,?,?,'pending')",
                            (message_id,sender.project,sender.worker,recipient.worker,body,digest))
            self._log(sender.project,message_id,"pending","enqueue")
            return self._read(sender.project,message_id)

    def claim(self, recipient: Principal, lease_seconds: int = 60):
        if type(lease_seconds) is not int or not 1<=lease_seconds<=3600:
            raise ValueError("invalid lease")
        with self._tx():
            self._require(recipient)
            # Strict per-recipient FIFO: an unresolved predecessor blocks new claims.
            row=self.db.execute("SELECT message_id,state,deadline_ns FROM messages m WHERE project=? AND recipient=? AND state!='acknowledged' "
                                "AND NOT EXISTS (SELECT 1 FROM retired_messages r WHERE r.project=m.project AND r.message_id=m.message_id) ORDER BY seq LIMIT 1",
                                (recipient.project,recipient.worker)).fetchone()
            if row is None:
                return None
            if row["state"]=="claimed" and row["deadline_ns"]<=time.time_ns():
                mid=row["message_id"]
                self.db.execute("UPDATE messages SET state='unknown',deadline_ns=NULL WHERE project=? AND message_id=?",(recipient.project,mid))
                self._log(recipient.project,mid,"unknown","claim expired during polling")
                return None
            if row["state"]!="pending":
                return None
            mid=row["message_id"]; cid=uuid.uuid4().hex
            self.db.execute("UPDATE messages SET state='claimed',claim_id=?,deadline_ns=? WHERE project=? AND message_id=? AND state='pending'",
                            (cid,time.time_ns()+lease_seconds*10**9,recipient.project,mid))
            self._log(recipient.project,mid,"claimed","claim")
            return self._read(recipient.project,mid)

    def _owned_claim(self, recipient, mid, cid):
        self._require(recipient)
        m=self._read(recipient.project,mid)
        if not m or (m.project,m.recipient)!=(recipient.project,recipient.worker):
            raise PermissionError("message outside recipient scope")
        if m.claim_id!=cid or not cid:
            raise PermissionError("claim fence mismatch")
        return m

    def acknowledge(self, recipient: Principal, message_id: str, claim_id: str):
        """Called only after trusted delivery evidence; not model completion."""
        with self._tx():
            m=self._owned_claim(recipient,message_id,claim_id)
            if m.state=="acknowledged":return m
            if m.state!="claimed":raise RuntimeError("explicit reconciliation required")
            if m.deadline_ns is None or m.deadline_ns<=time.time_ns():
                raise RuntimeError("claim expired; reconcile first")
            self.db.execute("UPDATE messages SET state='acknowledged',deadline_ns=NULL WHERE project=? AND message_id=?",(recipient.project,message_id))
            self._log(recipient.project,message_id,"acknowledged","delivery receipt")
            return self._read(recipient.project,message_id)

    def expire_claims(self, project: str, *, now_ns: Optional[int]=None):
        """Trusted recovery operation. Expiry means unknown, never pending."""
        now=time.time_ns() if now_ns is None else now_ns
        with self._tx():
            rows=self.db.execute("SELECT message_id FROM messages WHERE project=? AND state='claimed' AND deadline_ns<=?",
                                 (project,now)).fetchall()
            for row in rows:
                mid=row["message_id"]
                self.db.execute("UPDATE messages SET state='unknown',deadline_ns=NULL WHERE project=? AND message_id=?",(project,mid))
                self._log(project,mid,"unknown","claim expired")
            return len(rows)

    def mark_unknown(self, recipient: Principal, message_id: str, claim_id: str):
        with self._tx():
            m=self._owned_claim(recipient,message_id,claim_id)
            if m.state=="unknown":return m
            if m.state!="claimed":raise RuntimeError("not an active claim")
            self.db.execute("UPDATE messages SET state='unknown',deadline_ns=NULL WHERE project=? AND message_id=?",(recipient.project,message_id))
            self._log(recipient.project,message_id,"unknown","delivery ambiguous")
            return self._read(recipient.project,message_id)

    def reconcile(self, recipient: Principal, message_id: str, claim_id: str, *,
                  delivered: bool, evidence: str, prior_sender_fenced: bool=False):
        """Trusted reconciliation only; evidence must be verified by caller.

        A false result means authoritative non-delivery, not mere absence of
        evidence. This method must not be exposed directly to a model.
        """
        if type(delivered) is not bool or not isinstance(evidence,str) or not 1<=len(evidence)<=1024:
            raise ValueError("explicit verified evidence required")
        if not delivered and prior_sender_fenced is not True:
            raise RuntimeError("authoritative non-delivery and prior sender fencing required")
        with self._tx():
            m=self._owned_claim(recipient,message_id,claim_id)
            if m.state!="unknown":raise RuntimeError("message is not unknown")
            state="acknowledged" if delivered else "pending"
            if delivered:
                self.db.execute("UPDATE messages SET state=?,deadline_ns=NULL WHERE project=? AND message_id=?",(state,recipient.project,message_id))
            else:
                self.db.execute("UPDATE messages SET state=?,claim_id=NULL,deadline_ns=NULL WHERE project=? AND message_id=?",(state,recipient.project,message_id))
            self._log(recipient.project,message_id,state,"reconciliation:"+evidence)
            return self._read(recipient.project,message_id)

    def recover_unknown(self, project: str):
        """Trusted recovery only; recover durable fences after process loss."""
        self._id(project)
        with self._tx():
            rows=self.db.execute("SELECT message_id FROM messages m WHERE project=? AND state='unknown' "
                                 "AND NOT EXISTS (SELECT 1 FROM retired_messages r WHERE r.project=m.project AND r.message_id=m.message_id) ORDER BY seq",(project,)).fetchall()
            return tuple(self._read(project,row["message_id"]) for row in rows)

    def fence_before_delivery(self, recipient: Principal, message_id: str, claim_id: str):
        """Local preflight; native delivery must also bind a stable request ID.

        The check does not make the external side effect atomic with SQLite.
        """
        with self._tx():
            m=self._owned_claim(recipient,message_id,claim_id)
            if m.state!="claimed" or m.deadline_ns is None or m.deadline_ns<=time.time_ns():
                raise RuntimeError("claim is no longer eligible for delivery")
            return m

    def get(self, principal: Principal, message_id: str):
        self._require(principal)
        m=self._read(principal.project,message_id)
        if not m or m.project!=principal.project or principal.worker not in (m.sender,m.recipient):
            raise PermissionError("message outside principal scope")
        return m
