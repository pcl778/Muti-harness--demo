"""P3 deterministic runtime core (POSIX, explicit host startup).

Reuse the coordination ledger and Python's executor/Event/flock. No model
polling, new task store, background installation or autonomous permission grants.
Native route callbacks must be bounded and validate native scope/terminal evidence.
An OS lock fences cooperating local hosts, not native UI writers or an external
native side effect. Unknown outcomes always need independent reconciliation.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
import os
import stat
import select
from contextlib import contextmanager, nullcontext
import threading
import time
from typing import Callable, Tuple

from .adapter import Outcome
from .coordination import Coordination
from .message_store import Principal
from .session_guard import SessionGuard, SessionState


def signal_mailbox(database):
    """Best-effort hint after commit. Never write to a regular file."""
    try:
        path = str(Path(database).resolve()) + ".wake"
        if not stat.S_ISFIFO(os.lstat(path).st_mode):
            return
        fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            if stat.S_ISFIFO(os.fstat(fd).st_mode):
                os.write(fd, b"1")
        finally:
            os.close(fd)
    except OSError:
        pass


class HostLock:
    """One cooperating runtime per canonical local DB; never unlink a lock file."""
    def __init__(self, database):
        self.database = Path(database).resolve(strict=True)
        self.path = self.database.with_name(self.database.name + ".runtime.lock")
        self.fd = None

    def __enter__(self):
        import fcntl
        if self.fd is not None:
            raise RuntimeError("lock already acquired")
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise RuntimeError("lock must be a regular file")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(fd)
            raise
        self.fd = fd
        return self

    def __exit__(self, *args):
        import fcntl
        if self.fd is not None:
            fd,self.fd=self.fd,None
            try:
                fcntl.flock(fd,fcntl.LOCK_UN)
            finally:
                os.close(fd)


@dataclass(frozen=True)
class Lane:
    principal: Principal
    guard: SessionGuard
    # Must check actual scope, native idle and history, without model calls.
    ready: Callable[[], bool]
    # Capture baseline BEFORE submission. Returns a bounded function that
    # observes verified terminal evidence or None for "not yet". No sending.
    prepare: Callable
    handoff_instruction: str = None
    mailbox_instruction: str = None


class Runtime:
    """Single-owner event hint + periodic reconciliation, using bounded lanes.

    One DB connection per lane thread. run() is synchronous and holds the OS
    lock until all submitted lane functions have returned. A callback that
    does not return violates the host contract; no forceful OS/native teardown
    or unverified restart is attempted by this class.
    """
    def __init__(self, database, lanes: Tuple[Lane, ...], *, parallel=2,
                 poll_seconds=1.0, lease_seconds=60, task_seconds=45, admission=None):
        self.admission=admission
        self.lock=HostLock(database)
        self.db=self.lock.database
        self.lanes=tuple(lanes)
        if type(parallel) is not int or not 1 <= parallel <= 32:
            raise ValueError("invalid runtime concurrency")
        if not 0.01 <= poll_seconds <= 60:
            raise ValueError("invalid poll interval")
        if (type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600
                or not 0 < task_seconds < lease_seconds):
            raise ValueError("task time must be bounded by the lease")
        if not self.lanes:
            raise ValueError("at least one lane required")
        principals=set()
        native=set()
        for lane in self.lanes:
            s=lane.guard.session
            key=(s.harness,s.runner,s.native_id)
            if lane.principal in principals or key in native:
                raise ValueError("duplicate lane identity")
            if s.project!=lane.principal.project:
                raise PermissionError("lane scope mismatch")
            principals.add(lane.principal);native.add(key)
        self.parallel=parallel
        self.poll_seconds=poll_seconds
        self.lease_seconds=lease_seconds
        self.task_seconds=task_seconds
        self.stop=threading.Event()
        self.wake=threading.Event()

    def notify(self):
        """An event is a hint; a lost notification cannot lose durable work."""
        self.wake.set()

    def request_stop(self):
        self.stop.set()
        self.notify()

    @contextmanager
    def _hints(self):
        path = str(self.db) + ".wake"
        try:
            os.mkfifo(path, 0o600)
        except FileExistsError:
            if not stat.S_ISFIFO(os.lstat(path).st_mode):
                raise RuntimeError("invalid mailbox wake path")
        fd = os.open(path, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW)
        def listen():
            while not self.stop.is_set():
                if select.select([fd], [], [], .25)[0]:
                    os.read(fd, 4096)
                    self.notify()
        thread = threading.Thread(target=listen)
        try:
            thread.start()
            yield
        finally:
            self.request_stop()
            signal_mailbox(self.db)
            if thread.ident is not None:
                thread.join()
            os.close(fd)

    def _lane(self,lane,deadline,allowed=None,stop_new_submit=None,deadline_ns=None):
        c=Coordination(self.db, admission=self.admission)
        try:
            p,g=lane.principal,lane.guard
            if self.stop.is_set() or g.state!=SessionState.IDLE:
                return "not_ready"
            # Avoid even a native status check on an empty queue.
            nxt=c.db.execute(
                    "SELECT message_id FROM coord_tasks WHERE project=? AND worker=? AND phase='pending' "
                    "ORDER BY rowid LIMIT 1",
                    (p.project,p.worker)).fetchone()
            if not nxt or (allowed is not None and nxt[0] not in allowed):
                return "no_work"
            if lane.ready() is not True or self.stop.is_set() or time.monotonic() >= deadline:
                return "not_ready"
            l=c.claim(p,g,seconds=self.lease_seconds)
            if l is None:
                return "not_ready"
            # Preparation is observation only, before the durable native send.
            observe=lane.prepare(l)
            if (
                self.stop.is_set()
                or time.monotonic() >= deadline
                or (stop_new_submit is not None and stop_new_submit())
                or c.inspect(p.project, l.task)["phase"] != "leased"
            ):
                if c.inspect(p.project, l.task)["phase"] == "leased":
                    with c.store._tx():
                        c.db.execute(
                            "UPDATE coord_tasks SET phase='pending', token=NULL, until_ns=NULL "
                            "WHERE project=? AND message_id=? AND phase='leased' AND token=?",
                            (p.project, l.task, l.token),
                        )
                return "stopped_before_submit"  # expired unused lease may return to pending
            r=c.submit(l,g,handoff_instruction=lane.handoff_instruction,
                       mailbox_instruction=lane.mailbox_instruction)
            if r.outcome != Outcome.ACCEPTED:
                raise RuntimeError("native submission unresolved or rejected")
            try:
                end=min(deadline,time.monotonic()+self.task_seconds)
                if deadline_ns is not None:
                    end=min(end, time.monotonic()+max(0.0, (deadline_ns-time.time_ns())/1e9))
                while not self.stop.is_set() and time.monotonic()<end and (deadline_ns is None or time.time_ns()<deadline_ns):
                    remaining=(l.until_ns-time.time_ns())/1e9
                    if (0 < remaining < self.lease_seconds/2 and remaining < end-time.monotonic()
                            and g.state == SessionState.BUSY):
                        l=c.renew(l,g,seconds=self.lease_seconds)
                    proof=observe(l,r)
                    if proof is not None:
                        if time.monotonic() >= end or time.time_ns() >= l.until_ns or (deadline_ns is not None and time.time_ns() >= deadline_ns):
                            late_payload = {
                                "request_id": l.request_id,
                                "status": getattr(proof, "status", None),
                                "reason": "terminal observed after task/lease/wave/project deadline",
                            }
                            if hasattr(proof, "native_turn_id") and hasattr(proof, "source"):
                                late_payload["native_turn_id"] = proof.native_turn_id
                                late_payload["source"] = proof.source
                            elif hasattr(proof, "event_id") and hasattr(proof, "input_sha256"):
                                late_payload["event_id"] = proof.event_id
                                late_payload["input_sha256"] = proof.input_sha256
                            c._observation(l, g, "late_terminal_ignored", late_payload)
                            break
                        c.finish(l,g,proof)
                        if proof.status != "completed":
                            raise RuntimeError("native turn ended without success")
                        return "terminal"
                    self.stop.wait(min(self.poll_seconds,self.lease_seconds/4,max(0,end-time.monotonic())))
                # Keep durable ownership and all receipt evidence; expire/restart
                # will freeze it. Do not treat lack of proof as non-delivery.
                raise RuntimeError("native terminal unresolved; no replay")
            except Exception:
                if c.inspect(p.project,l.task)["phase"] == "busy":
                    c._observation(l,g,"observer_stopped",{"reason":"unresolved native turn"})
                raise
        finally:
            c.close()

    def run(self, *, max_seconds, recover_fenced_host=False, drain=False, held_lock=None, allowed_tasks=None, stop_new_submit=None, deadline_ns=None):
        """Bounded explicit run; subsequent invocations are not automatic.

        recover_fenced_host is a trusted operator attestation that any prior
        cooperating dispatch executor was isolated. The lock alone cannot prove
        this for legacy unmanaged senders. Recovery freezes submitted/busy tasks.
        """
        if not 0 < max_seconds <= 86400:
            raise ValueError("explicit run budget required")
        if self.stop.is_set():
            raise RuntimeError("stopped runtime cannot be restarted")
        allowed = None if allowed_tasks is None else frozenset(allowed_tasks)
        projects=sorted({x.principal.project for x in self.lanes})
        completed=0
        failure=None
        active={}
        active_task={}
        skipped_allowed=set()
        first=0
        end=time.monotonic()+max_seconds
        if held_lock is not None and (not isinstance(held_lock,HostLock) or
                held_lock.database != self.db or held_lock.fd is None or
                not os.path.samestat(os.fstat(held_lock.fd),os.lstat(self.lock.path))):
            raise RuntimeError("live host lock for this database required")
        ownership=self.lock if held_lock is None else nullcontext(held_lock)
        with ownership, self._hints(), ThreadPoolExecutor(max_workers=self.parallel) as pool:
            c=Coordination(self.db, admission=self.admission)
            try:
                for lane in self.lanes:
                    c.discover(lane.principal,lane.guard.session)
                for p in projects:
                    if recover_fenced_host is True:
                        c.restart(p,prior_executor_fenced=True)
                    else:
                        c.expire(p)
                if allowed is not None and not allowed:
                    if drain and any(c.db.execute(
                            "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? AND phase='unknown'",
                            (lane.principal.project,lane.principal.worker)).fetchone()
                            for lane in self.lanes):
                        raise RuntimeError("unknown delivery requires reconciliation")
                    return 0
                while not self.stop.is_set() and time.monotonic()<end:
                    # Clear before inspecting DB: a concurrent notification
                    # either appears in the DB read or remains set for next tick.
                    self.wake.clear()
                    for p in projects:
                        c.expire(p)
                    for lane,future in list(active.items()):
                        if future.done():
                            del active[lane]
                            mid=active_task.pop(lane, None)
                            try:
                                res=future.result()
                                completed+=res=="terminal"
                                if allowed is not None and res != "terminal" and mid is not None:
                                    skipped_allowed.add(mid)
                            except Exception as exc:
                                failure=failure or exc
                    if self.stop.is_set():
                        break
                    if failure:
                        if not active:
                            break
                        self.wake.wait(min(self.poll_seconds,max(0,end-time.monotonic())))
                        continue
                    if drain and any(c.db.execute(
                            "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? AND phase='unknown'",
                            (lane.principal.project,lane.principal.worker)).fetchone()
                            for lane in self.lanes):
                        failure=RuntimeError("unknown delivery requires reconciliation")
                        continue
                    halting = bool(stop_new_submit is not None and stop_new_submit())
                    if drain and not active:
                        if halting:
                            break
                        if allowed is None:
                            if all(not c.db.execute(
                                    "SELECT 1 FROM coord_tasks WHERE project=? AND worker=? "
                                    "AND phase IN ('pending','leased','submitting','busy') LIMIT 1",
                                    (lane.principal.project,lane.principal.worker)).fetchone()
                                    for lane in self.lanes):
                                break
                        else:
                            pending_allowed = allowed - skipped_allowed
                            if not pending_allowed or not any(
                                    c.db.execute(
                                        "SELECT 1 FROM coord_tasks WHERE project=? AND message_id=? "
                                        "AND phase IN ('pending','leased','submitting','busy') LIMIT 1",
                                        (lane.principal.project, mid)).fetchone()
                                    for lane in self.lanes for mid in pending_allowed):
                                break
                    if not halting:
                        for index in range(len(self.lanes)):
                            lane=self.lanes[(first+index)%len(self.lanes)]
                            if len(active)>=self.parallel:
                                break
                            if lane in active or lane.guard.state!=SessionState.IDLE:
                                continue
                            nxt=c.db.execute(
                                "SELECT message_id FROM coord_tasks WHERE project=? AND worker=? AND phase='pending' "
                                "ORDER BY rowid LIMIT 1",
                                (lane.principal.project,lane.principal.worker)).fetchone()
                            if nxt and (allowed is None or (nxt[0] in allowed and nxt[0] not in skipped_allowed)):
                                active_task[lane]=nxt[0]
                                active[lane]=pool.submit(self._lane,lane,end,allowed,stop_new_submit,deadline_ns)
                                active[lane].add_done_callback(lambda f: self.notify()
                                    if f.exception() or f.result()=="terminal" else None)
                    first=(first+1)%len(self.lanes)
                    self.wake.wait(min(self.poll_seconds,max(0,end-time.monotonic())))
            finally:
                self.request_stop()
                c.close()
                # The lock is held through all bounded worker exits.
                for future in active.values():
                    try:
                        completed+=future.result()=="terminal"
                    except Exception as exc:
                        if failure is None:
                            failure=exc
        if failure is not None:
            raise RuntimeError("runtime halted; inspect durable evidence before recovery") from failure
        return completed
