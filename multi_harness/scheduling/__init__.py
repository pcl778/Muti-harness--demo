"""Bounded foreground host for an installed, independently approved team plan."""
import time
from contextlib import ExitStack, closing
from dataclasses import dataclass
from threading import Event

from ..admission import Admission, require
from ..coordination import Coordination
from ..runtime import HostLock, Runtime


@dataclass(frozen=True)
class Progress:
    turns: int
    phases: dict
    accepted_versions: dict
    waiting: tuple
    remaining_messages: int
    remaining_delegates: int


def progress(c, turns):
    policy = c.admission
    plan = policy.plan
    rows = c.db.execute("SELECT message_id, phase, kind FROM coord_tasks WHERE project=?",
                        (plan.host.project,)).fetchall()
    phases = {key: phase for key, phase, _ in rows}
    require(phases.keys() <= policy.tasks.keys(), "unplanned work")
    accepted = {}
    for key, version in c.db.execute("SELECT task, version FROM managed_reviews ORDER BY rowid"):
        if phases.get(key) == "completed" and policy.accepted(c, key, version):
            accepted[key] = version
    waiting = tuple(key for key in policy.tasks if key not in phases)
    return Progress(turns, phases, accepted, waiting, plan.budget - len(rows),
                    plan.delegates - sum(kind == "delegate" for _, _, kind in rows))


class TeamHost:
    """Trusted host callbacks must be bounded. Preparation and probes are read-only."""

    def __init__(self, database, *, project, approval, registry, observe, check_live, lanes):
        self.database = database
        self.project = project
        self.approval = approval
        self.registry = registry
        self.observe = observe
        self.check_live = check_live
        self.lanes = tuple(lanes)
        self.paused = Event()
        self.runtime = None

    def pause(self):
        self.paused.set()
        active = self.runtime
        if active is not None:
            active.request_stop()

    def run(self, *, max_seconds, recover_fenced_host=False, wait_for_work=False,
            poll_seconds=0.25, task_seconds=45, lease_seconds=60):
        require(type(max_seconds) in (int, float) and 0 < max_seconds <= 86400,
                "bounded foreground window required")
        require(callable(self.check_live) and callable(self.observe), "missing permission probes")
        end = time.monotonic() + max_seconds
        with HostLock(self.database) as lock, ExitStack() as stack:
            with closing(Coordination(lock.database)) as c:
                policy = Admission.restore(c, self.approval, self.registry, self.observe)
            plan = policy.plan
            require(plan.host.project == self.project, "wrong project")
            c = stack.enter_context(closing(Coordination(lock.database, admission=policy)))
            bindings = {(t.assignment.worker, t.evidence.session, t.instruction) for t in plan.tasks}
            require(bindings == {(l.principal.worker, l.guard.session, l.mailbox_instruction)
                                 for l in self.lanes}, "missing or unexpected lane")
            for lane in self.lanes:
                session = lane.guard.session
                require(lane.principal.project == self.project and lane.handoff_instruction is None
                        and lane.guard.adapter is self.registry.resolve(session), "wrong lane")
                c.discover(lane.principal, session)
            end = min(end, time.monotonic() + (plan.deadline_ns - time.time_ns()) / 1e9)
            require(time.monotonic() < end, "expired window")

            def probe(adapter, session):
                result = self.check_live(adapter, session)
                require(not self.paused.is_set() and time.monotonic() < end, "window stopped")
                return result

            policy.check_live = probe
            turns = 0

            def new_runtime():
                return Runtime(lock.database, self.lanes, parallel=plan.parallel,
                                  admission=policy, poll_seconds=poll_seconds,
                                  lease_seconds=lease_seconds, task_seconds=task_seconds)

            runtime = new_runtime()
            if recover_fenced_host is True:
                c.restart(self.project, prior_executor_fenced=True)
            while True:
                c.expire(self.project)
                state = progress(c, turns)
                if self.paused.is_set() or time.monotonic() >= end:
                    return state
                require(not {"unknown", "submitting", "busy", "leased"} & set(state.phases.values()),
                        "prior executor or unresolved delivery")
                if c._one("SELECT 1 FROM coord_members WHERE project=? AND human=1", self.project):
                    return state
                if not policy.ready_roots(c) and "pending" not in state.phases.values():
                    if not wait_for_work or not state.waiting or state.remaining_messages <= 0:
                        return state
                    self.paused.wait(min(poll_seconds, max(0, end - time.monotonic())))
                    continue
                policy.submit_ready(c)
                remaining = end - time.monotonic()
                if remaining <= 0 or self.paused.is_set():
                    return progress(c, turns)
                self.runtime = runtime
                if self.paused.is_set():
                    return progress(c, turns)
                try:
                    turns += runtime.run(max_seconds=remaining, drain=True, held_lock=lock)
                finally:
                    self.runtime = None
                runtime = new_runtime()
