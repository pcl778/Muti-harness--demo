"""Fail-closed correlation of candidate Antigravity completion evidence.

This is a P2 reference validator for synthetic observations, not an assertion
that the installed App has a verified terminal event/turn-ID mapping.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
from pathlib import Path
import re
import time
from typing import Iterable, Optional, Tuple

from .adapter import Message, SessionRef, _request_id


@dataclass(frozen=True)
class PendingTurn:
    session: SessionRef
    request_id: str
    exact_input: str
    submitted_ns: int
    baseline_event_ids: frozenset[str]


def managed_prompt(text: str, request_id: str) -> str:
    """Explicit request marker in managed inputs; never rewrite human inputs."""
    rid = _request_id(request_id)
    return "[Multi-Harness request " + rid + "]\n" + text


def _matches_native_input(observed: str, exact: str) -> bool:
    if observed == exact:
        return True
    # Installed App v2.40.0 wraps native user messages in this exact envelope.
    # Do not search for a substring or strip arbitrary metadata from a prompt.
    prefix = "<USER_REQUEST>\n" + exact + "\n</USER_REQUEST>\n"
    if not observed.startswith(prefix):
        return False
    suffix = observed[len(prefix):]
    return re.fullmatch(
        r"<ADDITIONAL_METADATA>\nThe current local time is: "
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})"
        r"\.?\n</ADDITIONAL_METADATA>"
        r"(?:\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from "
        r"[^\n<>]{1,120} to [^\n<>]{1,120}\. No need to comment on this change if the user "
        r"doesn't ask about it\. If reporting what model you are, please use a human readable "
        r"name instead of the exact string\.\n</USER_SETTINGS_CHANGE>)?", suffix) is not None


@dataclass(frozen=True)
class CorrelatedStop:
    """Native Stop observation, NOT a fabricated native turn ID."""
    session: SessionRef
    request_id: str
    status: str
    event_id: str
    input_sha256: str


def correlated_stop(pending: PendingTurn, observed_after_cursor: Tuple[Message, ...],
                       events: Tuple[dict, ...], *, owned: bool,
                       scope_verified: bool, receipt_confirmed: bool) -> Optional[CorrelatedStop]:
    """Return candidate terminal status or None; never auto-send or accept work.

    Requires a fresh input marker, no second user input, a matching Stop
    fingerprint and verified scope, plus native receipt. The caller must
    still verify hook continuation/idle semantics before granting new sends.
    """
    if not (owned and scope_verified and receipt_confirmed):
        return None
    rid = _request_id(pending.request_id)
    if not pending.exact_input.startswith("[Multi-Harness request "+rid+"]\n"):
        return None
    inputs = [m for m in observed_after_cursor if m.role == "user"]
    if len(inputs) != 1 or not _matches_native_input(inputs[0].text, pending.exact_input):
        return None
    expected = hashlib.sha256(pending.exact_input.encode("utf-8")).hexdigest()
    candidates = {}
    for e in events:
        eid = e.get("event_id")
        when = e.get("observed_ns")
        if (not isinstance(eid,str) or not eid or eid in pending.baseline_event_ids
                or e.get("session_id") != pending.session.native_id
                or type(when) is not int or when < pending.submitted_ns
                or e.get("input_sha256") != expected):
            continue
        # Duplicate ID with inconsistent payload is ambiguous.
        if eid in candidates and candidates[eid] != e:
            return None
        candidates[eid] = e
    if len(candidates) != 1:
        return None
    e = next(iter(candidates.values()))
    if e.get("fully_idle") is not True or e.get("continuation_active") is not False:
        return None
    reason = e.get("termination_reason")
    if reason == "USER_CANCELED":
        return CorrelatedStop(pending.session, rid, "interrupted", e["event_id"], expected)
    if reason in ("ERROR","MAX_INVOCATIONS","MAX_FORCED_INVOCATIONS","MAX_TOKEN_BUDGET_EXCEEDED"):
        return CorrelatedStop(pending.session, rid, "failed", e["event_id"], expected)
    if reason != "NO_TOOL_CALL":
        return None
    idx = observed_after_cursor.index(inputs[0])
    if not any(m.role == "assistant" and m.status == "DONE" and m.text
               for m in observed_after_cursor[idx+1:]):
        return None
    return CorrelatedStop(pending.session, rid, "completed", e["event_id"], expected)


def terminal_candidate(pending: PendingTurn, observed_after_cursor: Tuple[Message, ...],
                       events: Tuple[dict, ...], *, owned: bool,
                       scope_verified: bool, receipt_confirmed: bool) -> Optional[str]:
    evidence = correlated_stop(pending, observed_after_cursor, events, owned=owned,
                               scope_verified=scope_verified, receipt_confirmed=receipt_confirmed)
    return evidence.status if evidence else None


class AntigravityActivity(str, Enum):
    """Scion-inspired separation of turn completion, peer wait, and overall task end."""

    BUSY = "busy"
    TURN_ENDED_WAITING_PEER = "turn_ended_waiting_peer"
    TURN_ENDED_IDLE = "turn_ended_idle"
    TURN_FAILED = "turn_failed"
    TURN_INTERRUPTED = "turn_interrupted"
    HUMAN_TAKEOVER = "human_takeover"
    UNKNOWN_FROZEN = "unknown_frozen"


def classify_turn_state(
    task_phase: str,
    *,
    human_owned: bool,
    stop_evidence: Optional[CorrelatedStop] = None,
    outbound_peer_phases: Tuple[str, ...] = (),
) -> AntigravityActivity:
    """Classify turn lifecycle without conflating turn stop with P4/P5 completion."""
    if human_owned:
        return AntigravityActivity.HUMAN_TAKEOVER
    if task_phase == "unknown":
        return AntigravityActivity.UNKNOWN_FROZEN
    if task_phase in ("leased", "submitting", "busy"):
        return AntigravityActivity.BUSY
    if task_phase == "failed" or (stop_evidence is not None and stop_evidence.status == "failed"):
        return AntigravityActivity.TURN_FAILED
    if task_phase == "interrupted" or (stop_evidence is not None and stop_evidence.status == "interrupted"):
        return AntigravityActivity.TURN_INTERRUPTED
    if (
        task_phase == "completed"
        and stop_evidence is not None
        and stop_evidence.status == "completed"
    ):
        waiting_phases = ("pending", "leased", "submitting", "busy", "unknown")
        if any(phase in waiting_phases for phase in outbound_peer_phases):
            return AntigravityActivity.TURN_ENDED_WAITING_PEER
        return AntigravityActivity.TURN_ENDED_IDLE
    return AntigravityActivity.UNKNOWN_FROZEN


@dataclass(frozen=True)
class NativeMcpCorrelation:
    verified: bool
    operation: str
    message_id: str
    request_id: str
    native_tool_name: Optional[str]
    body_sha256: Optional[str]
    stop_event_id: Optional[str]
    reasons: Tuple[str, ...]


def correlate_mcp_evidence(
    *,
    server_name: str,
    operation: str,
    session: SessionRef,
    request_id: str,
    message_id: str,
    tool_calls: Tuple,
    mailbox_events: Tuple[dict, ...],
    dispatch_attempt: Optional[dict],
    stop_evidence: Optional[CorrelatedStop],
) -> NativeMcpCorrelation:
    """Fail-closed correlation of native tool call, SQLite event, dispatch, and Stop."""
    rid = _request_id(request_id)
    if operation not in ("read", "send"):
        raise ValueError("operation must be 'read' or 'send'")
    if not isinstance(server_name, str) or not server_name:
        raise ValueError("server_name required")
    tool_suffix = "get_message" if operation == "read" else "send_message"
    expected_tool = f"mcp_{server_name}_{tool_suffix}"
    reasons = []

    matched_tool = None
    for tc in tool_calls:
        if (
            getattr(tc, "name", None) == expected_tool
            and isinstance(getattr(tc, "args", None), dict)
            and tc.args.get("message_id") == message_id
            and tc.args.get("delivery_token") == rid
        ):
            matched_tool = tc
            break
    if matched_tool is None:
        reasons.append("missing_native_tool_call")

    matched_event = None
    for ev in mailbox_events:
        if (
            ev.get("operation") == operation
            and ev.get("message_id") == message_id
            and ev.get("request_id") == rid
            and ev.get("harness") == session.harness
            and ev.get("runner") == session.runner
            and ev.get("native_id") == session.native_id
            and isinstance(ev.get("body_sha256"), str)
            and len(ev.get("body_sha256", "")) == 64
        ):
            matched_event = ev
            break
    if matched_event is None:
        reasons.append("missing_mailbox_event")

    if (
        not isinstance(dispatch_attempt, dict)
        or dispatch_attempt.get("request_id") != rid
        or dispatch_attempt.get("state") != "accepted"
        or dispatch_attempt.get("harness") != session.harness
        or dispatch_attempt.get("runner") != session.runner
        or dispatch_attempt.get("native_id") != session.native_id
    ):
        reasons.append("missing_accepted_dispatch")

    if (
        not isinstance(stop_evidence, CorrelatedStop)
        or stop_evidence.session != session
        or stop_evidence.request_id != rid
        or stop_evidence.status != "completed"
    ):
        reasons.append("missing_completed_stop")

    return NativeMcpCorrelation(
        verified=len(reasons) == 0,
        operation=operation,
        message_id=message_id,
        request_id=rid,
        native_tool_name=matched_tool.name if matched_tool is not None else None,
        body_sha256=matched_event["body_sha256"] if matched_event is not None else None,
        stop_event_id=stop_evidence.event_id if stop_evidence is not None else None,
        reasons=tuple(reasons),
    )


class AntigravityLaneObserver:
    """Bounded native observation helper wiring AntigravityAdapter/Stop into Runtime.Lane."""

    def __init__(
        self,
        *,
        adapter,
        bridge,
        session: SessionRef,
        project_id: str,
        workspaces: Iterable[Path],
        events_dir: Path,
        database: Path,
        handoff_instruction: Optional[str] = None,
    ):
        self.adapter = adapter
        self.bridge = bridge
        self.session = session
        self.project_id = project_id
        self.workspaces = tuple(workspaces)
        self.events_dir = Path(events_dir)
        self.database = Path(database)
        self.handoff_instruction = handoff_instruction
        self.mailbox_instruction: Optional[str] = None
        self._cursor = None
        self.last_turn_messages: Tuple[Message, ...] = ()
        self.last_turn_tool_calls: Tuple = ()
        self.last_stop: Optional[CorrelatedStop] = None

    @property
    def cursor(self):
        return self._cursor

    def advance_verified_cursor(self, cursor) -> None:
        if cursor is None or cursor.session != self.session:
            raise ValueError("verified cursor session mismatch")
        self._cursor = cursor

    def sync_cursor(self):
        cursor, _, _ = self.adapter.read_observations(self.session, self._cursor)
        self._cursor = cursor
        return cursor

    def ready(self) -> bool:
        from .native_scope import attach_antigravity

        try:
            attach_antigravity(
                self.adapter,
                self.session.native_id,
                project_id=self.project_id,
                workspaces=self.workspaces,
            )
            cursor, messages, _ = self.adapter.read_observations(self.session, self._cursor)
        except Exception:
            return False
        if any(m.role == "user" for m in messages):
            return False
        self._cursor = cursor
        return True

    def prepare(self, lease):
        from .coordination import Coordination
        from .dispatch import notification, result_handoff
        from .stop_hook import load_events

        start_cursor, _, _ = self.adapter.read_observations(self.session, self._cursor)
        self._cursor = start_cursor
        submitted_ns = time.time_ns()
        baseline_ids = frozenset(e["event_id"] for e in load_events(self.events_dir))
        c = Coordination(self.database)
        try:
            msg = c.store.get(lease.member, lease.task)
        finally:
            c.close()
        exact_input = (
            notification(msg, lease.request_id, mailbox_instruction=self.mailbox_instruction)
            if self.handoff_instruction is None
            else result_handoff(msg, lease.request_id, self.handoff_instruction)
        )
        pending = PendingTurn(
            self.session,
            lease.request_id,
            exact_input,
            submitted_ns,
            baseline_ids,
        )
        turn_cursor = start_cursor
        observed_messages = []
        observed_tools = []

        def observe(_lease, receipt):
            nonlocal turn_cursor
            if receipt.request_id != lease.request_id:
                return None
            turn_cursor, new_msgs, new_tools = self.adapter.read_observations(
                self.session, turn_cursor
            )
            observed_messages.extend(new_msgs)
            observed_tools.extend(new_tools)
            try:
                receipt_confirmed = self.bridge.reconcile(lease.request_id) is not None
            except Exception:
                receipt_confirmed = False
            evidence = correlated_stop(
                pending,
                tuple(observed_messages),
                load_events(self.events_dir),
                owned=True,
                scope_verified=True,
                receipt_confirmed=receipt_confirmed,
            )
            if evidence is not None:
                self._cursor = turn_cursor
                self.last_turn_messages = tuple(observed_messages)
                self.last_turn_tool_calls = tuple(observed_tools)
                self.last_stop = evidence
            return evidence

        return observe


def build_antigravity_lane(
    principal,
    guard,
    *,
    adapter,
    bridge,
    project_id: str,
    workspaces: Iterable[Path],
    events_dir: Path,
    database: Path,
    handoff_instruction: Optional[str] = None,
    mailbox_instruction: Optional[str] = None,
):
    """Construct a Runtime.Lane paired with its AntigravityLaneObserver."""
    from .runtime import Lane

    observer = AntigravityLaneObserver(
        adapter=adapter,
        bridge=bridge,
        session=guard.session,
        project_id=project_id,
        workspaces=workspaces,
        events_dir=events_dir,
        database=database,
        handoff_instruction=handoff_instruction,
    )
    observer.mailbox_instruction = mailbox_instruction
    observer.sync_cursor()
    lane = Lane(
        principal=principal,
        guard=guard,
        ready=observer.ready,
        prepare=observer.prepare,
        handoff_instruction=handoff_instruction,
        mailbox_instruction=mailbox_instruction,
    )
    return lane, observer


def manual_takeover_prompt(challenge: str) -> str:
    """Exact human-entered prompt required for HT-03 manual takeover verification."""
    if type(challenge) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{6,64}", challenge):
        raise ValueError("challenge must be 6..64 ASCII alphanumeric/underscore/hyphen characters")
    return f"人工接管验收：{challenge}。仅回复该 challenge，不调用工具、不修改文件。"


@dataclass(frozen=True)
class IdleBaselineCheck:
    verified_idle: bool
    session: SessionRef
    cursor: object
    baseline_event_ids: frozenset[str]
    reasons: Tuple[str, ...]


def verify_antigravity_idle_baseline(
    adapter,
    bridge,
    session: SessionRef,
    *,
    project_id: str,
    workspaces: Iterable[Path],
    events_dir: Path,
    coordination=None,
    principal=None,
) -> IdleBaselineCheck:
    """Fail-closed check that an Antigravity session is scoped, idle, and has no in-flight bridge work."""
    from .native_scope import attach_antigravity
    from .stop_hook import load_events

    reasons = []
    cursor = None
    try:
        attached = attach_antigravity(
            adapter,
            session.native_id,
            project_id=project_id,
            workspaces=workspaces,
        )
        if attached != session:
            reasons.append("session_ref_mismatch")
    except Exception as exc:
        reasons.append(f"scope_error:{type(exc).__name__}")

    messages = ()
    try:
        cur = None
        collected = []
        for _ in range(64):
            nxt, batch, _ = adapter.read_observations(session, cur)
            collected.extend(batch)
            if cur is not None and nxt == cur:
                break
            if cur is None and nxt.offset == 0:
                cur = nxt
                break
            cur = nxt
        cursor = cur
        messages = tuple(collected)
    except Exception as exc:
        reasons.append(f"transcript_error:{type(exc).__name__}")

    try:
        events = load_events(Path(events_dir))
    except Exception as exc:
        events = ()
        reasons.append(f"events_error:{type(exc).__name__}")

    baseline_ids = frozenset(e["event_id"] for e in events)

    # Check bridge in-flight requests if bridge exposes root directory.
    bridge_root = getattr(bridge, "root", None)
    if bridge_root is not None:
        intents_dir = Path(bridge_root) / "client_intents"
        if intents_dir.is_dir():
            for p in intents_dir.glob("*.json"):
                if p.is_symlink() or not p.is_file():
                    continue
                rid = p.stem
                try:
                    info = bridge.inspect_request(rid)
                except Exception:
                    reasons.append(f"bridge_inspect_error:{rid}")
                    continue
                if info.get("state") in ("in_flight_inbox", "in_flight_processing"):
                    reasons.append(f"bridge_in_flight:{rid}:{info.get('state')}")

    if coordination is not None and principal is not None:
        active = coordination.db.execute(
            "SELECT message_id, phase FROM coord_tasks WHERE project=? AND worker=? "
            "AND phase IN ('submitting', 'busy', 'unknown')",
            (principal.project, principal.worker),
        ).fetchall()
        for row in active:
            reasons.append(f"active_task:{row['message_id']}:{row['phase']}")

    if messages:
        user_indices = [i for i, m in enumerate(messages) if m.role == "user"]
        if user_indices:
            last_user_idx = user_indices[-1]
            tail = messages[last_user_idx + 1 :]
            if not any(m.role == "assistant" and m.status == "DONE" and m.text.strip() for m in tail):
                reasons.append("latest_turn_missing_done_reply")
            else:
                session_events = [
                    e
                    for e in events
                    if e.get("session_id") == session.native_id
                    and e.get("fully_idle") is True
                    and e.get("continuation_active") is False
                ]
                if not session_events:
                    reasons.append("missing_idle_stop_event")

    return IdleBaselineCheck(
        verified_idle=len(reasons) == 0 and cursor is not None,
        session=session,
        cursor=cursor,
        baseline_event_ids=baseline_ids,
        reasons=tuple(reasons),
    )


@dataclass(frozen=True)
class ManualTurnEvidence:
    verified: bool
    session: SessionRef
    challenge: str
    end_cursor: object
    stop_event_id: Optional[str]
    input_sha256: Optional[str]
    reply_text: Optional[str]
    tool_call_count: int
    reasons: Tuple[str, ...]


def verify_manual_takeover_turn(
    adapter,
    session: SessionRef,
    *,
    project_id: str,
    workspaces: Iterable[Path],
    start_cursor,
    baseline_event_ids: frozenset[str],
    takeover_at_ns: int,
    challenge: str,
    events_dir: Path,
) -> ManualTurnEvidence:
    """Independently verify one exact HT-03 human turn without side-effecting calls."""
    from .native_scope import attach_antigravity
    from .stop_hook import load_events

    expected_prompt = manual_takeover_prompt(challenge)
    matched_input_text: Optional[str] = None
    expected_sha256: Optional[str] = None
    reasons = []

    try:
        attached = attach_antigravity(
            adapter,
            session.native_id,
            project_id=project_id,
            workspaces=workspaces,
        )
        if attached != session:
            reasons.append("session_ref_mismatch")
    except Exception as exc:
        reasons.append(f"scope_error:{type(exc).__name__}")

    end_cursor = start_cursor
    messages = ()
    tool_calls = ()
    try:
        cur = start_cursor
        all_msgs = []
        all_tools = []
        for _ in range(16):
            nxt, batch_msgs, batch_tools = adapter.read_observations(session, cur)
            all_msgs.extend(batch_msgs)
            all_tools.extend(batch_tools)
            if nxt == cur:
                break
            cur = nxt
        end_cursor = cur
        messages = tuple(all_msgs)
        tool_calls = tuple(all_tools)
    except Exception as exc:
        reasons.append(f"transcript_error:{type(exc).__name__}")

    if len(tool_calls) != 0:
        reasons.append("unexpected_tool_calls")

    user_msgs = [m for m in messages if m.role == "user"]
    if len(user_msgs) != 1:
        reasons.append(f"expected_one_user_input_got_{len(user_msgs)}")
        reply_text = None
    else:
        observed_user = user_msgs[0].text
        for variant in (expected_prompt, expected_prompt + "\n"):
            if _matches_native_input(observed_user, variant):
                matched_input_text = variant
                break
        if matched_input_text is None:
            reasons.append("manual_input_mismatch")
        else:
            expected_sha256 = hashlib.sha256(matched_input_text.encode("utf-8")).hexdigest()
        idx = messages.index(user_msgs[0])
        after_user = messages[idx + 1 :]
        done_replies = [
            m.text.strip()
            for m in after_user
            if m.role == "assistant" and m.status == "DONE" and m.text.strip()
        ]
        if not done_replies:
            reasons.append("missing_done_assistant_reply")
            reply_text = None
        elif len(done_replies) != 1 or done_replies[-1] != challenge:
            reasons.append("challenge_reply_mismatch")
            reply_text = done_replies[-1]
        else:
            reply_text = done_replies[-1]

    stop_event_id = None
    if expected_sha256 is not None:
        try:
            events = load_events(Path(events_dir))
            candidates = {}
            for e in events:
                eid = e.get("event_id")
                when = e.get("observed_ns")
                if (
                    not isinstance(eid, str)
                    or not eid
                    or eid in baseline_event_ids
                    or e.get("session_id") != session.native_id
                    or type(when) is not int
                    or when < takeover_at_ns
                    or e.get("input_sha256") != expected_sha256
                ):
                    continue
                if eid in candidates and candidates[eid] != e:
                    reasons.append("ambiguous_stop_event")
                    candidates = {}
                    break
                candidates[eid] = e
            if len(candidates) != 1:
                reasons.append(f"expected_one_stop_event_got_{len(candidates)}")
            else:
                ev = next(iter(candidates.values()))
                if ev.get("fully_idle") is not True or ev.get("continuation_active") is not False:
                    reasons.append("stop_event_not_idle")
                elif ev.get("termination_reason") != "NO_TOOL_CALL":
                    reasons.append(f"unexpected_termination_reason:{ev.get('termination_reason')}")
                else:
                    stop_event_id = ev["event_id"]
        except Exception as exc:
            reasons.append(f"events_error:{type(exc).__name__}")
    else:
        reasons.append("expected_one_stop_event_got_0")

    return ManualTurnEvidence(
        verified=len(reasons) == 0,
        session=session,
        challenge=challenge,
        end_cursor=end_cursor,
        stop_event_id=stop_event_id,
        input_sha256=expected_sha256,
        reply_text=reply_text,
        tool_call_count=len(tool_calls),
        reasons=tuple(reasons),
    )


def release_antigravity_takeover(
    coordination,
    principal,
    guard,
    *,
    adapter,
    project_id: str,
    workspaces: Iterable[Path],
    verification: ManualTurnEvidence,
    observer: Optional[AntigravityLaneObserver] = None,
    human_confirmed_release: bool = False,
) -> None:
    """Release human takeover only after verified HT-03 evidence and explicit human release."""
    from .native_scope import attach_antigravity

    if human_confirmed_release is not True:
        raise PermissionError("explicit human release confirmation required")
    if not isinstance(verification, ManualTurnEvidence) or verification.verified is not True:
        raise RuntimeError("verified manual takeover turn required before release")
    if verification.session != guard.session or verification.tool_call_count != 0:
        raise RuntimeError("manual verification session or tool-call check failed")

    attached = attach_antigravity(
        adapter,
        guard.session.native_id,
        project_id=project_id,
        workspaces=workspaces,
    )
    if attached != guard.session:
        raise PermissionError("native scope mismatch at release")
    nxt, new_msgs, new_tools = adapter.read_observations(guard.session, verification.end_cursor)
    if nxt != verification.end_cursor or new_msgs or new_tools:
        raise RuntimeError("unexpected native activity after verified manual turn")

    member = coordination._member(principal, guard.session)
    if not member["human"]:
        raise RuntimeError("session is not under human takeover")
    coordination.release(principal, guard, native_idle=True, history_reconciled=True)
    if observer is not None:
        observer.advance_verified_cursor(verification.end_cursor)
