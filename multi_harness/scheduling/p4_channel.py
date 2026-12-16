"""P4 managed MCP channel adapter over TeamOrchestrator, TeamWorkspace, and ResourceRegistry."""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, Mapping, Optional, Tuple
import uuid

from .orchestrator import TeamOrchestrator
from ..adapter import SessionRef
from ..admission import Denied, encode, require
from ..message_store import Principal
from ..permission_boundary import (
    CapabilityEvidence,
    NativePermissionProfile,
    OperationCategory,
    PermissionScope,
    VerificationState,
)
from ..registry import AdapterRegistry, Scope
from ..runtime import signal_mailbox

ROOT = Path(__file__).resolve().parents[2]
WORKERS = ("codex", "antigravity")


def p4_loader_digest() -> str:
    """Deterministic SHA-256 over top-level multi_harness/*.py and multi_harness/scheduling/*.py."""
    files: Dict[str, str] = {}
    for p in sorted((ROOT / "multi_harness").glob("*.py")):
        files[p.name] = hashlib.sha256(p.read_bytes()).hexdigest()
    for p in sorted((ROOT / "multi_harness" / "scheduling").glob("*.py")):
        files[f"scheduling/{p.name}"] = hashlib.sha256(p.read_bytes()).hexdigest()
    return hashlib.sha256(encode(files).encode("utf-8")).hexdigest()


def _read_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _digest_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def serialize_profile(profile: NativePermissionProfile) -> Dict[str, Any]:
    """Persist host-observed NativePermissionProfile for fail-closed P4 channel verification."""
    return {
        "harness": profile.harness,
        "session": {
            "harness": profile.session.harness,
            "runner": profile.session.runner,
            "project": profile.session.project,
            "native_id": profile.session.native_id,
        },
        "version": profile.version,
        "config_sha256": profile.config_sha256,
        "proof_sha256": profile.proof_sha256,
        "expires_ns": profile.expires_ns,
        "scope": {
            "project": profile.scope.project,
            "allowed_tools": sorted(profile.scope.allowed_tools),
            "allowed_rel_paths": sorted(profile.scope.allowed_rel_paths),
            "allow_write": bool(profile.scope.allow_write),
            "allowed_extensions": sorted(profile.scope.allowed_extensions),
        },
        "enforced_limits": sorted(profile.enforced_limits),
        "capabilities": profile.capability_matrix(),
        "unmanaged_boundaries": list(profile.unmanaged_boundaries),
    }


def deserialize_profile(raw: Mapping[str, Any]) -> NativePermissionProfile:
    s = SessionRef(**raw["session"])
    sc = raw["scope"]
    scope = PermissionScope(
        project=sc["project"],
        allowed_tools=frozenset(sc["allowed_tools"]),
        allowed_rel_paths=frozenset(sc["allowed_rel_paths"]),
        allow_write=bool(sc["allow_write"]),
        allowed_extensions=frozenset(sc.get("allowed_extensions", ())),
    )
    caps = tuple(
        CapabilityEvidence(
            capability=c["capability"],
            category=OperationCategory(c["category"]),
            state=VerificationState(c["state"]),
            harness=c["harness"],
            scope_note=c["scope_note"],
            source_config_sha256=c.get("source_config_sha256"),
            evidence_digest=c.get("evidence_digest"),
            code_revision=c.get("code_revision"),
            session_native_id=c.get("session_native_id"),
            trust_boundary=c.get("trust_boundary", ""),
        )
        for c in raw.get("capabilities", ())
    )
    return NativePermissionProfile(
        harness=raw["harness"],
        session=s,
        version=raw["version"],
        config_sha256=raw["config_sha256"],
        proof_sha256=raw["proof_sha256"],
        expires_ns=int(raw["expires_ns"]),
        scope=scope,
        enforced_limits=frozenset(raw.get("enforced_limits", ())),
        capabilities=caps,
        unmanaged_boundaries=tuple(raw.get("unmanaged_boundaries", ())),
    )


def build_channel_profile_observer(
    run_dir: Path,
    start: Mapping[str, Any],
    *,
    configured_fn: Callable[[], dict],
) -> Callable[[Any, SessionRef], NativePermissionProfile]:
    """Fail-closed profile observer for MCP child processes using host-recorded profile proofs."""

    def observe(_adapter: Any, session: SessionRef) -> NativePermissionProfile:
        require(
            not (run_dir / "closed.json").exists() and time.time_ns() < int(start["end_ns"]),
            "expired or closed p4 window",
        )
        require(configured_fn() == start["config"], "channel configuration drift")
        profiles_path = run_dir / "profiles.json"
        require(
            profiles_path.is_file() and not profiles_path.is_symlink(),
            "missing host permission profiles",
        )
        all_profiles = _read_json(profiles_path)
        raw = all_profiles.get(session.native_id)
        require(isinstance(raw, Mapping), "session permission profile not recorded")
        profile = deserialize_profile(raw)
        require(
            profile.session == session and time.time_ns() < profile.expires_ns,
            "permission profile session mismatch or expired",
        )
        return profile

    return observe


def _validate_run_dir(run_dir: Path) -> None:
    require(
        run_dir.resolve(strict=True) == run_dir and not run_dir.is_symlink() and run_dir.is_dir(),
        "unsafe p4 run directory",
    )
    require(not (run_dir / "closed.json").exists(), "p4 grant already closed")
    for p in run_dir.iterdir():
        if p.is_symlink():
            raise PermissionError("symlinked artifact inside p4 run directory")
        if p.name == "runtime.sqlite.wake":
            require(p.is_fifo(), "invalid wake fifo")
        elif p.is_file():
            require(p.stat().st_nlink == 1, "hardlinked file inside p4 run directory")


def resolve_p4_delivery(
    worker_harness: str,
    delivery_token: str,
    *,
    grant: Mapping[str, Any],
    configured_fn: Callable[[], dict],
) -> Tuple[TeamOrchestrator, Principal, SessionRef, Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    """Resolve and strictly verify a live P4 delivery token to its exact TeamOrchestrator, Principal, and Task."""
    require(worker_harness in WORKERS, "invalid native worker harness")
    require(grant.get("mode") == "p4", "not a p4 active grant")
    run_id = uuid.UUID(grant["run"]).hex
    run_dir = Path(grant["run_dir"])
    require(run_dir.name == run_id, "grant run_dir mismatch")
    _validate_run_dir(run_dir)

    started_path = run_dir / "started.json"
    require(started_path.is_file() and not started_path.is_symlink(), "missing started.json")
    started_raw = started_path.read_bytes()
    require(_digest_bytes(started_raw) == grant["digest"], "changed p4 authorization")
    start = json.loads(started_raw)
    now = time.time_ns()
    require(
        start.get("mode") == "p4"
        and start.get("plan_approval") == grant.get("approval")
        and start.get("config") == configured_fn()
        and int(start["at"]) <= now < int(start["end_ns"]) <= int(start["at"]) + int(start["max_seconds"]) * 10**9,
        "invalid or expired p4 grant",
    )

    db = run_dir / "runtime.sqlite"
    require(db.is_file() and not db.is_symlink() and db.stat().st_nlink == 1, "missing p4 runtime database")

    project = start["project"]
    registry = AdapterRegistry()
    # Bind all registered members from runtime.sqlite after verifying accepted-<worker>.json receipts.
    import sqlite3

    with closing(sqlite3.connect(str(db))) as conn:
        conn.row_factory = sqlite3.Row
        ct = conn.execute(
            "SELECT * FROM coord_tasks WHERE project=? AND request_id=?",
            (project, delivery_token),
        ).fetchone()
        require(ct is not None, "unknown delivery_token")
        worker_name = ct["worker"]
        member_row = conn.execute(
            "SELECT * FROM coord_members WHERE project=? AND worker=?",
            (project, worker_name),
        ).fetchone()
        require(member_row is not None, "unregistered worker")
        require(member_row["harness"] == worker_harness, "cross-harness delivery_token forbidden")
        members = conn.execute(
            "SELECT worker, harness, runner, native_id FROM coord_members WHERE project=? AND worker!=?",
            (project, start.get("host_worker", "host")),
        ).fetchall()

    installed_scopes = set()
    target_session: Optional[SessionRef] = None
    for m in members:
        accepted_path = run_dir / f"accepted-{m['worker']}.json"
        require(accepted_path.is_file() and not accepted_path.is_symlink(), "missing accepted session receipt")
        acc_session = SessionRef(**_read_json(accepted_path)["session"])
        row_session = SessionRef(m["harness"], m["runner"], project, m["native_id"])
        require(acc_session == row_session, "accepted session mismatch")
        sk = Scope.of(row_session)
        if sk not in installed_scopes:
            registry.install(sk, row_session)
            installed_scopes.add(sk)
        registry.bind(row_session)
        if m["worker"] == worker_name:
            target_session = row_session

    require(target_session is not None, "target session not bound")
    principal = Principal(project, worker_name)
    observe_profile = build_channel_profile_observer(run_dir, start, configured_fn=configured_fn)
    orch = TeamOrchestrator.restore(
        db,
        project=project,
        approval=start["plan_approval"],
        registry=registry,
        observe_profile=observe_profile,
    )
    try:
        p4_row = orch.coord._one(
            "SELECT * FROM p4_tasks WHERE project=? AND active_coord_msg_id=?",
            project,
            ct["message_id"],
        )
        if p4_row is None:
            msg_id = ct["message_id"]
            if "__a" in msg_id:
                base_tid = msg_id.rsplit("__a", 1)[0]
                superseded = orch.coord._one(
                    "SELECT active_coord_msg_id, active_epoch FROM p4_tasks WHERE project=? AND task_id=?",
                    project,
                    base_tid,
                )
                if superseded is not None and (
                    superseded["active_coord_msg_id"] != msg_id or int(superseded["active_epoch"]) > 1
                ):
                    raise PermissionError("stale assignment or superseded delivery")
            raise PermissionError("unmanaged p4 task")
        orch.team.verify_assignment_epoch(
            project,
            p4_row["task_id"],
            expected_assignment_id=p4_row["active_assignment_id"],
            expected_epoch=p4_row["active_epoch"],
            worker=principal,
            session=target_session,
        )
        return orch, principal, target_session, dict(p4_row), dict(ct), start
    except BaseException:
        orch.close()
        raise


def _channel_ledger_snapshot(orch: TeamOrchestrator) -> Dict[str, Any]:
    project = orch.plan.project
    usage = orch.budget_usage()
    tables = (
        "p4_tasks",
        "coord_tasks",
        "messages",
        "coord_mailbox_events",
        "tw_assignments",
        "tw_delegations",
        "dispatch_attempts",
        "p4_reservations",
        "p4_adjustments",
    )
    counts = {
        tbl: int(orch.coord.db.execute(f"SELECT count(*) FROM {tbl} WHERE project=?", (project,)).fetchone()[0])
        for tbl in tables
    }
    leases = [
        {
            "message_id": r["message_id"],
            "worker": r["worker"],
            "phase": r["phase"],
            "request_id": r["request_id"],
            "token": r["token"],
        }
        for r in orch.coord.db.execute(
            "SELECT message_id, worker, phase, request_id, token FROM coord_tasks "
            "WHERE project=? AND phase IN ('leased','submitting','busy') ORDER BY rowid",
            (project,),
        ).fetchall()
    ]
    return {
        "budget": {
            "turns_used": int(usage["turns_used"]),
            "peer_messages_used": int(usage["peer_messages_used"]),
            "delegates_used": int(usage["delegates_used"]),
            "substitutions_used": int(usage["substitutions_used"]),
        },
        "counts": counts,
        "active_leases": leases,
    }


def _native_call_count(run_dir: Path) -> int:
    return sum(1 for p in run_dir.glob("dispatch-*.json") if p.is_file() and not p.is_symlink())


def _append_rejection_audit(run_dir: Path, entry: Mapping[str, Any]) -> None:
    path = run_dir / "a09-budget-rejections.jsonl"
    if path.is_symlink():
        raise PermissionError("a09-budget-rejections.jsonl cannot be a symlink")
    line = (json.dumps(entry, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def tool_artifact(worker, operation, delivery_token, *, grant, configured_fn, channel_home, **params):
    from . import p4_engineering as eng

    run_dir = channel_home.parent / "p4-runs" / uuid.UUID(grant["run"]).hex
    require(str(run_dir) == grant["run_dir"] and not (run_dir / "spent.json").exists()
            and not (run_dir / "paused.json").exists(), "not an active engineering directory")
    orch, principal, session, row, _, start = resolve_p4_delivery(
        worker, delivery_token, grant=grant, configured_fn=configured_fn)
    with closing(orch):
        profile_name = start.get("profile")
        require(profile_name in (eng.PROFILE, eng.FALLBACK_PROFILE)
                and start["run"] == run_dir.name
                and start["channel_home"] == str(channel_home)
                and start["p4_loader_digest"] == p4_loader_digest(),
                "not an engineering grant")
        is_fallback = profile_name == eng.FALLBACK_PROFILE
        expected_plan = (
            eng.fallback_plan(start["project"], start["end_ns"], live=True)
            if is_fallback
            else eng.engineering_plan(start["project"], start["end_ns"], live=True)
        )
        require(orch.plan == expected_plan, "not an engineering grant")
        raw = (run_dir / "request.json").read_bytes()
        request = json.loads(raw)
        if is_fallback:
            eng.validate_fallback_request(request)
        else:
            eng.validate_request(request)
        require(request.get("profile") == profile_name and request["run"] == run_dir.name
                and _digest_bytes(raw) == start["approval"]
                and request["files"] == start["files"] and request["config"] == start["config"]
                and request["p4_loader_digest"] == start["p4_loader_digest"], "artifact approval mismatch")
        tid = row["task_id"]
        args = (orch, principal.worker, session, delivery_token)
        pointer = channel_home / "active.json"
        require(not pointer.is_symlink() and _read_json(pointer) == grant, "artifact grant revoked")
        if operation == "read_artifact":
            require(tid in ("review", "consume") and not params, "read outside reader task")
            snap = eng.read_module(orch, tid, *args[1:])
            return {"sha": snap.content_sha256, "version": snap.version, "content": snap.content}
        require(worker == "codex" and tid == "build", "write outside Codex build")
        if operation == "claim_artifact":
            require(not params, "unexpected claim fields")
            snap = eng.claim_module(*args)
        else:
            require(operation == "write_artifact" and set(params) == {"expected_version", "content"},
                    "invalid artifact operation")
            snap = eng.write_module(*args, params["content"], expected_version=params["expected_version"])
        return {"sha": snap.content_sha256, "version": snap.version}


def tool_list_workers(
    worker_harness: str,
    delivery_token: str,
    *,
    grant: Mapping[str, Any],
    configured_fn: Callable[[], dict],
) -> list[str]:
    orch, principal, session, p4_row, _ct, _start = resolve_p4_delivery(
        worker_harness,
        delivery_token,
        grant=grant,
        configured_fn=configured_fn,
    )
    with closing(orch):
        spec = orch._task_spec(p4_row["task_id"])
        profile = orch._verify_worker_boundary(principal.worker, spec)
        effective = orch.team.effective_permissions(
            orch.plan.project,
            spec.task_id,
            project_scope=orch.plan.project_scope,
            task_scope=spec.task_scope,
            native_scope=profile.scope,
        )
        require("list_workers" in effective.allowed_tools, "list_workers not authorized for task")
        with orch._tx():
            orch.coord._active_delivery(principal, session, delivery_token)
            return list(orch.coord.discover(principal, session))


def tool_get_message(
    worker_harness: str,
    message_id: str,
    delivery_token: str,
    page: int = 0,
    *,
    grant: Mapping[str, Any],
    configured_fn: Callable[[], dict],
) -> dict[str, str]:
    require(type(page) is int and page == 0, "unexpected page")
    orch, principal, session, p4_row, _ct, _start = resolve_p4_delivery(
        worker_harness,
        delivery_token,
        grant=grant,
        configured_fn=configured_fn,
    )
    with closing(orch):
        spec = orch._task_spec(p4_row["task_id"])
        profile = orch._verify_worker_boundary(principal.worker, spec)
        effective = orch.team.effective_permissions(
            orch.plan.project,
            spec.task_id,
            project_scope=orch.plan.project_scope,
            task_scope=spec.task_scope,
            native_scope=profile.scope,
        )
        require("get_message" in effective.allowed_tools, "get_message not authorized for task")
        result = orch.coord.read_from_active(principal, session, delivery_token, message_id)
        orch._sync_from_coord()
        require(
            len(json.dumps(result, ensure_ascii=False).encode("utf-8")) <= 3400,
            "response exceeds native output budget",
        )
        return result


def tool_send_message(
    worker_harness: str,
    recipient: str,
    message_id: str,
    body: str,
    delivery_token: str,
    *,
    grant: Mapping[str, Any],
    configured_fn: Callable[[], dict],
) -> dict[str, str]:
    require(
        type(body) is str
        and bool(body.strip())
        and len(json.dumps(body, ensure_ascii=False).encode("utf-8")) <= 2700,
        "invalid or oversized reply body",
    )
    orch, principal, session, p4_row, ct, start = resolve_p4_delivery(
        worker_harness,
        delivery_token,
        grant=grant,
        configured_fn=configured_fn,
    )
    with closing(orch):
        spec = orch._task_spec(p4_row["task_id"])
        profile = orch._verify_worker_boundary(principal.worker, spec)
        effective = orch.team.effective_permissions(
            orch.plan.project,
            spec.task_id,
            project_scope=orch.plan.project_scope,
            task_scope=spec.task_scope,
            native_scope=profile.scope,
        )
        require("send_message" in effective.allowed_tools, "send_message not authorized for task")
        read_ev = orch.coord._one(
            "SELECT 1 FROM coord_mailbox_events WHERE project=? AND request_id=? "
            "AND source_task=? AND operation='read' LIMIT 1",
            start["project"],
            delivery_token,
            ct["message_id"],
        )
        require(read_ev is not None, "must read inbound message before sending")
        before_snap = _channel_ledger_snapshot(orch)
        run_dir = Path(grant["run_dir"])
        before_native = _native_call_count(run_dir)
        try:
            msg_id = orch.send_peer_message(
                source_task_id=p4_row["task_id"],
                sender=principal,
                sender_session=session,
                delivery_token=delivery_token,
                message_id=message_id,
                recipient=Principal(start["project"], recipient),
                body=body,
            )
        except Denied as exc:
            err_msg = str(exc)
            if err_msg in ("peer message budget exhausted", "turn budget exhausted"):
                after_snap = _channel_ledger_snapshot(orch)
                after_native = _native_call_count(run_dir)
                _append_rejection_audit(
                    Path(grant["run_dir"]),
                    {
                        "kind": "peer_message_budget" if err_msg == "peer message budget exhausted" else "turn_budget",
                        "request_id": delivery_token,
                        "worker": principal.worker,
                        "source_task_id": p4_row["task_id"],
                        "error": err_msg,
                        "before": before_snap,
                        "after": after_snap,
                        "delta_zero": before_snap == after_snap,
                        "native_dispatch_records_before": before_native,
                        "native_dispatch_records_after": after_native,
                        "native_dispatch_records_added": after_native - before_native,
                        "at_ns": time.time_ns(),
                    },
                )
            raise
        signal_mailbox(orch.path)
        return {"message_id": msg_id, "state": orch.coord.store.get(principal, msg_id).state}
