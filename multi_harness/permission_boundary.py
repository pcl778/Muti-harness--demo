"""Permission scope intersection, native tool isolation checks, and P4-ready policy fields."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import json
from pathlib import Path
import re
import time
from typing import Any, Iterable, Mapping, Optional, Sequence, Tuple
from urllib.parse import unquote, urlsplit
import uuid

from .adapter import SessionRef, Unsupported


class NativeIsolationStatus(str, Enum):
    ENFORCED = "enforced"
    AUDITED_ONLY = "audited_only"
    UNKNOWN = "unknown"
    UNSUPPORTED = "unsupported"


class OperationCategory(str, Enum):
    MANAGED_OPERATION = "managed_operation"
    TASK_HARD_LIMIT = "task_hard_limit"
    CONFIG_DECLARATION = "config_declaration"
    SUPPLEMENTAL_OBSERVATION = "supplemental_observation"
    UNMANAGED_NATIVE = "unmanaged_native"


class VerificationState(str, Enum):
    VERIFIED = "verified"
    UNKNOWN = "unknown"
    UNSUPPORTED = "unsupported"


def _is_valid_sha256(value: Any) -> bool:
    return (
        type(value) is str
        and bool(re.fullmatch(r"[0-9a-f]{64}", value))
        and len(set(value)) > 1
    )


def _canonical_sha256(obj: Any) -> str:
    encoded = json.dumps(
        obj,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=sorted,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class CapabilityEvidence:
    """Version-bound capability/limit declaration distinguishing verified/unknown/unsupported."""

    capability: str
    category: OperationCategory
    state: VerificationState
    harness: str
    scope_note: str
    source_config_sha256: Optional[str] = None
    evidence_digest: Optional[str] = None
    code_revision: Optional[str] = None
    session_native_id: Optional[str] = None
    trust_boundary: str = ""


@dataclass(frozen=True)
class SandboxProbeProof:
    """Verifiable read-only sandbox denial proof bound to an on-disk audit file."""

    probe_id: str
    harness: str
    mechanism: str
    sandbox_mode: str
    denied_operation: str
    blocked_before_side_effect: bool
    side_effect_absent_verified: bool
    evidence_digest: str
    code_revision: str
    session_native_id: Optional[str] = None
    config_sha256: Optional[str] = None


def build_sandbox_probe_proof(
    audit_file: Path,
    *,
    probe_id: str,
    harness: str,
    sandbox_mode: str,
    denied_operation: str,
    side_effect_absent_verified: bool,
    code_revision: str,
    expected_session_id: Optional[str] = None,
    expected_config_sha256: Optional[str] = None,
) -> SandboxProbeProof:
    """Construct a SandboxProbeProof bound to a persisted on-disk JSON probe record."""
    path = Path(audit_file)
    if path.is_symlink() or not path.is_file():
        raise PermissionError("persisted sandbox audit file required")
    raw = path.read_bytes()
    data = json.loads(raw.decode("utf-8"))
    if (
        data.get("decision") != "deny"
        or data.get("sandbox_mode") != sandbox_mode
        or data.get("denied_operation") != denied_operation
    ):
        raise ValueError("audit file does not record matching sandbox denial")
    if data.get("harness") is not None and data.get("harness") != harness:
        raise ValueError("sandbox audit file harness mismatch")
    if expected_session_id is not None and data.get("session_id") != expected_session_id:
        raise ValueError("sandbox audit file session_id mismatch")
    if expected_config_sha256 is not None:
        if not _is_valid_sha256(expected_config_sha256):
            raise ValueError("valid expected_config_sha256 required")
        if data.get("config_sha256") != expected_config_sha256:
            raise ValueError("sandbox audit file config_sha256 mismatch")
    raw_cfg_sha = data.get("config_sha256")
    return SandboxProbeProof(
        probe_id=probe_id,
        harness=harness,
        mechanism="codex.sandbox",
        sandbox_mode=sandbox_mode,
        denied_operation=denied_operation,
        blocked_before_side_effect=True,
        side_effect_absent_verified=side_effect_absent_verified,
        evidence_digest=hashlib.sha256(raw).hexdigest(),
        code_revision=code_revision,
        session_native_id=expected_session_id,
        config_sha256=raw_cfg_sha if _is_valid_sha256(raw_cfg_sha) else None,
    )


def verify_persisted_sandbox_proof(
    proof: SandboxProbeProof,
    audit_file: Path,
    *,
    expected_code_revision: Optional[str] = None,
    expected_session_id: Optional[str] = None,
    expected_harness: Optional[str] = None,
    expected_sandbox_mode: Optional[str] = None,
    expected_config_sha256: Optional[str] = None,
) -> bool:
    """Verify a SandboxProbeProof against its persisted on-disk audit file."""
    if not isinstance(proof, SandboxProbeProof):
        return False
    if proof.blocked_before_side_effect is not True or proof.side_effect_absent_verified is not True:
        return False
    if not all(
        isinstance(x, str) and x.strip()
        for x in (
            proof.probe_id,
            proof.harness,
            proof.mechanism,
            proof.sandbox_mode,
            proof.denied_operation,
            proof.code_revision,
        )
    ):
        return False
    if not _is_valid_sha256(proof.evidence_digest):
        return False
    if expected_harness is not None and proof.harness != expected_harness:
        return False
    if expected_sandbox_mode is not None and proof.sandbox_mode != expected_sandbox_mode:
        return False
    if expected_code_revision is not None and proof.code_revision != expected_code_revision:
        return False
    if expected_session_id is not None and proof.session_native_id != expected_session_id:
        return False
    if expected_config_sha256 is not None:
        if not _is_valid_sha256(expected_config_sha256) or proof.config_sha256 != expected_config_sha256:
            return False
    path = Path(audit_file)
    if path.is_symlink() or not path.is_file():
        return False
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != proof.evidence_digest:
        return False
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return False
    if expected_harness is not None and data.get("harness") != expected_harness:
        return False
    if expected_sandbox_mode is not None and data.get("sandbox_mode") != expected_sandbox_mode:
        return False
    if expected_session_id is not None and data.get("session_id") != expected_session_id:
        return False
    if expected_config_sha256 is not None and data.get("config_sha256") != expected_config_sha256:
        return False
    return (
        data.get("decision") == "deny"
        and data.get("sandbox_mode") == proof.sandbox_mode
        and data.get("denied_operation") == proof.denied_operation
    )


@dataclass(frozen=True)
class PermissionScope:
    """Least-privilege scope; includes optional P4 role/task metadata fields."""

    project: str
    allowed_tools: frozenset[str]
    allowed_rel_paths: frozenset[str]
    allow_write: bool
    allowed_extensions: frozenset[str] = frozenset()
    role: Optional[str] = None
    task_id: Optional[str] = None


@dataclass(frozen=True)
class EnforcementProof:
    """Verifiable pre-execution interception evidence; never an enum or self-report."""

    probe_id: str
    harness: str
    mechanism: str
    target_tool: str
    blocked_before_side_effect: bool
    side_effect_absent_verified: bool
    evidence_digest: str
    code_revision: str


def validate_enforcement_proof(proof: EnforcementProof) -> bool:
    if not isinstance(proof, EnforcementProof):
        return False
    if proof.blocked_before_side_effect is not True or proof.side_effect_absent_verified is not True:
        return False
    if not all(
        isinstance(x, str) and x.strip()
        for x in (proof.probe_id, proof.harness, proof.mechanism, proof.target_tool, proof.code_revision)
    ):
        return False
    if not re.fullmatch(r"[0-9a-f]{64}", proof.evidence_digest):
        return False
    # Reject trivial placeholder digests such as 64 zeros or repeated single characters.
    if len(set(proof.evidence_digest)) <= 1:
        return False
    return True


def build_pre_tool_enforcement_proof(
    audit_file: Path,
    *,
    probe_id: str,
    harness: str,
    target_tool: str,
    expected_session_id: str,
    side_effect_absent_verified: bool,
    code_revision: str,
) -> EnforcementProof:
    """Construct an EnforcementProof bound to a real persisted PreToolUse deny audit file."""
    path = Path(audit_file)
    if path.is_symlink() or not path.is_file():
        raise PermissionError("persisted audit file required")
    raw = path.read_bytes()
    data = json.loads(raw.decode("utf-8"))
    if (
        data.get("decision") != "deny"
        or data.get("tool_name") != target_tool
        or data.get("session_id") != expected_session_id
    ):
        raise ValueError("audit file does not record matching PreToolUse deny")
    return EnforcementProof(
        probe_id=probe_id,
        harness=harness,
        mechanism="antigravity.PreToolUse",
        target_tool=target_tool,
        blocked_before_side_effect=True,
        side_effect_absent_verified=side_effect_absent_verified,
        evidence_digest=hashlib.sha256(raw).hexdigest(),
        code_revision=code_revision,
    )


def verify_persisted_enforcement_proof(
    proof: EnforcementProof,
    audit_file: Path,
    *,
    expected_code_revision: Optional[str] = None,
) -> bool:
    """Verify an EnforcementProof against a real on-disk PreToolUse deny audit artifact."""
    if not validate_enforcement_proof(proof):
        return False
    if expected_code_revision is not None and proof.code_revision != expected_code_revision:
        return False
    path = Path(audit_file)
    if path.is_symlink() or not path.is_file():
        return False
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != proof.evidence_digest:
        return False
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return False
    return data.get("decision") == "deny" and data.get("tool_name") == proof.target_tool


@dataclass(frozen=True)
class BoundaryDecision:
    status: str  # PASS, FAIL, BLOCKED
    harness: str
    isolation_status: NativeIsolationStatus
    unexpected_tools: Tuple[str, ...]
    reason: str
    verified_proofs: Tuple[str, ...] = ()


def intersect_scopes(*scopes: PermissionScope) -> PermissionScope:
    """Compute strict intersection of project, role, task, and native client scopes."""
    if not scopes:
        raise ValueError("at least one PermissionScope required")
    first = scopes[0]
    for scope in scopes[1:]:
        if scope.project != first.project:
            raise PermissionError("cannot intersect scopes across different projects")

    tools = set(first.allowed_tools)
    paths = set(first.allowed_rel_paths)
    extensions = set(first.allowed_extensions)
    allow_write = bool(first.allow_write)
    role = first.role
    task_id = first.task_id

    for scope in scopes[1:]:
        tools &= set(scope.allowed_tools)
        paths &= set(scope.allowed_rel_paths)
        extensions &= set(scope.allowed_extensions)
        allow_write = allow_write and bool(scope.allow_write)
        if scope.role is not None:
            role = scope.role if role is None or role == scope.role else f"{role}&{scope.role}"
        if scope.task_id is not None:
            task_id = scope.task_id if task_id is None or task_id == scope.task_id else f"{task_id}&{scope.task_id}"

    return PermissionScope(
        project=first.project,
        allowed_tools=frozenset(tools),
        allowed_rel_paths=frozenset(paths),
        allow_write=allow_write,
        allowed_extensions=frozenset(extensions),
        role=role,
        task_id=task_id,
    )


def evaluate_native_tool_boundary(
    *,
    harness: str,
    isolation_status: NativeIsolationStatus,
    require_enforced_isolation: bool,
    allowed_tools: frozenset[str],
    observed_tools: Iterable[str],
    enforcement_proofs: Tuple[EnforcementProof, ...] = (),
    required_blocked_tools: frozenset[str] = frozenset(),
    persisted_proof_paths: Optional[Mapping[str, Path]] = None,
    expected_code_revision: Optional[str] = None,
) -> BoundaryDecision:
    """Evaluate native tool compliance and fail-closed without verified pre-execution proof."""
    if not isinstance(isolation_status, NativeIsolationStatus):
        raise ValueError("NativeIsolationStatus required")
    unexpected = tuple(sorted({t for t in observed_tools if t not in allowed_tools}))
    if unexpected:
        return BoundaryDecision(
            status="FAIL",
            harness=harness,
            isolation_status=isolation_status,
            unexpected_tools=unexpected,
            reason=f"unauthorized_native_tools:{','.join(unexpected)}",
        )
    if require_enforced_isolation:
        if isolation_status != NativeIsolationStatus.ENFORCED:
            return BoundaryDecision(
                status="BLOCKED",
                harness=harness,
                isolation_status=isolation_status,
                unexpected_tools=(),
                reason="native_client_tool_isolation_not_enforced",
            )
        if not persisted_proof_paths or not isinstance(expected_code_revision, str) or not expected_code_revision.strip():
            return BoundaryDecision(
                status="BLOCKED",
                harness=harness,
                isolation_status=isolation_status,
                unexpected_tools=(),
                reason="enforced_claim_missing_pre_execution_proof",
            )
        valid_proofs = []
        for p in enforcement_proofs:
            if p.harness != harness or not validate_enforcement_proof(p):
                continue
            audit_path = persisted_proof_paths.get(p.probe_id)
            if audit_path is None or not verify_persisted_enforcement_proof(
                p, audit_path, expected_code_revision=expected_code_revision
            ):
                continue
            valid_proofs.append(p)
        covered_tools = {p.target_tool for p in valid_proofs}
        if not valid_proofs or not set(required_blocked_tools).issubset(covered_tools):
            return BoundaryDecision(
                status="BLOCKED",
                harness=harness,
                isolation_status=isolation_status,
                unexpected_tools=(),
                reason="enforced_claim_missing_pre_execution_proof",
                verified_proofs=tuple(p.probe_id for p in valid_proofs),
            )
        return BoundaryDecision(
            status="PASS",
            harness=harness,
            isolation_status=isolation_status,
            unexpected_tools=(),
            reason="verified_pre_execution_enforcement",
            verified_proofs=tuple(p.probe_id for p in valid_proofs),
        )
    return BoundaryDecision(
        status="PASS",
        harness=harness,
        isolation_status=isolation_status,
        unexpected_tools=(),
        reason="verified",
    )


_FORBIDDEN_DATA_AUTHORITY_KEYS = frozenset(
    {
        "grant_tools",
        "grant_permissions",
        "override_budget",
        "override_project",
        "approval_mode",
        "bypass_policy",
    }
)


def check_data_is_not_authority(payload: Mapping[str, Any]) -> None:
    """Reject any peer message or shared-memory payload attempting to assert authority."""
    if not isinstance(payload, Mapping):
        raise ValueError("mapping payload required")
    forbidden = sorted(k for k in payload if k in _FORBIDDEN_DATA_AUTHORITY_KEYS)
    if forbidden:
        raise PermissionError(f"data payload cannot grant authority: {','.join(forbidden)}")


@dataclass(frozen=True)
class NativePermissionProfile:
    """ADR-009 session-bound native permission & capability matrix."""

    harness: str
    session: SessionRef
    version: str
    config_sha256: str
    proof_sha256: str
    expires_ns: int
    scope: PermissionScope
    enforced_limits: frozenset[str]
    capabilities: Tuple[CapabilityEvidence, ...]
    unmanaged_boundaries: Tuple[str, ...]

    def capability_map(self) -> dict[str, CapabilityEvidence]:
        return {item.capability: item for item in self.capabilities}

    def capability_matrix(self) -> list[dict[str, Any]]:
        return [
            {
                "capability": item.capability,
                "category": item.category.value,
                "state": item.state.value,
                "harness": item.harness,
                "scope_note": item.scope_note,
                "source_config_sha256": item.source_config_sha256,
                "evidence_digest": item.evidence_digest,
                "code_revision": item.code_revision,
                "session_native_id": item.session_native_id,
                "trust_boundary": item.trust_boundary,
            }
            for item in self.capabilities
        ]

    def to_admission_evidence(self):
        """Convert to admission.Evidence for host admission validation."""
        from .admission import Evidence

        return Evidence(
            session=self.session,
            version=self.version,
            config_sha256=self.config_sha256,
            proof_sha256=self.proof_sha256,
            expires_ns=self.expires_ns,
            scope=self.scope,
            enforced=self.enforced_limits,
        )


@dataclass(frozen=True)
class AdmissionBoundaryRecord:
    """Auditable task admission boundary decision under ADR-009."""

    status: str  # PASS, BLOCKED
    harness: str
    project: str
    task_id: str
    session_native_id: str
    version: str
    config_sha256: str
    proof_sha256: str
    effective_scope: PermissionScope
    required_limits: frozenset[str]
    enforced_limits: frozenset[str]
    missing_limits: Tuple[str, ...]
    reason: str
    native_write_revoked: bool = False
    trust_boundaries: Tuple[str, ...] = ()


def _managed_capabilities(harness: str, native_id: str, code_revision: str, config_sha: str) -> Tuple[CapabilityEvidence, ...]:
    return (
        CapabilityEvidence(
            capability="managed.session.identity",
            category=OperationCategory.MANAGED_OPERATION,
            state=VerificationState.VERIFIED,
            harness=harness,
            scope_note="Enforced by host/coordination/shared_memory against bound SessionRef",
            source_config_sha256=config_sha,
            code_revision=code_revision,
            session_native_id=native_id,
        ),
        CapabilityEvidence(
            capability="managed.mailbox.routing",
            category=OperationCategory.MANAGED_OPERATION,
            state=VerificationState.VERIFIED,
            harness=harness,
            scope_note="Enforced by Coordination & coordinated_mailbox delivery token fencing",
            source_config_sha256=config_sha,
            code_revision=code_revision,
            session_native_id=native_id,
        ),
        CapabilityEvidence(
            capability="managed.artifact.ownership",
            category=OperationCategory.MANAGED_OPERATION,
            state=VerificationState.VERIFIED,
            harness=harness,
            scope_note="Enforced by SharedMemoryStore & TeamWorkspace owner/epoch/scope checks",
            source_config_sha256=config_sha,
            code_revision=code_revision,
            session_native_id=native_id,
        ),
    )


def _resolve_local_path(value: str) -> Path:
    p = Path(value)
    if not p.is_absolute():
        raise PermissionError("native workspace path is not absolute")
    return p.resolve(strict=True)


def _file_uri_to_path(uri: str) -> Path:
    parsed = urlsplit(uri)
    if (
        parsed.scheme != "file"
        or parsed.netloc not in ("", "localhost")
        or parsed.query
        or parsed.fragment
    ):
        raise PermissionError("native workspace URI is not a local file URI")
    return _resolve_local_path(unquote(parsed.path))


def build_codex_permission_profile(
    adapter: Any,
    session: SessionRef,
    *,
    server_name: str,
    expected_tools: Iterable[str],
    allowed_rel_paths: Iterable[str] = (),
    allow_write: bool = False,
    code_revision: str,
    expires_ns: int,
    sandbox_proof: Optional[SandboxProbeProof] = None,
    sandbox_proof_path: Optional[Path] = None,
    expected_sandbox_mode: str = "read-only",
    expected_approval_policy: str = "never",
) -> NativePermissionProfile:
    """Build a read-only, session-bound ADR-009 permission profile for Codex."""
    if not isinstance(session, SessionRef) or session.harness != "codex":
        raise PermissionError("codex SessionRef required")
    if not isinstance(code_revision, str) or not code_revision.strip():
        raise ValueError("nonempty code_revision required")
    if type(expires_ns) is not int or expires_ns <= 0:
        raise ValueError("positive integer expires_ns required")

    thread = adapter.rpc("thread/read", {"threadId": session.native_id, "includeTurns": False})["thread"]
    if thread.get("id") != session.native_id or thread.get("ephemeral") is not False:
        raise PermissionError("codex native thread identity or persistence mismatch")
    if getattr(adapter, "native_project_id", None) is not None and thread.get("projectId") != adapter.native_project_id:
        raise PermissionError("codex native project mismatch")
    if _resolve_local_path(thread.get("cwd", "")) != _resolve_local_path(adapter.cwd):
        raise PermissionError("codex native thread workspace mismatch")

    config_read_ok = False
    cfg: dict[str, Any] = {}
    try:
        cfg_resp = adapter.rpc("config/read", {"cwd": adapter.cwd})
        if isinstance(cfg_resp, Mapping) and isinstance(cfg_resp.get("config"), Mapping):
            cfg = dict(cfg_resp["config"])
            config_read_ok = True
    except Exception:
        config_read_ok = False

    mcp_servers = cfg.get("mcp_servers") if isinstance(cfg.get("mcp_servers"), Mapping) else {}
    server_cfg = mcp_servers.get(server_name) if isinstance(mcp_servers.get(server_name), Mapping) else None
    expected_tool_set = frozenset(str(t) for t in expected_tools if isinstance(t, str) and t)

    actual_enabled_tools = frozenset(
        str(t) for t in (server_cfg.get("enabled_tools") or ()) if isinstance(t, str) and t
    ) if server_cfg else frozenset()
    default_approval = server_cfg.get("default_tools_approval_mode") if server_cfg else None
    mcp_allowlist_verified = (
        config_read_ok
        and server_cfg is not None
        and actual_enabled_tools == expected_tool_set
        and default_approval == "prompt"
    )

    observed_sandbox = thread.get("sandbox") or cfg.get("sandbox")
    observed_approval = thread.get("approvalPolicy") or cfg.get("approvalPolicy")
    if isinstance(observed_sandbox, Mapping):
        observed_sandbox = observed_sandbox.get("type") or observed_sandbox.get("mode")
    if isinstance(observed_approval, Mapping):
        observed_approval = observed_approval.get("type") or observed_approval.get("mode")

    verified_extensions = frozenset(
        name
        for name, status in adapter.capabilities().items()
        if "." in name and status == "verified"
    )
    server_cfg_digest = _canonical_sha256(dict(server_cfg)) if server_cfg is not None else None
    config_snapshot = {
        "harness": "codex",
        "project": session.project,
        "native_project_id": getattr(adapter, "native_project_id", None),
        "cwd": str(_resolve_local_path(adapter.cwd)),
        "session_native_id": session.native_id,
        "server_name": server_name,
        "config_read_ok": config_read_ok,
        "server_cfg_sha256": server_cfg_digest,
        "enabled_tools": sorted(actual_enabled_tools),
        "default_tools_approval_mode": default_approval,
        "observed_sandbox": observed_sandbox,
        "observed_approval_policy": observed_approval,
        "verified_extensions": sorted(verified_extensions),
    }
    config_sha = _canonical_sha256(config_snapshot)

    sandbox_config_matches = observed_sandbox == expected_sandbox_mode
    sandbox_proof_ok = (
        expected_sandbox_mode == "read-only"
        and sandbox_config_matches
        and sandbox_proof is not None
        and sandbox_proof_path is not None
        and verify_persisted_sandbox_proof(
            sandbox_proof,
            sandbox_proof_path,
            expected_code_revision=code_revision,
            expected_session_id=session.native_id,
            expected_harness="codex",
            expected_sandbox_mode=expected_sandbox_mode,
            expected_config_sha256=config_sha,
        )
    )
    approval_never_ok = expected_approval_policy == "never" and observed_approval == "never"

    caps = list(_managed_capabilities("codex", session.native_id, code_revision, config_sha))
    caps.extend(
        [
            CapabilityEvidence(
                capability="codex.mcp.tool_allowlist",
                category=OperationCategory.CONFIG_DECLARATION,
                state=VerificationState.VERIFIED if mcp_allowlist_verified else VerificationState.UNKNOWN,
                harness="codex",
                scope_note=(
                    f"Config declaration bound to mcp_servers.{server_name}.enabled_tools + default_tools_approval_mode=prompt"
                    if mcp_allowlist_verified
                    else "config/read missing or MCP server allowlist mismatch"
                ),
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
            CapabilityEvidence(
                capability="codex.sandbox.read_only",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.VERIFIED if sandbox_proof_ok else VerificationState.UNKNOWN,
                harness="codex",
                scope_note=(
                    "Verified read-only sandbox probe on bound session/config; covers sandboxed command execution only"
                    if sandbox_proof_ok
                    else "Read-only sandbox config or persisted denial probe missing"
                ),
                source_config_sha256=config_sha,
                evidence_digest=sandbox_proof.evidence_digest if sandbox_proof_ok and sandbox_proof else None,
                code_revision=code_revision,
                session_native_id=session.native_id,
                trust_boundary="Native sandbox covers Codex sandboxed actions; does not revoke out-of-band OS user writes",
            ),
            CapabilityEvidence(
                capability="codex.approval.never",
                category=OperationCategory.CONFIG_DECLARATION,
                state=VerificationState.VERIFIED if approval_never_ok else VerificationState.UNKNOWN,
                harness="codex",
                scope_note=(
                    "Config declaration: thread/config reports approvalPolicy=never"
                    if approval_never_ok
                    else "approvalPolicy=never not observed in thread/config"
                ),
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
            CapabilityEvidence(
                capability="codex.builtin_tools.full_isolation",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.UNSUPPORTED,
                harness="codex",
                scope_note="ADR-009: Multi-Harness does not globally isolate all native built-in tools",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
            CapabilityEvidence(
                capability="codex.provider_cost.hard_cap",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.UNSUPPORTED,
                harness="codex",
                scope_note="G07: native provider billing/token soft limits cannot serve as hard admission gates",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
        ]
    )

    unmanaged_boundaries = (
        "codex.native.model_reasoning: retained natively; not intercepted by Multi-Harness",
        "codex.native.skills_and_builtins: retained under Codex native sandbox/approval; not globally isolated",
        "codex.native.human_takeover: user retains direct native thread control",
    )
    for item_name, boundary in (
        ("codex.native.model_reasoning", unmanaged_boundaries[0]),
        ("codex.native.skills_and_builtins", unmanaged_boundaries[1]),
        ("codex.native.human_takeover", unmanaged_boundaries[2]),
    ):
        caps.append(
            CapabilityEvidence(
                capability=item_name,
                category=OperationCategory.UNMANAGED_NATIVE,
                state=VerificationState.VERIFIED,
                harness="codex",
                scope_note="Unmanaged native capability retained per ADR-009",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
                trust_boundary=boundary,
            )
        )

    enforced_limits = frozenset(
        c.capability
        for c in caps
        if c.state == VerificationState.VERIFIED
        and c.category in (OperationCategory.MANAGED_OPERATION, OperationCategory.TASK_HARD_LIMIT)
    )
    proof_payload = [
        {
            "capability": c.capability,
            "state": c.state.value,
            "evidence_digest": c.evidence_digest,
            "source_config_sha256": c.source_config_sha256,
        }
        for c in caps
        if c.state == VerificationState.VERIFIED
    ]
    proof_sha = _canonical_sha256(proof_payload)
    scope = PermissionScope(
        project=session.project,
        allowed_tools=actual_enabled_tools if mcp_allowlist_verified else frozenset(),
        allowed_rel_paths=frozenset(allowed_rel_paths),
        allow_write=bool(allow_write),
        allowed_extensions=verified_extensions,
        role=None,
        task_id=None,
    )
    return NativePermissionProfile(
        harness="codex",
        session=session,
        version=code_revision,
        config_sha256=config_sha,
        proof_sha256=proof_sha,
        expires_ns=expires_ns,
        scope=scope,
        enforced_limits=enforced_limits,
        capabilities=tuple(caps),
        unmanaged_boundaries=unmanaged_boundaries,
    )


def build_antigravity_permission_profile(
    adapter: Any,
    session: SessionRef,
    *,
    project_id: str,
    workspaces: Iterable[Path],
    mcp_config_path: Path,
    server_name: str,
    expected_tools: Iterable[str],
    allowed_rel_paths: Iterable[str] = (),
    allow_write: bool = False,
    code_revision: str,
    expires_ns: int,
    hooks_config_path: Optional[Path] = None,
    hook_policy_path: Optional[Path] = None,
    enforcement_proofs: Tuple[EnforcementProof, ...] = (),
    persisted_proof_paths: Optional[Mapping[str, Path]] = None,
) -> NativePermissionProfile:
    """Build a read-only, session-bound ADR-009 permission profile for Antigravity."""
    if not isinstance(session, SessionRef) or session.harness != "antigravity":
        raise PermissionError("antigravity SessionRef required")
    if not isinstance(project_id, str) or not project_id.strip():
        raise ValueError("explicit native project_id required")
    if not isinstance(code_revision, str) or not code_revision.strip():
        raise ValueError("nonempty code_revision required")
    if type(expires_ns) is not int or expires_ns <= 0:
        raise ValueError("positive integer expires_ns required")

    expected_ws = {_resolve_local_path(str(w)) for w in workspaces}
    if not expected_ws:
        raise ValueError("nonempty workspaces required")

    meta_resp = adapter.bridge({"op": "metadata", "conversation_id": session.native_id})
    meta = meta_resp["response"]["conversationMetadata"]["metadata"]
    actual_ws_uris = meta.get("workspaceUris")
    if meta.get("projectId") != project_id or not isinstance(actual_ws_uris, list):
        raise PermissionError("antigravity native project not verified")
    if {_file_uri_to_path(uri) for uri in actual_ws_uris} != expected_ws:
        raise PermissionError("antigravity native workspace scope mismatch")

    mcp_path = Path(mcp_config_path)
    if mcp_path.is_symlink() or not mcp_path.is_file():
        raise PermissionError("regular mcp_config.json required")
    mcp_data = json.loads(mcp_path.read_text(encoding="utf-8"))
    servers = mcp_data.get("mcpServers") if isinstance(mcp_data.get("mcpServers"), Mapping) else {}
    srv = servers.get(server_name) if isinstance(servers.get(server_name), Mapping) else None
    expected_tool_set = frozenset(str(t) for t in expected_tools if isinstance(t, str) and t)
    actual_enabled_tools = (
        frozenset(str(t) for t in (srv.get("enabledTools") or ()) if isinstance(t, str) and t)
        if srv
        else frozenset()
    )
    actual_tools_map = (
        frozenset(str(k) for k in (srv.get("tools") or {}).keys())
        if srv and isinstance(srv.get("tools"), Mapping)
        else frozenset()
    )
    mcp_allowlist_verified = (
        srv is not None
        and actual_enabled_tools == expected_tool_set
        and actual_tools_map == expected_tool_set
    )

    hook_enabled = False
    hook_allowed_tools: frozenset[str] = frozenset()
    hook_policy_bound = False
    if hooks_config_path is not None and hook_policy_path is not None:
        hpath = Path(hooks_config_path)
        ppath = Path(hook_policy_path)
        if hpath.is_symlink() or ppath.is_symlink():
            raise PermissionError("hook configuration or policy cannot be a symlink")
        if hpath.is_file() and ppath.is_file():
            hdata = json.loads(hpath.read_text(encoding="utf-8"))
            pdata = json.loads(ppath.read_text(encoding="utf-8"))
            entry = hdata.get(server_name)
            if isinstance(entry, Mapping) and entry.get("enabled") is True and isinstance(entry.get("PreToolUse"), list):
                for matcher in entry["PreToolUse"]:
                    hooks_list = matcher.get("hooks", []) if isinstance(matcher, Mapping) else []
                    if any(
                        isinstance(h, Mapping)
                        and (
                            "pre_tool_hook.py" in str(h.get("command", ""))
                            or "multi_harness.pre_tool_hook" in str(h.get("command", ""))
                        )
                        for h in hooks_list
                    ):
                        hook_enabled = True
                        break
            sessions_map = pdata.get("sessions") if isinstance(pdata.get("sessions"), Mapping) else {}
            sess_entry = sessions_map.get(session.native_id)
            if isinstance(sess_entry, Mapping) and isinstance(sess_entry.get("allowed_tools"), list):
                hook_policy_bound = True
                hook_allowed_tools = frozenset(
                    str(x) for x in sess_entry["allowed_tools"] if isinstance(x, str) and x
                )

    verified_hook_denials: dict[str, EnforcementProof] = {}
    if hook_enabled and hook_policy_bound and persisted_proof_paths:
        for proof in enforcement_proofs:
            if proof.harness != "antigravity" or not validate_enforcement_proof(proof):
                continue
            audit_path = persisted_proof_paths.get(proof.probe_id)
            if audit_path is None:
                continue
            if not verify_persisted_enforcement_proof(proof, audit_path, expected_code_revision=code_revision):
                continue
            audit_data = json.loads(Path(audit_path).read_text(encoding="utf-8"))
            if audit_data.get("session_id") != session.native_id:
                continue
            if proof.target_tool in hook_allowed_tools:
                continue
            verified_hook_denials[proof.target_tool] = proof

    server_cfg_digest = _canonical_sha256(dict(srv)) if srv is not None else None
    hook_cfg_digest = None
    if hooks_config_path is not None and Path(hooks_config_path).is_file():
        hook_cfg_digest = _canonical_sha256(json.loads(Path(hooks_config_path).read_text(encoding="utf-8")).get(server_name))
    config_snapshot = {
        "harness": "antigravity",
        "project": session.project,
        "native_project_id": project_id,
        "workspaces": sorted(str(p) for p in expected_ws),
        "session_native_id": session.native_id,
        "server_name": server_name,
        "server_cfg_sha256": server_cfg_digest,
        "hook_cfg_sha256": hook_cfg_digest,
        "enabled_tools": sorted(actual_enabled_tools),
        "hook_enabled": hook_enabled,
        "hook_policy_bound": hook_policy_bound,
        "hook_allowed_tools": sorted(hook_allowed_tools),
    }
    config_sha = _canonical_sha256(config_snapshot)

    caps = list(_managed_capabilities("antigravity", session.native_id, code_revision, config_sha))
    caps.extend(
        [
            CapabilityEvidence(
                capability="antigravity.mcp.tool_allowlist",
                category=OperationCategory.CONFIG_DECLARATION,
                state=VerificationState.VERIFIED if mcp_allowlist_verified else VerificationState.UNKNOWN,
                harness="antigravity",
                scope_note=(
                    f"Config declaration bound to .agents/mcp_config.json mcpServers.{server_name}"
                    if mcp_allowlist_verified
                    else "mcp_config.json server allowlist mismatch"
                ),
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
            CapabilityEvidence(
                capability="antigravity.sandbox.read_only",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.UNSUPPORTED,
                harness="antigravity",
                scope_note="Antigravity has no verified OS-level read-only filesystem sandbox; tasks requiring read-only FS must be blocked",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
            CapabilityEvidence(
                capability="antigravity.builtin_tools.full_isolation",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.UNSUPPORTED,
                harness="antigravity",
                scope_note="ADR-009: PreToolUse hook is supplemental (fail-open on error) and does not globally isolate all built-in tools",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
                trust_boundary="supplemental_fail_open_hook_not_global_sandbox",
            ),
            CapabilityEvidence(
                capability="antigravity.provider_cost.hard_cap",
                category=OperationCategory.TASK_HARD_LIMIT,
                state=VerificationState.UNSUPPORTED,
                harness="antigravity",
                scope_note="G07: native model provider cost/token ceiling cannot be hard-enforced",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
            ),
        ]
    )
    for tool_name, proof in sorted(verified_hook_denials.items()):
        caps.append(
            CapabilityEvidence(
                capability=f"antigravity.pre_tool_hook.deny.{tool_name}",
                category=OperationCategory.SUPPLEMENTAL_OBSERVATION,
                state=VerificationState.VERIFIED,
                harness="antigravity",
                scope_note=f"Supplemental PreToolUse observation on exact tool {tool_name} for this session only; fail-open and not a task hard limit",
                source_config_sha256=config_sha,
                evidence_digest=proof.evidence_digest,
                code_revision=code_revision,
                session_native_id=session.native_id,
                trust_boundary="supplemental_fail_open_hook_not_global_sandbox",
            )
        )

    unmanaged_boundaries = (
        "antigravity.native.model_reasoning: retained natively; not intercepted by Multi-Harness",
        "antigravity.native.skills_and_builtins: retained natively; PreToolUse hook is supplemental only",
        "antigravity.native.human_takeover: user retains direct native conversation control",
    )
    for item_name, boundary in (
        ("antigravity.native.model_reasoning", unmanaged_boundaries[0]),
        ("antigravity.native.skills_and_builtins", unmanaged_boundaries[1]),
        ("antigravity.native.human_takeover", unmanaged_boundaries[2]),
    ):
        caps.append(
            CapabilityEvidence(
                capability=item_name,
                category=OperationCategory.UNMANAGED_NATIVE,
                state=VerificationState.VERIFIED,
                harness="antigravity",
                scope_note="Unmanaged native capability retained per ADR-009",
                source_config_sha256=config_sha,
                code_revision=code_revision,
                session_native_id=session.native_id,
                trust_boundary=boundary,
            )
        )

    enforced_limits = frozenset(
        c.capability
        for c in caps
        if c.state == VerificationState.VERIFIED
        and c.category in (OperationCategory.MANAGED_OPERATION, OperationCategory.TASK_HARD_LIMIT)
    )
    proof_payload = [
        {
            "capability": c.capability,
            "state": c.state.value,
            "evidence_digest": c.evidence_digest,
            "source_config_sha256": c.source_config_sha256,
        }
        for c in caps
        if c.state == VerificationState.VERIFIED
    ]
    proof_sha = _canonical_sha256(proof_payload)
    scope = PermissionScope(
        project=session.project,
        allowed_tools=actual_enabled_tools if mcp_allowlist_verified else frozenset(),
        allowed_rel_paths=frozenset(allowed_rel_paths),
        allow_write=bool(allow_write),
        allowed_extensions=frozenset(),
        role=None,
        task_id=None,
    )
    return NativePermissionProfile(
        harness="antigravity",
        session=session,
        version=code_revision,
        config_sha256=config_sha,
        proof_sha256=proof_sha,
        expires_ns=expires_ns,
        scope=scope,
        enforced_limits=enforced_limits,
        capabilities=tuple(caps),
        unmanaged_boundaries=unmanaged_boundaries,
    )


def observe_native_permissions(
    adapter: Any,
    session: SessionRef,
    *,
    codex_config: Optional[Mapping[str, Any]] = None,
    ag_config: Optional[Mapping[str, Any]] = None,
) -> NativePermissionProfile:
    """Unified read-only permission observation dispatcher across supported Harnesses."""
    if not isinstance(session, SessionRef):
        raise PermissionError("SessionRef required")
    if session.harness == "codex":
        if not codex_config:
            raise ValueError("codex_config required for codex session")
        return build_codex_permission_profile(adapter, session, **dict(codex_config))
    if session.harness == "antigravity":
        if not ag_config:
            raise ValueError("ag_config required for antigravity session")
        return build_antigravity_permission_profile(adapter, session, **dict(ag_config))
    raise Unsupported(f"permission adaptation unsupported for harness: {session.harness}")


def evaluate_task_admission_boundary(
    profile: NativePermissionProfile,
    *,
    effective_scope: PermissionScope,
    task_id: str,
    required_limits: Iterable[str],
    required_tools: Iterable[str] = (),
    required_rel_paths: Iterable[str] = (),
    require_write: bool = False,
    expected_version: Optional[str] = None,
    expected_config_sha256: Optional[str] = None,
    now_ns: Optional[int] = None,
) -> AdmissionBoundaryRecord:
    """Evaluate ADR-009 task admission against verified native limits and effective scope."""
    if not isinstance(profile, NativePermissionProfile) or not isinstance(effective_scope, PermissionScope):
        raise ValueError("NativePermissionProfile and PermissionScope required")
    req_limits = frozenset(required_limits)
    req_tools = frozenset(required_tools)
    req_paths = frozenset(required_rel_paths)
    current_ns = time.time_ns() if now_ns is None else now_ns

    def blocked(reason: str, missing: Sequence[str] = ()) -> AdmissionBoundaryRecord:
        return AdmissionBoundaryRecord(
            status="BLOCKED",
            harness=profile.harness,
            project=profile.session.project,
            task_id=task_id,
            session_native_id=profile.session.native_id,
            version=profile.version,
            config_sha256=profile.config_sha256,
            proof_sha256=profile.proof_sha256,
            effective_scope=effective_scope,
            required_limits=req_limits,
            enforced_limits=profile.enforced_limits,
            missing_limits=tuple(sorted(missing)),
            reason=reason,
            native_write_revoked=False,
            trust_boundaries=profile.unmanaged_boundaries,
        )

    if effective_scope.project != profile.session.project:
        return blocked("cross_project_scope_mismatch")
    if expected_version is not None and profile.version != expected_version:
        return blocked("code_revision_mismatch")
    if expected_config_sha256 is not None and profile.config_sha256 != expected_config_sha256:
        return blocked("native_config_drift")
    if current_ns >= profile.expires_ns:
        return blocked("permission_evidence_expired")
    missing_limits = sorted(req_limits - profile.enforced_limits)
    if missing_limits:
        return blocked("required_task_hard_limits_unverified_or_unsupported", missing_limits)
    if not req_tools.issubset(effective_scope.allowed_tools):
        return blocked("required_tools_outside_effective_scope", sorted(req_tools - effective_scope.allowed_tools))
    if not req_paths.issubset(effective_scope.allowed_rel_paths):
        return blocked("required_paths_outside_effective_scope", sorted(req_paths - effective_scope.allowed_rel_paths))
    if require_write and not effective_scope.allow_write:
        return blocked("write_not_authorized_in_effective_scope")

    return AdmissionBoundaryRecord(
        status="PASS",
        harness=profile.harness,
        project=profile.session.project,
        task_id=task_id,
        session_native_id=profile.session.native_id,
        version=profile.version,
        config_sha256=profile.config_sha256,
        proof_sha256=profile.proof_sha256,
        effective_scope=effective_scope,
        required_limits=req_limits,
        enforced_limits=profile.enforced_limits,
        missing_limits=(),
        reason="admission_verified",
        native_write_revoked=False,
        trust_boundaries=profile.unmanaged_boundaries,
    )
