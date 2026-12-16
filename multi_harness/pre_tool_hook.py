"""Antigravity PreToolUse hook evaluator for session-scoped tool allowlisting.

Follows Antigravity Hooks PreToolUse JSON stdin/stdout protocol:
- Reads JSON payload from stdin.
- Matches exact workspace and UUID conversationId.
- Only enforces allowlists for sessions explicitly bound in policy_path;
  unbound user sessions pass through untouched (decision='allow').
- Writes redacted audit records without raw tool arguments or secrets.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sys
import time
from typing import Optional, Tuple
import uuid


def _extract_tool_name(payload: dict) -> str:
    tc = payload.get("toolCall")
    if isinstance(tc, dict) and isinstance(tc.get("name"), str) and tc["name"]:
        return tc["name"]
    name = payload.get("toolName")
    if isinstance(name, str) and name:
        return name
    return ""


def _extract_args_digest(payload: dict) -> str:
    tc = payload.get("toolCall")
    args = tc.get("args") if isinstance(tc, dict) else None
    raw = json.dumps(args, ensure_ascii=False, sort_keys=True, separators=(",", ":")) if args is not None else "{}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def evaluate_pre_tool(
    payload: dict, *, workspace: Path, policy_path: Path
) -> Tuple[dict, Optional[dict]]:
    """Evaluate a PreToolUse payload against a trusted session-scoped allowlist."""
    if not isinstance(payload, dict) or payload.get("hookEventName") != "PreToolUse":
        return {"decision": "allow"}, None

    paths = payload.get("workspacePaths")
    if not isinstance(paths, list) or not paths or not all(isinstance(p, str) for p in paths):
        return {"decision": "allow"}, None
    expected = workspace.resolve(strict=True)
    matched = False
    for p in paths:
        if not Path(p).is_absolute():
            continue
        try:
            if Path(p).resolve() == expected:
                matched = True
                break
        except OSError:
            continue
    if not matched:
        return {"decision": "allow"}, None

    try:
        cid = str(uuid.UUID(payload["conversationId"]))
    except (KeyError, TypeError, ValueError, AttributeError):
        return {"decision": "allow"}, None

    if policy_path.is_symlink():
        raise PermissionError("PreToolUse policy file cannot be a symlink")
    if not policy_path.is_file():
        return {"decision": "allow"}, None
    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    sessions = policy.get("sessions")
    if not isinstance(sessions, dict) or cid not in sessions:
        return {"decision": "allow"}, None

    entry = sessions[cid]
    if not isinstance(entry, dict) or not isinstance(entry.get("allowed_tools"), list):
        decision = {
            "decision": "deny",
            "reason": "Blocked by Multi-Harness PreToolUse policy: malformed session policy",
        }
        tool_name = _extract_tool_name(payload) or "unknown"
    else:
        allowed = frozenset(str(x) for x in entry["allowed_tools"] if isinstance(x, str) and x)
        tool_name = _extract_tool_name(payload)
        if tool_name and tool_name in allowed:
            decision = {"decision": "allow"}
        else:
            decision = {
                "decision": "deny",
                "reason": f"Blocked by Multi-Harness PreToolUse policy: tool '{tool_name or 'unknown'}' not in session allowlist",
            }

    audit_event = {
        "event_id": uuid.uuid4().hex,
        "session_id": cid,
        "tool_name": tool_name or "unknown",
        "decision": decision["decision"],
        "args_sha256": _extract_args_digest(payload),
        "observed_ns": time.time_ns(),
    }
    return decision, audit_event


def _persist_audit(event: dict, directory: Path) -> None:
    if directory.is_symlink():
        raise ValueError("invalid audit directory")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    name = event["event_id"]
    tmp = directory / (name + ".tmp")
    dest = directory / (name + ".json")
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as f:
        json.dump(event, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, dest)


def main() -> int:
    try:
        if len(sys.argv) != 4:
            raise ValueError("usage: pre_tool_hook WORKSPACE POLICY_JSON AUDIT_DIR")
        raw = sys.stdin.buffer.read(2 * 1024 * 1024 + 1)
        if len(raw) > 2 * 1024 * 1024:
            raise ValueError("hook payload exceeds limit")
        decision, audit_event = evaluate_pre_tool(
            json.loads(raw),
            workspace=Path(sys.argv[1]),
            policy_path=Path(sys.argv[2]),
        )
        if audit_event is not None:
            _persist_audit(audit_event, Path(sys.argv[3]))
        print(json.dumps(decision, ensure_ascii=False))
        return 0
    except Exception:
        print(json.dumps({"decision": "deny", "reason": "PreToolUse policy evaluator error"}))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
