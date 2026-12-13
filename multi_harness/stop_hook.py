"""Antigravity Stop hook observer prototype, not installed by default.

Never injects messages or requests continuation. A Stop observation is not
sufficient on its own to prove a managed turn has completed; the control
plane must correlate its request, transcript, and native state.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sys
import time
import uuid
from typing import Optional


def observation(payload: dict, workspace: Path) -> Optional[dict]:
    """Filter exact workspace and retain only necessary metadata."""
    if not isinstance(payload, dict) or payload.get("hookEventName") != "Stop":
        return None
    paths = payload.get("workspacePaths")
    if not isinstance(paths, list) or not paths or not all(isinstance(p,str) for p in paths):
        return None
    expected = workspace.resolve(strict=True)
    if not any(Path(p).is_absolute() and Path(p).resolve() == expected for p in paths):
        return None
    try:
        cid = str(uuid.UUID(payload["conversationId"]))
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    # Reject subagent Stop records when root identity is available.
    root = payload.get("rootConversationId")
    if root and root != cid:
        return None
    idle = payload.get("fullyIdle")
    reason = payload.get("terminationReason")
    execution = payload.get("executionNum")
    if type(idle) is not bool or not isinstance(reason,str) or len(reason)>100:
        return None
    if type(execution) is not int or execution < 0:
        return None
    last_input = payload.get("lastUserInput")
    # Do not store raw prompt, transcript path, model or error text.
    fingerprint = (hashlib.sha256(last_input.encode("utf-8")).hexdigest()
                   if isinstance(last_input,str) else None)
    return {"event_id":uuid.uuid4().hex, "session_id":cid,
            "execution_num":execution, "fully_idle":idle,
            "termination_reason":reason,
            "continuation_active":payload.get("continuationActive") is True,
            "input_sha256":fingerprint, "observed_ns":time.time_ns()}


def persist(event: dict, directory: Path) -> None:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("invalid event directory")
    # Unique event files, not a shared append log.
    name = event["event_id"]
    if str(uuid.UUID(hex=name)).replace("-","") != name:
        raise ValueError("invalid event ID")
    tmp = directory / (name+".tmp")
    dest = directory / (name+".json")
    with os.fdopen(os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as f:
        json.dump(event,f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,dest)


def main() -> int:
    # Explicit isolated workspace and output directory, never global by default.
    try:
        if len(sys.argv)!=3:
            raise ValueError("workspace and event directory required")
        raw=sys.stdin.buffer.read(2*1024*1024+1)
        if len(raw)>2*1024*1024:
            raise ValueError("hook payload exceeds limit")
        event=observation(json.loads(raw),Path(sys.argv[1]))
        if event is not None:
            persist(event,Path(sys.argv[2]))
    except Exception:
        # An observer failure must not force another agent execution.
        # The control plane will detect absent evidence and remain unknown.
        print("P2 Stop observer could not record evidence",file=sys.stderr)
    print(json.dumps({"decision":"stop"}))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
