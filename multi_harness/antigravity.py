"""Reuse the local native Sidecar; never write native conversation logs."""
from __future__ import annotations

import json
import os
from pathlib import Path
import time
from typing import Callable, Tuple
import uuid

from .adapter import (Creation, Message, Outcome, Receipt, RpcRejected,
                      ScopedAdapter, SessionRef, _prompt, _receipt)


class FileBridge:
    def __init__(self, root: Path, timeout: float = 50.0):
        self.root = root.resolve(strict=True)
        self.timeout = timeout
        for part in ("inbox", "processing", "results"):
            d = self.root / part
            if not d.is_dir() or d.is_symlink():
                raise ValueError("invalid bridge directory")

    def __call__(self, request: dict) -> dict:
        # One UUID and one atomic publication, no automatic retry.
        name = uuid.uuid4().hex
        inbox = self.root / "inbox"
        tmp = inbox / (name + ".tmp")
        dest = inbox / (name + ".json")
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            json.dump(request, f, ensure_ascii=False)
        os.replace(tmp, dest)
        result = self.root / "results" / dest.name
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            if result.is_file():
                if result.is_symlink():
                    raise RuntimeError("invalid result path")
                data = json.loads(result.read_text())
                if data.get("status") == "rejected":
                    raise RpcRejected("bridge validation rejected")
                if data.get("status") != "completed" or data.get("exit_code") != 0:
                    raise RuntimeError("native outcome not confirmed")
                return data["result"]
            time.sleep(0.05)
        # Leave request/results for reconciliation by control plane.
        raise TimeoutError("bridge response unknown")


class AntigravityAdapter(ScopedAdapter):
    harness = "antigravity"

    def __init__(self, runner: str, project: str, brain: Path,
                 bridge: Callable[[dict], dict]):
        super().__init__(runner, project)
        self.brain = brain.resolve(strict=True)
        self.bridge = bridge

    def create(self, project: str, prompt: str, *, title: str = "") -> Creation:
        self._check_create(project, prompt)
        if len(title) > 120:
            raise ValueError("title too long")
        rid = uuid.uuid4().hex
        try:
            data = self.bridge({"op": "create", "title": title or "Multi-Harness",
                                "prompt": prompt})
            # Response shape must be verified against installed agentapi version.
            cid = data.get("conversation_id") or data.get("conversationId")
            if not cid:
                raise ValueError("native ID not recognized; reconcile before retry")
            ref = self.register(cid)
            return Creation(ref, Receipt(rid, Outcome.ACCEPTED))
        except RpcRejected:
            return Creation(None, Receipt(rid, Outcome.REJECTED))
        except Exception as exc:
            return Creation(None, Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__))

    def send(self, session: SessionRef, prompt: str) -> Receipt:
        self._check(session)
        _prompt(prompt)
        return _receipt(lambda: self.bridge({"op": "send",
            "conversation_id": session.native_id, "prompt": prompt}), lambda _: None)

    def history(self, session: SessionRef) -> Tuple[Message, ...]:
        self._check(session)
        path = (self.brain / session.native_id / ".system_generated" /
                "logs" / "transcript.jsonl").resolve(strict=True)
        if self.brain not in path.parents or not path.is_file():
            raise PermissionError("transcript outside scoped root")
        # v0 full read; incremental cursor/rotation handled in P3.
        with path.open("rb") as f:
            data = f.read(8 * 1024 * 1024 + 1)
        if len(data) > 8 * 1024 * 1024:
            raise RuntimeError("transcript exceeds v0 read bound")
        lines = data.splitlines(keepends=True)
        messages = []
        for idx, line in enumerate(lines):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except ValueError:
                if idx == len(lines) - 1 and not line.endswith(b"\n"):
                    break  # possible concurrent partial append; read again later
                raise
            role = {"USER_INPUT": "user", "PLANNER_RESPONSE": "assistant"}.get(row.get("type"))
            content = row.get("content")
            if role and isinstance(content, str):
                messages.append(Message(role, content,
                    str(row.get("step_index", idx)), str(row.get("status", "unknown"))))
        return tuple(messages)

    def status(self, session: SessionRef) -> str:
        self._check(session)
        self.bridge({"op": "metadata", "conversation_id": session.native_id})
        # Metadata completion mapping has not been verified.
        return "unknown"
