"""Reuse the local native Sidecar; never write native conversation logs."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Callable, Tuple
import uuid

from .adapter import (Creation, Message, Outcome, Receipt, RpcRejected,
                      ScopedAdapter, SessionRef, _prompt, _receipt, _request_id)


class TranscriptGap(RuntimeError):
    """A cursor can no longer be safely resumed; reconcile explicitly."""


@dataclass(frozen=True)
class TranscriptCursor:
    session: SessionRef
    device: int
    inode: int
    offset: int
    anchor: str


def _anchor(f, offset: int) -> str:
    f.seek(max(0, offset - 128))
    return hashlib.sha256(f.read(min(128, offset))).hexdigest()


class FileBridge:
    def __init__(self, root: Path, timeout: float = 50.0):
        self.root = root.resolve(strict=True)
        self.timeout = timeout
        for part in ("inbox", "processing", "results"):
            d = self.root / part
            if not d.is_dir() or d.is_symlink():
                raise ValueError("invalid bridge directory")

    def _intent_dir(self) -> Path:
        p = self.root / "client_intents"
        p.mkdir(mode=0o700, exist_ok=True)
        if p.is_symlink() or not p.is_dir():
            raise ValueError("invalid intent directory")
        return p

    def reconcile(self, request_id: str):
        """Read-only lookup. None means unresolved, not permission to retry."""
        rid = _request_id(request_id)
        if not (self._intent_dir() / (rid + ".json")).is_file():
            raise KeyError("unknown bridge request")
        result = self.root / "results" / (rid + ".json")
        if not result.is_file():
            return None
        if result.is_symlink():
            raise RuntimeError("invalid result path")
        data = json.loads(result.read_text())
        if data.get("status") == "rejected":
            raise RpcRejected("bridge validation rejected")
        if data.get("status") != "completed" or data.get("exit_code") != 0:
            raise RuntimeError("native outcome not confirmed")
        return data["result"]

    def __call__(self, request: dict) -> dict:
        # Preserve the control-plane request ID as the actual Sidecar filename.
        request = dict(request)
        rid = _request_id(request.pop("request_id", None))
        body = json.dumps(request, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(body).hexdigest()
        intents = self._intent_dir()
        intent = intents / (rid + ".json")
        tmp = intents / (uuid.uuid4().hex + ".tmp")
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            json.dump({"sha256": digest}, f)
            f.flush()
            os.fsync(f.fileno())
        try:
            try:
                os.link(tmp, intent)
                first = True
            except FileExistsError:
                first = False
        finally:
            tmp.unlink()
        if intent.is_symlink() or json.loads(intent.read_text()).get("sha256") != digest:
            raise ValueError("request ID already bound to different payload")
        name = rid + ".json"
        if first:
            # If any pre-existing native evidence exists, never overwrite it.
            if any((self.root / x / name).exists() for x in ("inbox", "processing", "results")):
                raise RuntimeError("request collision; reconcile before retry")
            inbox = self.root / "inbox"
            staged = inbox / (rid + ".tmp")
            with os.fdopen(os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            os.replace(staged, inbox / name)
        # A replay observes the existing request only. Crash before publication
        # remains unknown; no automatic re-publication or claim deletion.
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            result = self.reconcile(rid)
            if result is not None:
                return result
            time.sleep(0.05)
        raise TimeoutError("bridge response unknown")


class AntigravityAdapter(ScopedAdapter):
    harness = "antigravity"

    def __init__(self, runner: str, project: str, brain: Path,
                 bridge: Callable[[dict], dict]):
        super().__init__(runner, project)
        self.brain = brain.resolve(strict=True)
        self.bridge = bridge

    def create(self, project: str, prompt: str, *, title: str = "", request_id=None) -> Creation:
        self._check_create(project, prompt)
        if len(title) > 120:
            raise ValueError("title too long")
        rid = _request_id(request_id)
        try:
            data = self.bridge({"op": "create", "title": title or "Multi-Harness",
                                "prompt": prompt, "request_id": rid})
            # Observed on the installed Sidecar: response.newConversation.conversationId.
            nested = data.get("response", {}).get("newConversation", {})
            cid = nested.get("conversationId") or data.get("conversation_id") or data.get("conversationId")
            if not cid:
                raise ValueError("native ID not recognized; reconcile before retry")
            ref = self.register(cid)
            return Creation(ref, Receipt(rid, Outcome.ACCEPTED))
        except RpcRejected:
            return Creation(None, Receipt(rid, Outcome.REJECTED))
        except Exception as exc:
            return Creation(None, Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__))

    def send(self, session: SessionRef, prompt: str, *, request_id=None) -> Receipt:
        self._check(session)
        _prompt(prompt)
        rid = _request_id(request_id)
        return _receipt(lambda: self.bridge({"op": "send",
            "conversation_id": session.native_id, "prompt": prompt,
            "request_id": rid}), lambda _: None, rid)

    def _transcript(self, session: SessionRef) -> Path:
        self._check(session)
        path = (self.brain / session.native_id / ".system_generated" /
                "logs" / "transcript.jsonl").resolve(strict=True)
        if self.brain not in path.parents or not path.is_file():
            raise PermissionError("transcript outside scoped root")
        return path

    def read_page(self, session: SessionRef, cursor=None, max_bytes: int = 1024 * 1024):
        """Read complete JSONL records, with an identity/offset/anchor fence.

        Cursor persistence belongs to P3. Never silently restart on rotation.
        """
        if not 1024 <= max_bytes <= 8 * 1024 * 1024:
            raise ValueError("invalid page bound")
        path = self._transcript(session)
        with path.open("rb") as f:
            st = os.fstat(f.fileno())
            offset = 0
            if cursor is not None:
                if cursor.session != session or (cursor.device, cursor.inode) != (st.st_dev, st.st_ino):
                    raise TranscriptGap("transcript identity changed")
                offset = cursor.offset
                if offset < 0 or offset > st.st_size or _anchor(f, offset) != cursor.anchor:
                    raise TranscriptGap("transcript truncated or changed")
            f.seek(offset)
            messages = []
            pos = offset
            while pos-offset < max_bytes:
                remaining = max_bytes - (pos-offset)
                line = f.readline(remaining+1)
                if not line:
                    break
                if len(line) > remaining:
                    if pos == offset:
                        raise TranscriptGap("single record exceeds page bound")
                    break
                if not line.endswith(b"\n"):
                    # A writer may still be appending a partial JSON record.
                    break
                if line.strip():
                    row = json.loads(line)
                    role = {"USER_INPUT": "user", "PLANNER_RESPONSE": "assistant"}.get(row.get("type"))
                    content = row.get("content")
                    if role and isinstance(content, str):
                        messages.append(Message(role, content,
                            str(row.get("step_index", pos)), str(row.get("status", "unknown"))))
                pos += len(line)
            anchor = _anchor(f, pos)
            now = os.fstat(f.fileno())
            current = path.stat()
            if now.st_size < pos or (current.st_dev, current.st_ino) != (st.st_dev, st.st_ino):
                raise TranscriptGap("transcript changed during read")
            return TranscriptCursor(session, st.st_dev, st.st_ino, pos, anchor), tuple(messages)

    def history(self, session: SessionRef) -> Tuple[Message, ...]:
        # Compatibility helper with explicit memory bound; long sessions use read_page().
        cursor = None
        messages = []
        for _ in range(64):
            next_cursor, batch = self.read_page(session, cursor)
            messages.extend(batch)
            if next_cursor.offset == (cursor.offset if cursor else 0):
                return tuple(messages)
            cursor = next_cursor
            if cursor.offset > 8 * 1024 * 1024:
                raise RuntimeError("history exceeds compatibility bound; use read_page")
        raise RuntimeError("history page bound reached; use read_page")

    def status(self, session: SessionRef) -> str:
        self._check(session)
        self.bridge({"op": "metadata", "conversation_id": session.native_id})
        # Metadata completion mapping has not been verified.
        return "unknown"
