"""P2 v0: common session contract; no scheduling or persistent dedup yet."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Mapping, Optional, Protocol, Tuple
import uuid


class Outcome(str, Enum):
    ACCEPTED = "accepted"  # Native submission receipt; NOT completion.
    REJECTED = "rejected"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class SessionRef:
    harness: str
    runner: str
    project: str
    native_id: str


@dataclass(frozen=True)
class Receipt:
    request_id: str
    outcome: Outcome
    native_turn_id: Optional[str] = None
    reason: str = ""


@dataclass(frozen=True)
class Creation:
    session: Optional[SessionRef]
    receipt: Receipt


@dataclass(frozen=True)
class Message:
    role: str
    text: str
    native_id: str
    status: str


class Unsupported(RuntimeError):
    pass


class RpcRejected(RuntimeError):
    """Explicit native validation rejection, not a transport timeout."""


class Adapter(Protocol):
    def create(self, project: str, prompt: str, *, title: str = "", request_id: Optional[str] = None) -> Creation: ...
    def send(self, session: SessionRef, prompt: str, *, request_id: Optional[str] = None) -> Receipt: ...
    def history(self, session: SessionRef) -> Tuple[Message, ...]: ...
    def status(self, session: SessionRef) -> str: ...
    def capabilities(self) -> Mapping[str, str]: ...


class ScopedAdapter:
    """Registration boundary, not an OS sandbox; persistent policy belongs to P3/P4."""

    harness = ""

    def __init__(self, runner: str, project: str):
        if not runner or not project:
            raise ValueError("runner and project required")
        self.runner, self.project = runner, project
        self._registered = set()

    def register(self, native_id: str) -> SessionRef:
        """Trusted control-plane use only; caller verifies native ownership."""
        canonical = str(uuid.UUID(native_id))
        ref = SessionRef(self.harness, self.runner, self.project, canonical)
        self._registered.add(ref)
        return ref

    def _check(self, ref: SessionRef) -> None:
        if ref not in self._registered:
            raise PermissionError("session not registered in adapter scope")

    def _check_create(self, project: str, prompt: str) -> None:
        if project != self.project:
            raise PermissionError("project outside adapter scope")
        _prompt(prompt)

    def capabilities(self) -> Mapping[str, str]:
        return {"create": "candidate", "send": "candidate", "history": "candidate",
                "status": "candidate", "cancel": "unknown",
                "model_control": "unknown", "human_takeover": "unknown"}

    def extension(self, name: str, **kwargs: Any) -> Any:
        raise Unsupported(name)


def _prompt(text: str) -> None:
    if not isinstance(text, str) or not 1 <= len(text) <= 10000:
        raise ValueError("prompt length must be 1..10000 characters")


def _request_id(value: Optional[str] = None) -> str:
    if value is None:
        return uuid.uuid4().hex
    if not isinstance(value, str) or len(value) != 32 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("request ID must be 32 lowercase hex characters")
    return value


def _receipt(call: Callable[[], Any], extract: Callable[[Any], Optional[str]], request_id: Optional[str] = None) -> Receipt:
    rid = _request_id(request_id)
    try:
        value = call()
        turn_id = extract(value)
        return Receipt(rid, Outcome.ACCEPTED, turn_id)
    except RpcRejected:
        return Receipt(rid, Outcome.REJECTED, reason="explicit native rejection")
    except Exception as exc:
        # Never replay a possibly accepted native request.
        return Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__)


class CodexAdapter(ScopedAdapter):
    harness = "codex"

    def __init__(self, runner: str, project: str, cwd: str,
                 rpc: Callable[[str, dict], dict], *, native_project_id: Optional[str] = None):
        super().__init__(runner, project)
        if native_project_id is not None and (not isinstance(native_project_id, str) or not native_project_id):
            raise ValueError("native project ID must be a nonempty string")
        self.native_project_id = native_project_id
        self.cwd, self.rpc = cwd, rpc
        self._verified_extensions = set()

    def create(self, project: str, prompt: str, *, title: str = "", request_id: Optional[str] = None) -> Creation:
        self._check_create(project, prompt)
        rid = _request_id(request_id)
        try:
            params = {"cwd": self.cwd, "sandbox": "read-only",
                      "approvalPolicy": "never", "ephemeral": False}
            if self.native_project_id is not None:
                params["projectId"] = self.native_project_id
            thread = self.rpc("thread/start", params)["thread"]
            if self.native_project_id is not None and thread.get("projectId") != self.native_project_id:
                raise RuntimeError("native project association unknown")
            ref = self.register(thread["id"])
        except RpcRejected:
            return Creation(None, Receipt(rid, Outcome.REJECTED))
        except Exception as exc:
            return Creation(None, Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__))
        # Native thread creation and first turn are separate operations.
        try:
            if self.native_project_id is None:
                return Creation(ref, self.send(ref, prompt, request_id=rid))
            # In the verified native protocol, thread/start reports projectId
            # immediately, while thread/read may report null until the first
            # turn is persisted. This exception applies ONLY to the newly
            # created, empty, non-ephemeral thread; never to attach/send.
            empty = self.rpc("thread/read", {"threadId": ref.native_id,
                                            "includeTurns": True})["thread"]
            if (thread.get("cwd") != self.cwd or thread.get("ephemeral") is not False
                    or empty.get("id") != ref.native_id or empty.get("cwd") != self.cwd
                    or empty.get("ephemeral") is not False
                    or empty.get("projectId") not in (None, self.native_project_id)
                    or empty.get("turns") != []):
                raise PermissionError("fresh native thread scope or emptiness not established")
            receipt = _receipt(lambda: self.rpc("turn/start", {
                "threadId": ref.native_id, "input": [{"type": "text", "text": prompt}]}),
                lambda value: value["turn"]["id"], rid)
            return Creation(ref, receipt)
        except Exception as exc:
            return Creation(ref, Receipt(rid, Outcome.UNKNOWN, reason=type(exc).__name__))

    def send(self, session: SessionRef, prompt: str, *, request_id: Optional[str] = None) -> Receipt:
        self._check(session)
        _prompt(prompt)
        if self.native_project_id is not None:
            # Revalidate the current native project before a side effect.
            # This is a read-only fence, not a native transactional lease.
            self._thread(session, False)
        return _receipt(
            lambda: self.rpc("turn/start", {"threadId": session.native_id,
                "input": [{"type": "text", "text": prompt}]}),
            lambda v: v["turn"]["id"], request_id)

    def _thread(self, session: SessionRef, turns: bool) -> dict:
        self._check(session)
        result = self.rpc("thread/read", {"threadId": session.native_id,
                                         "includeTurns": turns})["thread"]
        if result["id"] != session.native_id:
            raise RuntimeError("native session identity mismatch")
        if self.native_project_id is not None and result.get("projectId") != self.native_project_id:
            raise PermissionError("native project mismatch")
        return result

    def history(self, session: SessionRef) -> Tuple[Message, ...]:
        messages = []
        for turn in self._thread(session, True).get("turns", []):
            for item in turn.get("items", []):
                if item.get("type") == "agentMessage":
                    messages.append(Message("assistant", item["text"], item["id"], turn["status"]))
                elif item.get("type") == "userMessage":
                    text = "\n".join(c["text"] for c in item.get("content", [])
                                     if c.get("type") == "text")
                    messages.append(Message("user", text, item["id"], turn["status"]))
        return tuple(messages)

    def status(self, session: SessionRef) -> str:
        return self._thread(session, False).get("status", {}).get("type", "unknown")

    def capabilities(self) -> Mapping[str, str]:
        base = dict(super().capabilities())
        base["codex.model_config"] = ("verified" if "codex.model_config" in
                                      self._verified_extensions else "candidate")
        return base

    def _model_config(self, session: SessionRef) -> dict:
        thread = self._thread(session, False)
        model = thread.get("model")
        provider = thread.get("modelProvider")
        effort = thread.get("reasoningEffort")
        if not isinstance(model, str) or not model or not isinstance(provider, str) or not provider:
            raise Unsupported("native model configuration not available")
        if effort is not None and not isinstance(effort, str):
            raise Unsupported("native reasoning effort shape unverified")
        # These are reported configuration fields, not proof of actual billed
        # model or inference effort.
        return {"model": model, "model_provider": provider, "reasoning_effort": effort}

    def verify_extension(self, name: str, session: SessionRef) -> None:
        """Trusted, read-only runtime capability probe for this adapter instance."""
        if name != "codex.model_config":
            raise Unsupported(name)
        self._model_config(session)
        self._verified_extensions.add(name)

    def extension(self, name: str, **kwargs: Any) -> Any:
        if name not in self._verified_extensions or name != "codex.model_config":
            raise Unsupported(name)
        if set(kwargs) != {"session"}:
            raise ValueError("model_config expects only a bound session")
        return self._model_config(kwargs["session"])
