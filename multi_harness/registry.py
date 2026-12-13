"""P2 adapter extension dispatch; deliberately not a full P4 policy engine.

Trusted control-plane code registers adapters and verifies native ownership
before binding sessions. A worker must not receive this administrative API.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
import threading
from typing import Any, Mapping, Protocol

from .adapter import SessionRef, Unsupported


class ExtensionAdapter(Protocol):
    def capabilities(self) -> Mapping[str, str]: ...
    def extension(self, name: str, **kwargs: Any) -> Any: ...


@dataclass(frozen=True)
class Scope:
    harness: str
    runner: str
    project: str

    @classmethod
    def of(cls, session: SessionRef) -> Scope:
        return cls(session.harness, session.runner, session.project)


class ExtensionBudget:
    """In-memory counter for contract tests; persistent accounting is P4."""

    def __init__(self, max_calls: int):
        if type(max_calls) is not int or max_calls < 0:
            raise ValueError("nonnegative integer extension budget required")
        self._remaining = max_calls
        self._lock = threading.Lock()

    def reserve(self) -> None:
        with self._lock:
            if self._remaining <= 0:
                raise PermissionError("extension call budget exhausted")
            self._remaining -= 1

    @property
    def remaining(self) -> int:
        with self._lock:
            return self._remaining


class AdapterRegistry:
    def __init__(self):
        self._adapters = {}
        self._sessions = set()
        self._lock = threading.RLock()

    def install(self, scope: Scope, adapter: ExtensionAdapter) -> None:
        """Trusted registration only; no dynamic code loading."""
        if not all((scope.harness, scope.runner, scope.project)):
            raise ValueError("complete scope required")
        with self._lock:
            if scope in self._adapters:
                raise ValueError("adapter already installed for scope")
            self._adapters[scope] = adapter

    def bind(self, session: SessionRef) -> None:
        """Caller has already verified native session identity and scope."""
        with self._lock:
            if Scope.of(session) not in self._adapters:
                raise PermissionError("adapter scope is not registered")
            self._sessions.add(session)

    def resolve(self, session: SessionRef) -> ExtensionAdapter:
        with self._lock:
            if session not in self._sessions:
                raise PermissionError("native session not bound")
            return self._adapters[Scope.of(session)]

    def invoke_extension(self, session: SessionRef, name: str, *,
                         allowed: frozenset[str], budget: ExtensionBudget,
                         arguments: Mapping[str, Any]) -> Any:
        """Check identity, namespace, allowlist, capability, then budget.

        Budget is consumed once a native call is attempted, including unknown
        results. No automatic retry. Arguments remain subject to the adapter's
        native permission and validation rules.
        """
        adapter = self.resolve(session)
        if not re.fullmatch(r"[a-z][a-z0-9_-]*\.[a-z][a-z0-9_.-]*", name):
            raise Unsupported("invalid extension namespace")
        if name not in allowed or not name.startswith(session.harness+"."):
            raise PermissionError("extension outside granted namespace")
        if adapter.capabilities().get(name) != "verified":
            raise Unsupported("extension capability unverified or unsupported")
        if "session" in arguments or "name" in arguments:
            raise ValueError("reserved argument")
        budget.reserve()
        return adapter.extension(name, session=session, **dict(arguments))
