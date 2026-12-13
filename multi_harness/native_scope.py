"""Read-only native identity and workspace validation for trusted attachment.

These checks do not replace OS isolation, native permissions, or a durable
lease. No automatic thread resume or new turn is performed here.
"""
from __future__ import annotations

from pathlib import Path
from urllib.parse import unquote, urlsplit
import uuid
from typing import Iterable

from .adapter import CodexAdapter, SessionRef
from .antigravity import AntigravityAdapter


def _native_id(value: str) -> str:
    return str(uuid.UUID(value))


def _workspace(value: str) -> Path:
    p=Path(value)
    if not p.is_absolute():
        raise PermissionError("native workspace is not absolute")
    return p.resolve(strict=True)


def _file_uri(uri: str) -> Path:
    parsed=urlsplit(uri)
    if (parsed.scheme!="file" or parsed.netloc not in ("","localhost")
            or parsed.query or parsed.fragment):
        raise PermissionError("native workspace URI is not a local file URI")
    return _workspace(unquote(parsed.path))


def attach_codex(adapter: CodexAdapter, native_id: str) -> SessionRef:
    """Verify persistent thread identity and exact configured workspace."""
    cid=_native_id(native_id)
    thread=adapter.rpc("thread/read",{"threadId":cid,"includeTurns":False})["thread"]
    if thread.get("id")!=cid or thread.get("ephemeral") is not False:
        raise PermissionError("native thread identity or persistence not verified")
    if adapter.native_project_id is not None and thread.get("projectId") != adapter.native_project_id:
        raise PermissionError("native project mismatch")
    if _workspace(thread.get("cwd",""))!=_workspace(adapter.cwd):
        raise PermissionError("native thread workspace mismatch")
    return adapter.register(cid)


def attach_antigravity(adapter: AntigravityAdapter, native_id: str, *,
                       project_id: str, workspaces: Iterable[Path]) -> SessionRef:
    """Require the exact native project and local workspace set, not a subset."""
    cid=_native_id(native_id)
    if not project_id:
        raise ValueError("explicit native project ID required")
    expected={_workspace(str(p)) for p in workspaces}
    if not expected:
        raise ValueError("explicit nonempty workspace scope required")
    response=adapter.bridge({"op":"metadata","conversation_id":cid})
    data=response["response"]["conversationMetadata"]["metadata"]
    actual=data.get("workspaceUris")
    if data.get("projectId")!=project_id or not isinstance(actual,list):
        raise PermissionError("native project not verified")
    if {_file_uri(uri) for uri in actual}!=expected:
        raise PermissionError("native workspace scope mismatch")
    return adapter.register(cid)
