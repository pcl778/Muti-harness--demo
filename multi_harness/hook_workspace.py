"""Prepare a fresh Antigravity test workspace; never modify global configuration.

The caller must explicitly add the generated workspace to a dedicated native
Antigravity project. This helper does not claim that project binding exists.
"""
from __future__ import annotations

import json
from pathlib import Path
import shlex
import shutil
import sys


def prepare(workspace: Path, python: str = sys.executable) -> Path:
    workspace = workspace.expanduser().absolute()
    if workspace.exists() or workspace.is_symlink():
        raise FileExistsError("workspace must be a fresh directory")
    if not workspace.parent.is_dir():
        raise ValueError("parent directory must already exist")
    # Avoid implicit activation in existing projects or nested workspace trees.
    for p in (workspace.parent, *workspace.parent.parents):
        if (p / ".git").exists() or (p / ".agents").exists():
            raise ValueError("workspace must not be nested in an existing project")
    workspace.mkdir(mode=0o700)
    scope = workspace.resolve(strict=True)
    config = scope / ".agents"
    config.mkdir(mode=0o700)
    events = config / "mh-events"
    events.mkdir(mode=0o700)
    observer = config / "mh_stop_observer.py"
    shutil.copyfile(Path(__file__).with_name("stop_hook.py"), observer)
    command = shlex.join([python, str(observer), str(scope), str(events)])
    hooks = {"multi-harness-p2-isolated-observer": {
        "enabled": True, "Stop": [{"type": "command", "command": command, "timeout": 5}]}}
    with (config / "hooks.json").open("x", encoding="utf-8") as f:
        json.dump(hooks, f, indent=2)
    (scope / "README.md").write_text(
        "# Multi-Harness P2 isolated probe\n\n"
        "Add only this directory to a dedicated native Antigravity project. "
        "Do not copy this hook to global settings or an existing project. "
        "A recorded Stop event is evidence, not proof of successful task completion.\n",
        encoding="utf-8")
    return scope


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python -m multi_harness.hook_workspace NEW_WORKSPACE")
    print(prepare(Path(sys.argv[1])))
