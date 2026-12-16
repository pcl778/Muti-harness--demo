"""Temporary project-only MCP registration for a single bounded run."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
import uuid

from .adapter import SessionRef
from .artifact_mailbox import EXTRA, expose, hook_config
from .coordinated_mailbox import binding, mailbox_tools
from .native_runtime import LOCAL, PROJECT, ROOT, TOOLS, check, read, record
from .runtime import HostLock

CONFIG = ROOT / ".agents/mcp_config.json"
WORKERS = ("codex", "antigravity")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def directory(run_id):
    run = LOCAL / ("long-" + uuid.UUID(str(run_id)).hex)
    check(run.resolve() == run and Path.cwd() == ROOT, "dedicated workspace required")
    if run.exists():
        check(run.is_dir() and not any(p.is_symlink() or (not p.is_dir() and p.stat().st_nlink != 1)
                                       for p in run.iterdir()), "unsafe run files")
    return run


def server_name(run):
    return "mh_long_" + run.name[-10:]


def launch(run):
    tools = read(run/"policy.json")["tools"]
    return {"command":str(LOCAL/"mcp-venv/bin/python"), "cwd":str(ROOT),
            "args":["-m","multi_harness.general_mailbox","serve",run.name[5:]],
            "enabledTools":tools,
            "tools":{t:{"eager":True,"background":"off"} for t in tools}}


def policy(run, goal, target, messages, seconds, artifact=False):
    check(target in WORKERS and type(goal) is str and goal.strip() and
          len(goal.encode()) <= 4096, "invalid engineering goal")
    check(type(messages) is int and 0 <= messages <= 2 and type(seconds) is int
          and 1 <= seconds <= 300, "budget outside authorized ceiling")
    check(type(artifact) is bool and (not artifact or (target == "codex" and messages == 2)),
          "artifact verification requires explicit owner and return route")
    return dict(**({"artifact":True} if artifact else {}),run=run.name, project=PROJECT, root=str(ROOT), workers=list(WORKERS),
                goal=goal, target=target, messages=messages, seconds=seconds,
                max_turns=3+messages, parallel=1, delegates=0, retries=0,
                observe=110, lease=150, tools=list(TOOLS+EXTRA if artifact else TOOLS), server=server_name(run),
                model="native-default", codex_effort="low", cost_limit=None)


def validate(run, approval):
    path = run/"policy.json"
    check(digest(path.read_bytes()) == approval, "authorization digest mismatch")
    data = read(path)
    check(data == policy(run, data["goal"], data["target"], data["messages"], data["seconds"],data.get("artifact",False)),
          "unauthorized policy")
    return data


def replace_config(expected, content, path=None):
    path = path or CONFIG
    check(path.resolve() == path and path.stat().st_nlink == 1, "unsafe MCP config")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
        try:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
            check(path.read_bytes() == expected, "project config changed; preserve concurrent edit")
            os.replace(temp, path)
            check(path.read_bytes() == content, "config verification failed")
        finally:
            temp.unlink(missing_ok=True)


def config_lock():
    anchor = LOCAL/"long-project-config"
    anchor.touch(mode=0o600, exist_ok=True)
    check(anchor.resolve() == anchor and anchor.is_file(), "unsafe config lock")
    return HostLock(anchor)


def stage(run, spec):
    check(CONFIG.resolve(strict=True) == CONFIG, "unsafe MCP config path")
    run.mkdir(mode=0o700)
    record(run/"policy.json", spec)
    approval = digest((run/"policy.json").read_bytes())
    validate(run, approval)
    with config_lock():
        original = CONFIG.read_bytes()
        config = json.loads(original)
        check(not any(k.startswith("mh_long_") for k in config["mcpServers"]),
              "another temporary mailbox is registered")
        config["mcpServers"][server_name(run)] = launch(run)
        updated = (json.dumps(config, ensure_ascii=False, indent=2)+"\n").encode()
        backup = run/"project-backup.json"
        with backup.open("xb") as f:
            f.write(original)
            f.flush()
            os.fsync(f.fileno())
        check(backup.read_bytes() == original, "backup verification failed")
        changes = {}
        if spec.get("artifact"):
            hooks = CONFIG.with_name("hooks.json")
            check(hooks.resolve(strict=True) == hooks, "unsafe hooks config")
            old = hooks.read_bytes()
            new = hook_config(run,server_name(run),old)
            with (run/"hooks-backup.json").open("xb") as f:
                f.write(old)
                f.flush()
                os.fsync(f.fileno())
            check((run/"hooks-backup.json").read_bytes() == old, "hooks backup failed")
            changes = dict(hooks_before=digest(old),hooks_after=digest(new))
        record(run/"install.json", dict(before=digest(original), after=digest(updated),
               approval=approval, request=uuid.uuid4().hex, at=time.time_ns(),**changes))
        if changes:
            replace_config(old,new,hooks)
        try:
            replace_config(original, updated)
        except BaseException:
            if changes:
                replace_config(new,old,hooks)
            raise
    return approval


def installed(run):
    intent = read(run/"install.json")
    check(not (run/"restored.json").exists() and CONFIG.resolve() == CONFIG and
          digest(CONFIG.read_bytes()) == intent["after"] and
          read(CONFIG)["mcpServers"][server_name(run)] == launch(run), "wrong project config")
    if "hooks_after" in intent:
        check(digest(CONFIG.with_name("hooks.json").read_bytes()) == intent["hooks_after"],
              "unexpected hooks config")
    return validate(run, intent["approval"])


def restore(run):
    with config_lock():
        intent = read(run/"install.json")
        original = (run/"project-backup.json").read_bytes()
        check(digest(original) == intent["before"], "backup changed")
        if "hooks_before" in intent:
            hooks = CONFIG.with_name("hooks.json")
            prior = (run/"hooks-backup.json").read_bytes()
            check(digest(prior) == intent["hooks_before"],"wrong hooks backup")
            active = hooks.read_bytes()
            if active != prior:
                check(digest(active) == intent["hooks_after"],"hooks changed; preserve edits")
                replace_config(active,prior,hooks)
        current = CONFIG.read_bytes()
        if current != original:
            check(digest(current) == intent["after"], "config changed; refusing to overwrite")
            record(run/("restore-"+uuid.uuid4().hex+".json"), {"at":time.time_ns()})
            replace_config(current, original)
        if not (run/"restored.json").exists():
            record(run/"restored.json", {"at":time.time_ns(),"digest":digest(original)})


def resolve(run,worker="antigravity"):
    check(worker in WORKERS, "invalid worker")
    installed(run)
    started = read(run/"started.json")
    check(time.time_ns() < started["end_ns"] and not (run/"closed.json").exists(),
          "mailbox outside run window")
    spec = read(run/(worker+".json"))
    check(spec["database"] == str(run/"runtime.sqlite") and
          spec["project"] == PROJECT and spec["worker"] == spec["harness"] == worker
          and spec["runner"] == "local" and spec["native_id"] ==
          read(run/("accepted-"+worker+".json"))["session"]["native_id"], "invalid binding")
    db, p, session = binding(run/(worker+".json"))
    check(session == SessionRef(worker,"local",PROJECT,spec["native_id"]) and
          p.worker == worker and db == run/"runtime.sqlite", "changed binding")
    return db,p,session


def serve(run,worker):
    spec = installed(run)
    def bound():
        return resolve(run,worker)
    def discovered():
        record(run/("discovery-"+worker+"-"+uuid.uuid4().hex+".json"),dict(at=time.time_ns()))
    server = mailbox_tools(bound,on_list=discovered)
    if spec.get("artifact"):
        expose(server,run,bound)
    record(run/("loader-"+uuid.uuid4().hex+".json"),
           dict(pid=os.getpid(), parent=os.getppid(), at=time.time_ns()))
    server.run(transport="stdio")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=("stage","serve","restore"))
    parser.add_argument("id",type=uuid.UUID)
    parser.add_argument("--goal")
    parser.add_argument("--artifact",action="store_true")
    parser.add_argument("--worker",choices=WORKERS,default="antigravity")
    parser.add_argument("--target",choices=WORKERS)
    parser.add_argument("--messages",type=int)
    parser.add_argument("--seconds",type=int)
    args = parser.parse_args()
    os.umask(0o077)
    run = directory(args.id)
    if args.action == "serve":
        serve(run,args.worker)
    elif args.action == "stage":
        print(stage(run,policy(run,args.goal,args.target,args.messages,args.seconds,args.artifact)))
    else:
        with HostLock(run/"policy.json"):
            restore(run)


if __name__ == "__main__":
    main()
