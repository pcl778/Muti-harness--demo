"""Project registration is stable. Only a bounded host grant enables routing."""
import argparse
from contextlib import closing
from dataclasses import asdict
import plistlib
import json
import os
from pathlib import Path
import time
import tomllib
import uuid

from .adapter import SessionRef
from .admission import Admission, Evidence, Plan, Task, encode, fingerprint
from .coordinated_mailbox import binding
from .coordination import Coordination
from .message_store import Principal
from .permission_boundary import PermissionScope
from .registry import AdapterRegistry, Scope
from .runtime import signal_mailbox
from .team_workspace import TeamWorkspace
from .general_mailbox import CONFIG, WORKERS, config_lock, digest, replace_config
from .native_runtime import LOCAL, PROJECT, ROOT, TOOLS, check, read, record

SERVER = "mh_team"
HOME = LOCAL/"team-channel"
CODEX = ROOT/".codex/config.toml"


def launch(worker):
    check(worker in WORKERS, "invalid native client")
    return {"command": str(LOCAL/"mcp-venv/bin/python"), "cwd": str(ROOT),
            "args": ["-m", "multi_harness.project_mailbox", "serve", worker]}


def channel_tools(worker):
    check(worker in WORKERS, "invalid channel worker")
    return TOOLS + (("read_artifact",) if worker == "antigravity" else
                    ("claim_artifact", "write_artifact", "read_artifact"))


def settings(worker):
    tools = channel_tools(worker)
    if worker == "antigravity":
        return dict(launch(worker), enabledTools=list(tools),
                    tools={t: {"eager": True, "background": "off"} for t in tools})
    return dict(launch(worker), enabled_tools=list(tools), default_tools_approval_mode="prompt")


def check_home():
    check(Path.cwd() == ROOT and HOME.resolve() == HOME and HOME.is_dir(),
          "dedicated project channel required")


def configured():
    check_home()
    for path in (CONFIG, CODEX):
        check(path.resolve(strict=True) == path and path.stat().st_nlink == 1, "unsafe project config")
    check(read(CONFIG)["mcpServers"].get(SERVER) == settings("antigravity") and
          tomllib.loads(CODEX.read_text())["mcp_servers"].get(SERVER) == settings("codex"),
          "channel configuration mismatch")
    return {p.name: digest(p.read_bytes()) for p in (CONFIG, CODEX)}


def install():
    check(HOME.resolve() == HOME and Path.cwd() == ROOT, "wrong project")
    HOME.mkdir(exist_ok=True, mode=0o700)
    with config_lock():
        ag, cod = CONFIG.read_bytes(), CODEX.read_bytes()
        data = json.loads(ag)
        if SERVER in data["mcpServers"] or SERVER in tomllib.loads(cod.decode()).get("mcp_servers", {}):
            return configured()
        data["mcpServers"][SERVER] = settings("antigravity")
        new_ag = (json.dumps(data, ensure_ascii=False, indent=2)+"\n").encode()
        block = "\n[mcp_servers."+SERVER+"]\n"+"".join(
            k+" = "+json.dumps(v, ensure_ascii=False)+"\n" for k,v in settings("codex").items())
        new_cod = cod + block.encode()
        tomllib.loads(new_cod.decode())
        backup = HOME/time.strftime("backup-%Y%m%d-%H%M%S")
        backup.mkdir(mode=0o700)
        for path, content in ((CONFIG,ag), (CODEX,cod)):
            check(path.resolve(strict=True) == path and path.stat().st_nlink == 1, "unsafe config")
            dest = backup/path.name
            with dest.open("xb") as out:
                out.write(content)
                out.flush()
                os.fsync(out.fileno())
            check(dest.read_bytes() == content, "invalid backup")
        record(backup/"request.json", dict(request=uuid.uuid4().hex, at=time.time_ns(),
               before=[digest(ag), digest(cod)], after=[digest(new_ag),digest(new_cod)]))
        replace_config(ag, new_ag, CONFIG)
        try:
            replace_config(cod, new_cod, CODEX)
            return configured()
        except BaseException:
            if CODEX.read_bytes() == new_cod:
                replace_config(new_cod, cod, CODEX)
            replace_config(new_ag, ag, CONFIG)
            raise


def resolve(worker):
    config = configured()
    pointer = HOME/"active.json"
    check(pointer.is_file() and not pointer.is_symlink(), "no active authorization")
    grant = read(pointer)
    run = HOME/uuid.UUID(grant["run"]).hex
    check(run.resolve(strict=True) == run and not (run/"closed.json").exists() and
          all(not p.is_symlink() and (p.is_fifo() if p.name == "runtime.sqlite.wake"
                  else p.is_dir() if p.name == ".runtime.objects"
                  else p.is_file() and p.stat().st_nlink == 1) for p in run.iterdir()), "unsafe or closed grant")
    raw = (run/"started.json").read_bytes()
    check(digest(raw) == grant["digest"], "changed authorization")
    start = json.loads(raw)
    check(start["config"] == config and start["project"] == PROJECT and
          start["run"] == run.name and start["at"] <= time.time_ns() < start["end_ns"]
          <= start["at"] + 300*10**9 and worker in WORKERS, "invalid or expired grant")
    db, principal, session = binding(run/(worker+".json"))
    check(db == run/"runtime.sqlite" and principal.project == PROJECT and
          principal.worker == session.harness == worker and session.runner == "local" and
          session.native_id == read(run/("accepted-"+worker+".json"))["session"]["native_id"],
          "wrong channel session")
    return db, principal, session, start, grant


def loader_digest():
    return digest(encode({p.name:digest(p.read_bytes())
                          for p in (ROOT/"multi_harness").glob("*.py")}).encode())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("install","serve","status"))
    parser.add_argument("worker", nargs="?", choices=WORKERS)
    args = parser.parse_args()
    os.umask(0o077)
    if args.action == "install":
        print(install())
    elif args.action == "status":
        print(configured())
    else:
        from .scheduling.p4_channel import p4_loader_digest
        check_home()
        check(args.worker in WORKERS, "missing worker")
        record(HOME/("loader-"+uuid.uuid4().hex+".json"), dict(worker=args.worker,
               at=time.time_ns(),pid=os.getpid(),parent=os.getppid(),source=loader_digest(),
               p4_source=p4_loader_digest()))
        server(args.worker).run(transport="stdio")


def discussion_instruction(worker):
    action = ("For sender host review review_source independently, then list_workers and send_message "
              "to codex with message_id=review. For sender codex assess feedback and finish, no send."
              if worker == "antigravity" else
              "Assess review independently, list_workers then send_message to antigravity with "
              "message_id=feedback and your proposed resolution.")
    return ("NEXT project engineering review. Use ONLY mh_team. First get_message with page=0. While next_page is nonempty, call get_message "
            "sequentially with that integer page, same message_id and token. Never read files. "
            "Use delivery_token from this notification for ALL calls, including list_workers. "
            "No other tools or file changes. Write in Chinese, under 350 characters. No retries. " + action)


def channel_evidence(run, start, session):
    worker = session.harness
    config = configured()
    check(config == start["config"] and time.time_ns() < start["end_ns"]
          and not (run/"closed.json").exists(), "expired or changed channel")
    proof = (run/("accepted-"+worker+".json")).read_bytes()
    check(json.loads(proof)["session"] == asdict(session), "wrong receipt")
    if worker == "antigravity":
        with Path("/Applications/Antigravity.app/Contents/Info.plist").open("rb") as f:
            version = plistlib.load(f)["CFBundleShortVersionString"]
    else:
        version = start["codex_version"]
        binary = Path(start["codex_executable"])
        check([binary.stat().st_ino, binary.stat().st_mtime_ns] == start["codex_identity"],
              "Codex binary changed")
    scope = PermissionScope(PROJECT, frozenset(TOOLS), frozenset(), False)
    return Evidence(session, version, digest(encode(config).encode()), digest(proof),
                    start["end_ns"], scope, frozenset())


def discussion(run, start, adapters=None, approval=None):
    """A bounded two-peer review profile on the reusable project channel."""
    registry = AdapterRegistry()
    scope = PermissionScope(PROJECT, frozenset(TOOLS), frozenset(), False)
    sessions = {}
    for worker in WORKERS:
        session = SessionRef(**read(run/("accepted-"+worker+".json"))["session"])
        check(session == SessionRef(worker,"local",PROJECT,session.native_id), "bad channel member")
        sessions[worker] = session
        registry.install(Scope.of(session), adapters[worker] if adapters else session)
        registry.bind(session)
    tasks = []
    with TeamWorkspace(run/"runtime.sqlite") as team:
        for key, worker, parent in (("request","antigravity",None), ("review","codex","request"),
                                    ("feedback","antigravity","review")):
            a = team.active_assignment(PROJECT,key)
            session = sessions[worker]
            check(a.worker == worker and a.native_id == session.native_id, "wrong review appointment")
            tasks.append(Task(a, start["goal"] if parent is None else None,
                              PermissionScope(PROJECT,scope.allowed_tools,frozenset(),False,
                                              role=a.role_id,task_id=key),
                              channel_evidence(run,start,session), kind="root" if not parent else "message",
                              parent=parent, instruction=discussion_instruction(worker)))
    plan = Plan(Principal(PROJECT,"host"),scope,start["end_ns"],1,3,0,2,tuple(tasks))
    def observe(adapter, session):
        if adapters:
            if session.harness == "codex":
                thread = adapter._thread(session, False)
                check(thread["cwd"] == str(ROOT) and thread["ephemeral"] is False, "wrong Codex scope")
                cfg = adapter.rpc("config/read", {"cwd":str(ROOT)})["config"]["mcp_servers"][SERVER]
                check(digest(encode(cfg).encode()) == start["codex_config"], "Codex config drift")
            else:
                from .native_scope import attach_antigravity
                check(attach_antigravity(adapter,session.native_id,project_id=read(
                      LOCAL/"ag-bridge-install.json")["project_id"],workspaces=[ROOT]) == session,
                      "wrong Antigravity scope")
        return channel_evidence(run,start,session)
    return Admission(plan, fingerprint(plan) if approval is None else approval, registry, observe)


def review_pages(packet):
    # Stay below native transcript truncation even after escaping the MCP response.
    text = packet.decode()
    pages = []
    offset = 0
    while offset < len(text):
        low, high = 1,min(2400,len(text)-offset)
        while low < high:
            mid = (low+high+1)//2
            if len(json.dumps(text[offset:offset+mid])) <= 2400:
                low = mid
            else:
                high = mid-1
        pages.append(text[offset:offset+low])
        offset += low
    check(0 < len(pages) <= 96,"review packet outside page budget")
    return pages


def _p4_grant():
    pointer = HOME / "active.json"
    if not pointer.is_file() or pointer.is_symlink():
        return None
    grant = read(pointer)
    if grant.get("mode") == "p4":
        return grant
    return None


def server(worker):
    from mcp.server.fastmcp import FastMCP
    from pydantic import StrictInt
    api = FastMCP("Multi-Harness Project Channel")

    def connection():
        db,p,s,start,grant = resolve(worker)
        admission = discussion(db.parent,start,approval=grant["plan"])
        return Coordination(db, admission=admission),p,s,start

    @api.tool()
    def list_workers(delivery_token: str) -> list[str]:
        """Discover peers during this delivery only."""
        grant = _p4_grant()
        if grant is not None:
            from .scheduling.p4_channel import tool_list_workers
            return tool_list_workers(worker, delivery_token, grant=grant, configured_fn=configured)
        c,p,s,_ = connection()
        with closing(c), c._checked("discovery","discover"):
            source,_ = c._active_delivery(p,s,delivery_token)
            c._authorize(p.project,source["message_id"],"discover")
            return list(c.discover(p,s))

    @api.tool()
    def get_message(message_id: str, delivery_token: str, page: StrictInt = 0) -> dict[str,str]:
        """Read current message. Follow next_page in order using the same ticket."""
        grant = _p4_grant()
        if grant is not None:
            from .scheduling.p4_channel import tool_get_message
            return tool_get_message(worker, message_id, delivery_token, page=page, grant=grant, configured_fn=configured)
        c,p,s,start = connection()
        with closing(c), c._checked(message_id,"page"):
            check(type(page) is int and page >= 0,"invalid page")
            result = c.read_from_active(p,s,delivery_token,message_id)
            if message_id == "request" and worker == "antigravity":
                packet = (c.store.path.parent/"review.json").read_bytes()
                check(digest(packet) == start["packet"], "source packet changed")
                pages = review_pages(packet)
                expected = c._one("SELECT count(*) FROM review_pages WHERE request_id=?",
                                  delivery_token)[0]
                check(page == expected and page < len(pages),"wrong review page")
                result["review_source"] = pages[page]
                result["next_page"] = str(page+1) if page+1 < len(pages) else ""
                if page:
                    result["body"] = ""
                c.db.execute("INSERT INTO review_pages VALUES (?,?,?,?)",
                             (delivery_token,page,len(pages),digest(pages[page].encode())))
            else:
                check(page == 0,"unexpected page")
            check(len(json.dumps(result,ensure_ascii=False).encode()) <= 3400,
                  "response exceeds native output budget")
            return result

    @api.tool()
    def send_message(recipient: str, message_id: str, body: str, delivery_token: str) -> dict[str,str]:
        """Send a reply on the approved route using the assigned message ID."""
        grant = _p4_grant()
        if grant is not None:
            from .scheduling.p4_channel import tool_send_message
            return tool_send_message(worker, recipient, message_id, body, delivery_token, grant=grant, configured_fn=configured)
        c,p,s,_ = connection()
        def verify_reply(source):
            if source["message_id"] == "request":
                check(c._one("SELECT 1 FROM review_pages WHERE request_id=? AND page=total-1",
                             delivery_token),"review packet incomplete")
            check(len(json.dumps(body,ensure_ascii=False).encode()) <= 2700, "reply too long")
        with closing(c):
            c.send_from_active(p,s,delivery_token,message_id,recipient,body,before_send=verify_reply)
            signal_mailbox(c.store.path)
            return {"message_id":message_id,"state":c.store.get(p,message_id).state}

    def artifact(operation, token, **params):
        from .scheduling.p4_channel import tool_artifact
        grant = _p4_grant()
        check(grant is not None, "no active P4 artifact grant")
        return tool_artifact(worker, operation, token, grant=grant, configured_fn=configured,
                             channel_home=HOME, **params)

    if worker == "codex":
        @api.tool()
        def claim_artifact(delivery_token: str) -> dict:
            """Claim the one preassigned module for this build. No path arguments."""
            return artifact("claim_artifact", delivery_token)

        @api.tool()
        def write_artifact(delivery_token: str, expected_version: StrictInt, content: str) -> dict:
            """Write the approved module once at the version returned by claim_artifact."""
            return artifact("write_artifact", delivery_token, expected_version=expected_version, content=content)

    @api.tool()
    def read_artifact(delivery_token: str) -> dict:
        """Read only the pinned module revision for this review or downstream task."""
        return artifact("read_artifact", delivery_token)

    return api


if __name__ == "__main__":
    main()
