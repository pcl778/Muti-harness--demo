"""Explicit, single-use engineering review on the persistent project channel."""
from contextlib import closing
from dataclasses import asdict, replace
import os
from pathlib import Path
import subprocess
import time
import uuid

from .admission import encode
from .coordination import Coordination
from .general_runtime import (HOST, ag_adapter, bootstrap_ag, bootstrap_codex, process_start,
                              sources, status)
from .message_store import Principal
from .adapter import SessionRef
from .codex_rpc import StdioRpc
from .native_runtime import (PROJECT, ROOT, TOOLS, antigravity_lane,
                             check, codex_executable, codex_lane, command, read, record)
from .project_mailbox import (HOME, SERVER, WORKERS, channel_evidence, configured, digest, discussion,
                              discussion_instruction, launch, loader_digest)
from .runtime import HostLock, Runtime
from .team_workspace import RoleSpec, TeamWorkspace


def loader_ready():
    expected = launch("antigravity")
    for file in HOME.glob("loader-*.json"):
        loader = read(file)
        if loader["worker"] != "antigravity":
            continue
        pid, parent = loader["pid"], loader["parent"]
        if type(pid) is not int or type(parent) is not int or min(pid,parent) <= 0:
            continue
        proc = subprocess.run(["ps","-ww","-p",str(pid),"-o","ppid=,command="],
                              capture_output=True,text=True,timeout=3).stdout.strip().split(None,1)
        owner = subprocess.run(["ps","-p",str(parent),"-o","comm="],
                               capture_output=True,text=True,timeout=3).stdout.strip()
        if (proc == [str(parent)," ".join([expected["command"]]+expected["args"])]
                and Path(owner).name == "language_server" and "Antigravity.app" in Path(owner).parts
                and loader.get("source") == loader_digest()):
            return True
    return False


def cold_start_ready():
    adapter,_ = ag_adapter()
    ready = adapter.bridge.root/"ready.json"
    state = read(ready)
    if not all(state.get(key) is True for key in ("ready","agentapi_available",
               "native_address_present","native_project_present")):
        return False
    if ready.stat().st_mtime_ns <= (ROOT/".agents/mcp_config.json").stat().st_mtime_ns:
        return False
    for path in HOME.glob("loader-*.json"):
        loader = read(path)
        if loader["worker"] == "antigravity" and (process_start(loader["pid"]) or
                                                  process_start(loader["parent"])):
            return False
    return True


def prepare(goal):
    check(type(goal) is str and goal.strip() and len(encode(goal).encode()) <= 690,"invalid review")
    config = configured()
    run = HOME/uuid.uuid4().hex
    run.mkdir(mode=0o700)
    files = ("admission.py","coordination.py","runtime.py","project_mailbox.py","team_review.py",
             "general_runtime.py")
    packet = {k:(ROOT/"multi_harness"/k).read_text() for k in files}
    packet["test_admission.py"] = (ROOT/"tests/test_admission.py").read_text()
    record(run/"review.json",packet)
    from .project_mailbox import review_pages
    review_pages((run/"review.json").read_bytes())
    record(run/"request.json",dict(run=run.name,project=PROJECT,goal=goal,config=config,
           files=sources(),packet=digest((run/"review.json").read_bytes()),parallel=1,
           seconds=300,turns=5,messages=2,retries=0,delegates=0,tools=list(TOOLS)))
    return run, digest((run/"request.json").read_bytes())


def register(run, sessions):
    db = run/"runtime.sqlite"
    with closing(Coordination(db)) as c, TeamWorkspace(db) as team:
        c.configure(PROJECT,parallel=1,budget=3,delegates=0,hops=2)
        c.register(HOST,SessionRef("operator","local",PROJECT,run.name),peers=["antigravity"])
        team.sm.register_project(PROJECT,ROOT)
        team.define_role(RoleSpec(PROJECT,"reviewer","Independent engineering review",
                                  frozenset(TOOLS),frozenset(),False,True))
        for w,s in sessions.items():
            p = Principal(PROJECT,w)
            check(w in WORKERS and s == SessionRef(w,"local",PROJECT,str(uuid.UUID(s.native_id)))
                  and asdict(s) == read(run/("accepted-"+w+".json"))["session"], "session mismatch")
            c.register(p,s,peers=[other for other in WORKERS if other != w])
            team.sm.register_member(p,s)
            record(run/(w+".json"),dict(database=str(db),worker=w,**asdict(s)))
        for key,w in (("request","antigravity"),("review","codex"),("feedback","antigravity")):
            team.assign_role(project=PROJECT,task_id=key,role_id="reviewer",
                             target=Principal(PROJECT,w),target_session=sessions[w])
        c.db.execute("CREATE TABLE review_pages(request_id TEXT, page INTEGER, total INTEGER, "
                     "sha256 TEXT, PRIMARY KEY(request_id,page))")
        c.db.execute("CREATE TRIGGER review_read_first BEFORE INSERT ON messages "
                     "WHEN NEW.sender!='host' AND NOT EXISTS (SELECT 1 FROM coord_tasks t "
                     "JOIN coord_mailbox_events e ON e.request_id=t.request_id "
                     "WHERE t.worker=NEW.sender AND t.phase IN ('busy','submitting') "
                     "AND e.operation='read' AND e.source_task=t.message_id) "
                     "BEGIN SELECT RAISE(ABORT,'missing read'); END")


def native_profile(adapter, session, start):
    from .permission_boundary import observe_native_permissions
    common = dict(server_name=SERVER, expected_tools=TOOLS, expires_ns=start["end_ns"],
                  code_revision=start["files"]["permission_boundary.py"])
    if session.harness == "codex":
        profile = observe_native_permissions(adapter,session,codex_config=common)
    else:
        profile = observe_native_permissions(adapter,session,ag_config=dict(
            common,project_id=read(ROOT/".local/ag-bridge-install.json")["project_id"],
            workspaces=[ROOT],mcp_config_path=ROOT/".agents/mcp_config.json"))
    proof = profile.to_admission_evidence()
    check(proof.session == session and proof.scope.allowed_tools == frozenset(TOOLS)
          and not proof.scope.allow_write and proof.expires_ns > time.time_ns(),
          "missing current managed channel permissions")
    return proof


def bind_profiles(run, start, lanes):
    adapters = {lane.principal.worker:lane.guard.adapter for lane in lanes}
    policy = discussion(run,start,adapters)
    pinned = {lane.guard.session:native_profile(lane.guard.adapter,lane.guard.session,start)
              for lane in lanes}
    record(run/"profiles.json",{s.harness:dict(version=e.version,config=e.config_sha256,
           proof=e.proof_sha256,expires_ns=e.expires_ns,tools=sorted(e.scope.allowed_tools),
           enforced=[]) for s,e in pinned.items()})
    def current(adapter,session):
        check(native_profile(adapter,session,start) == pinned[session], "native profile drift")
        if session.harness == "codex":
            cfg = adapter.rpc("config/read", {"cwd":str(ROOT)})["config"]["mcp_servers"][SERVER]
            check(digest(encode(cfg).encode()) == start["codex_config"], "Codex config drift")
        return channel_evidence(run,start,session)
    policy.check_live = current
    policy.observe = lambda adapter,session: channel_evidence(run,start,session)
    return policy


def execute(run, start, rpc, lock, end):
    db = run/"runtime.sqlite"
    with closing(Coordination(db)) as c:
        ag = antigravity_lane(run,c,server=SERVER,instruction=discussion_instruction("antigravity"),
                              launch_args=launch("antigravity")["args"])
        cod = codex_lane(run,rpc,c,server=SERVER,instruction=discussion_instruction("codex"),
                         launch_args=launch("codex")["args"])
    policy = bind_profiles(run,start,(ag,cod))
    with closing(Coordination(db,admission=policy)) as c:
        policy.install(c)
        check(policy.submit_ready(c) == ("request",), "wrong review root")
        record(HOME/"active.json",dict(run=run.name,digest=digest((run/"started.json").read_bytes()),
                                      plan=policy.approval))
        def guarded(lane):
            def prepare_turn(lease):
                check(time.monotonic() < end and configured() == start["config"] and
                      sources() == start["files"] and loader_ready(), "host drift")
                observe = lane.prepare(lease)
                record(run/("dispatch-"+lease.request_id+".json"),dict(
                    request=lease.request_id,session=asdict(lane.guard.session),task=lease.task,
                    at=time.time_ns(),until=lease.until_ns))
                def verify(l,r):
                    terminal = observe(l,r)
                    if terminal:
                        events = c_events(l)
                        check([event["operation"] for event in events] ==
                              (["read"] if l.task == "feedback" else ["read","send"]),
                              "missing required mailbox exchange")
                    return terminal
                return verify
            return replace(lane,prepare=prepare_turn)
        def c_events(lease):
            with closing(Coordination(db)) as ledger:
                return [dict(row) for row in ledger.db.execute(
                    "SELECT operation FROM coord_mailbox_events WHERE request_id=? ORDER BY rowid",
                    (lease.request_id,))]
        rt = Runtime(db,(guarded(ag),guarded(cod)),admission=policy,parallel=1,
                     poll_seconds=.3,lease_seconds=150,task_seconds=110)
        try:
            check(rt.run(max_seconds=end-time.monotonic(),held_lock=lock,drain=True) == 3,
                  "incomplete discussion")
            return status(c.db)
        except BaseException:
            c.restart(PROJECT,prior_executor_fenced=True)
            raise


def run_review(run, approval):
    check(run == HOME/uuid.UUID(run.name).hex and run.resolve(strict=True) == run,
          "wrong project run")
    with HostLock(HOME):
        check(not (HOME/"active.json").exists() and not (run/"started.json").exists()
              and not (run/"superseded.json").exists(),
              "unresolved or consumed grant")
        raw = (run/"request.json").read_bytes()
        check(digest(raw) == approval, "operator approval mismatch")
        import json
        request = json.loads(raw)
        check(request["turns"] == 5 and request["seconds"] == 300 and request["parallel"] == 1
              and request["delegates"] == request["retries"] == 0 and request["messages"] == 2
              and request["tools"] == list(TOOLS), "unsupported review budget")
        check(request["run"] == run.name and request["project"] == PROJECT and
              request["config"] == configured() and request["files"] == sources() and
              request["packet"] == digest((run/"review.json").read_bytes()), "request drift")
        cold = not loader_ready()
        if cold:
            check(request.get("cold_initialization") is True and cold_start_ready(),
                  "fresh project bridge required for budgeted initialization")
        exe = Path(codex_executable())
        cmd = command(run,server=SERVER,launch_args=launch("codex")["args"])
        with StdioRpc(cmd,str(ROOT),experimental_api=True,timeout=20) as rpc:
            cfg = rpc("config/read",{"cwd":str(ROOT)})["config"]["mcp_servers"][SERVER]
            check(all(cfg[k] == v for k,v in launch("codex").items()) and
                  set(cfg["enabled_tools"]) == set(TOOLS) and cfg["tools"] == {k:{"approval_mode":"approve"} for k in TOOLS}
                  and cfg["default_tools_approval_mode"] == "prompt" and
                  any(x["name"] == SERVER and set(x["tools"]) == set(TOOLS)
                      for x in rpc("mcpServerStatus/list",{})["data"]), "Codex MCP unavailable")
            version = subprocess.check_output([str(exe),"--version"],text=True,timeout=5).strip()
            now = time.time_ns()
            end = time.monotonic()+300
            start = dict(request,approval=approval,cold=cold,at=now,end_ns=now+300*10**9,pid=os.getpid(),
                         process_start=process_start(os.getpid()),codex_version=version,
                         codex_executable=str(exe),codex_identity=[exe.stat().st_ino,exe.stat().st_mtime_ns],
                         codex_config=digest(encode(cfg).encode()))
            record(run/"started.json",start)
            result = {"state":"BLOCKED"}
            try:
                ag = bootstrap_ag(run,end)
                until = min(end,time.monotonic()+20)
                while not loader_ready() and time.monotonic() < until:
                    time.sleep(.5)
                check(loader_ready() and configured() == start["config"] and sources() == start["files"],
                      "Antigravity MCP unavailable or changed")
                record(run/"loader-verified.json",dict(at=time.time_ns(),source=loader_digest()))
                cod = bootstrap_codex(run,end)
                db = run/"runtime.sqlite"
                db.touch(mode=0o600,exist_ok=False)
                with HostLock(db) as lock:
                    register(run,{"codex":cod,"antigravity":ag})
                    summary = execute(run,start,rpc,lock,end)
                    result = dict(summary,state="drained")
                    return result
            finally:
                record(run/"closed.json",dict(result,at=time.time_ns(),files=sources()))
                pointer = HOME/"active.json"
                if pointer.exists() and read(pointer)["run"] == run.name:
                    os.rename(pointer,run/"spent.json")


def verify_grant(run,db):
    start,spent,closed = (read(run/(name+".json")) for name in ("started","spent","closed"))
    request = read(run/"request.json")
    check(run.resolve(strict=True) == HOME/uuid.UUID(run.name).hex and
          spent["run"] == start["run"] == run.name and
          digest((run/"started.json").read_bytes()) == spent["digest"] and
          digest((run/"request.json").read_bytes()) == start["approval"] and
          all(start[k] == v for k,v in request.items()) and
          start["files"] == closed["files"] and start["project"] == PROJECT and
          start["end_ns"]-start["at"] == 300*10**9 and
          start["packet"] == digest((run/"review.json").read_bytes()), "unverified review grant")
    check(db.execute("SELECT digest FROM managed_plan WHERE project=?",(PROJECT,)).fetchone()[0]
          == spent["plan"] and [r[0] for r in db.execute(
              "SELECT message_id FROM coord_tasks ORDER BY rowid")] == ["request","review","feedback"],
          "wrong project plan")
    from .project_mailbox import review_pages
    pages = review_pages((run/"review.json").read_bytes())
    rows = list(db.execute("SELECT p.page,p.total,p.sha256 FROM review_pages p JOIN coord_tasks t "
                           "USING(request_id) WHERE t.message_id='request' ORDER BY page"))
    check([tuple(r) for r in rows] == [(i,len(pages),digest(page.encode()))
                                       for i,page in enumerate(pages)], "incomplete native source reads")
    for op in ("enqueue","intent","deliver","read"):
        rows = db.execute("SELECT task,at_ns,binding FROM managed_audit WHERE operation=? "
                          "AND decision='ALLOW' ORDER BY rowid",(op,)).fetchall()
        expected = ["request"]*(len(pages) if op == "read" else 1)+["review","feedback"]
        check([r[0] for r in rows] == expected and
              all(start["at"] <= r[1] < start["end_ns"] and spent["plan"] in r[2] for r in rows),
              "unverified admission evidence")
    return dict(start,run="request",target="antigravity",server=SERVER)


def main():
    import argparse
    import json
    import sqlite3
    from .general_runtime import audit, fenced
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=("prepare","run","status","audit","freeze"))
    parser.add_argument("--id",type=uuid.UUID)
    parser.add_argument("--goal")
    parser.add_argument("--approval")
    parser.add_argument("--approve-channel-tools",action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    if args.action == "prepare":
        run, approval = prepare(args.goal)
        print(json.dumps(dict(run=run.name,approval=approval)))
        return
    if args.id is None:
        parser.error("--id required")
    run = HOME/args.id.hex
    check(run.resolve(strict=True) == run and Path.cwd() == ROOT, "wrong review workspace")
    if args.action == "run":
        check(args.approve_channel_tools, "explicit three-tool approval required")
        print(json.dumps(run_review(run,args.approval)))
        return
    db = run/"runtime.sqlite"
    if args.action == "freeze":
        with HostLock(HOME):
            started = read(run/"started.json")
            check(fenced(started), "former operator still active")
            if not (run/"closed.json").exists():
                if db.exists():
                    with HostLock(db), closing(Coordination(db)) as c:
                        c.restart(PROJECT,prior_executor_fenced=True)
                record(run/"closed.json",dict(state="BLOCKED",at=time.time_ns(),files=sources()))
            pointer = HOME/"active.json"
            if pointer.exists() and read(pointer)["run"] == run.name:
                check(not (run/"spent.json").exists(),"conflicting prior grant")
                os.rename(pointer,run/"spent.json")
    if not db.exists() and args.action != "audit":
        print("BLOCKED" if (run/"started.json").exists() else "NOT_RUN")
        return
    check(db.resolve(strict=True) == db and db.stat().st_nlink == 1,"unsafe review ledger")
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as ledger:
        ledger.row_factory = sqlite3.Row
        if args.action != "audit":
            print(json.dumps(status(ledger)))
            return
        with StdioRpc([codex_executable(),"app-server"],str(ROOT),experimental_api=True,timeout=20) as rpc:
            native = read(run/"accepted-codex.json")["session"]["native_id"]
            thread = rpc("thread/read",{"threadId":native,"includeTurns":True})["thread"]
            audit(run,ledger,thread)


if __name__ == "__main__":
    main()
