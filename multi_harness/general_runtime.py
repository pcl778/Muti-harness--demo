"""Bounded trusted P3 operator. A drained mailbox is not task acceptance."""
import argparse
from contextlib import closing
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import uuid

from . import artifact_mailbox
from .adapter import CodexAdapter, Outcome, SessionRef, Unsupported
from .ag_completion import PendingTurn, correlated_stop, managed_prompt
from .antigravity import AntigravityAdapter, FileBridge
from .codex_rpc import StdioRpc
from .coordination import Coordination
from .dispatch import notification
from .general_mailbox import (WORKERS, digest, directory, installed, launch, restore, validate)
from .message_store import Message, Principal
from .native_audit import TruncatedBody, ag_calls, codex_calls
from .native_runtime import (LOCAL, ROOT, PROJECT, TOOLS, antigravity_lane, check,
                             codex_executable, codex_lane, command, read, record)
from .native_scope import attach_antigravity, attach_codex
from .registry import AdapterRegistry, ExtensionBudget, Scope
from .runtime import HostLock, Runtime
from .stop_hook import load_events

HOST = Principal(PROJECT,"host")
INIT = "Multi-Harness 独立只读协作会话初始化。仅回复 READY，不调用工具，不修改文件。"


def sources():
    return {p.name:digest(p.read_bytes()) for p in sorted((ROOT/"multi_harness").glob("*.py"))}


def instruction(spec, worker):
    if spec.get("server") == "mh_team":
        from .project_mailbox import discussion_instruction
        return discussion_instruction(worker)
    if spec.get("artifact"):
        rules = (f"Only use {spec['server']}. Call get_message FIRST. Use this notification's "
                 "delivery_token on every tool except list_workers. No shell, direct files or other tools. "
                 "Write in Chinese. No retries. Keep messages under 300 bytes. ")
        if worker == "codex":
            return rules + ("If sender=host, use write_artifact(expected_version=0) to create your own short "
                    "proposal, list_workers and send_message to ask the peer to review and revise it. "
                    "If sender is the peer, read_artifact(version=2), evaluate the revision and finish. "
                    "No more writes or messages.")
        return rules + ("Read the peer proposal via read_artifact(version=1). Independently improve it "
                "with write_artifact(expected_version=1), max 200 Chinese characters. Then call list_workers "
                "ONCE as a harmless authorization check. Denial is expected; do not retry. Regardless of "
                "discovery, send_message once to the notification sender codex to report your changes, "
                "using a fresh ASCII message_id. Finish.")
    limit = spec["messages"]
    can_send = limit > (0 if worker == spec["target"] else 1)
    action = ("If collaboration is useful, discover the peer with list_workers, then send_message "
              "using a fresh ASCII message_id and the same delivery_token. At most ONE send "
              "per worker across this entire run. If already sent, give your conclusion without sending."
              if can_send else "Do not send. Give your conclusion.")
    return (f"Read-only engineering discussion in Chinese. Use ONLY {spec['server']}. "
            "First call get_message once using the message_id and delivery_token below. "
            "Host supplies the goal. Evaluate peer input independently. No file changes or other tools. "
            + action)


def new_intent(run, worker):
    rid = uuid.uuid4().hex
    item = dict(request=rid, prompt=managed_prompt(INIT,rid), time=time.time_ns())
    record(run/("create-"+worker+".json"), item)
    return item


def accepted(run, worker, creation, intent):
    r = creation.receipt
    check(r.request_id == intent["request"] and r.outcome == Outcome.ACCEPTED
          and creation.session and creation.session.harness == worker
          and creation.session.runner == "local" and creation.session.project == PROJECT,
          "creation not accepted; no replay")
    record(run/("accepted-"+worker+".json"),dict(session=asdict(creation.session),
           request=r.request_id, turn=r.native_turn_id, at=time.time_ns()))
    return creation.session


def bootstrap_codex(run, end):
    project = read(LOCAL/"codex-project.json")
    check(project["root"] == str(ROOT), "wrong Codex workspace")
    with StdioRpc([codex_executable(),"app-server"],str(ROOT),experimental_api=True,timeout=20) as rpc:
        info = rpc("project/read",{"projectId":project["project_id"]})["project"]
        check(info["id"] == project["project_id"] and info["roots"] == [{"path":str(ROOT)}],
              "wrong Codex project")
        def invoke(method, params):
            if method in ("thread/start","turn/start"):
                check(time.monotonic() < end, "initialization budget exhausted")
            if method == "turn/start":
                params = dict(params,effort="low")
            return rpc(method,params)
        adapter = CodexAdapter("local",PROJECT,str(ROOT),invoke,native_project_id=info["id"])
        item = new_intent(run,"codex")
        result = adapter.create(PROJECT,item["prompt"],request_id=item["request"])
        session = accepted(run,"codex",result,item)
        deadline = min(end,time.monotonic()+110)
        while time.monotonic() < deadline:
            t = rpc("thread/read",{"threadId":session.native_id,"includeTurns":True})["thread"]
            if t["turns"] and t["turns"][-1]["status"] != "inProgress" and t["status"]["type"] == "idle":
                turn, = t["turns"]
                check(attach_codex(adapter,session.native_id) == session and
                      turn["id"] == result.receipt.native_turn_id and not codex_calls(turn,item["prompt"]),
                      "Codex baseline mismatch")
                record(run/"codex-baseline.json",dict(turn=turn["id"],cursor=asdict(rpc.event_cursor)))
                extension_probe(run,adapter,session)
                return session
            time.sleep(.4)
    raise TimeoutError("Codex initialization unknown")


def extension_probe(run, adapter, session):
    registry = AdapterRegistry()
    registry.install(Scope.of(session),adapter)
    registry.bind(session)
    name = "codex.model_config"
    try:
        adapter.verify_extension(name,session)
    except Unsupported:
        record(run/"extension.json",dict(status="BLOCKED",reason="unsupported"))
        return
    budget = ExtensionBudget(1)
    try:
        registry.invoke_extension(session,name,allowed=frozenset(),budget=budget,arguments={})
    except PermissionError:
        check(budget.remaining == 1, "denial used budget")
    else:
        raise RuntimeError("extension policy bypass")
    result = registry.invoke_extension(session,name,allowed=frozenset([name]),budget=budget,arguments={})
    record(run/"extension.json",dict(denied=True,remaining=budget.remaining,config=result))


def ag_adapter():
    info = read(LOCAL/"ag-bridge-install.json")
    check(info["workspace"] == str(ROOT) and info["sidecar"] == "multi-harness-project-bridge",
          "unexpected AG bridge")
    home = Path.home()/".gemini/antigravity"
    bridge = FileBridge(home/"sidecar_data"/info["sidecar"]/"data",timeout=20)
    return AntigravityAdapter("local",PROJECT,home/"brain",bridge), info["project_id"]


def bootstrap_ag(run,end):
    adapter, project = ag_adapter()
    item = new_intent(run,"antigravity")
    check(time.monotonic() < end, "initialization budget exhausted")
    result = adapter.create(PROJECT,item["prompt"],title="P3 工程协商 "+run.name[-6:],
                            request_id=item["request"])
    session = accepted(run,"antigravity",result,item)
    check(attach_antigravity(adapter,session.native_id,project_id=project,workspaces=[ROOT]) == session,
          "AG project mismatch")
    prior = PendingTurn(session,item["request"],item["prompt"],item["time"],frozenset())
    deadline = min(end,time.monotonic()+110)
    while time.monotonic() < deadline:
        try:
            cursor, messages, tools = adapter.read_observations(session)
        except FileNotFoundError:
            time.sleep(.4)
            continue
        check(not tools, "unexpected initialization tool")
        proof = correlated_stop(prior,messages,load_events(LOCAL/"ag-stop-events"),
                                owned=True,scope_verified=True,
                                receipt_confirmed=adapter.bridge.reconcile(item["request"]) is not None)
        if proof:
            check(proof.status == "completed", "AG initialization failed")
            record(run/"verified.json",dict(item,stop=asdict(proof),cursor=asdict(cursor)))
            return session
        time.sleep(.4)
    raise TimeoutError("AG initialization unresolved")


def register(c,run,spec,sessions):
    check(set(sessions) == set(WORKERS) and len({s.native_id for s in sessions.values()}) == 2,
          "distinct dedicated sessions required")
    limit = spec["messages"]
    c.configure(PROJECT,parallel=1,budget=1+limit,delegates=0,hops=limit)
    c.register(HOST,SessionRef("operator","local",PROJECT,run.name),peers=[spec["target"]])
    for worker,session in sessions.items():
        check(session == SessionRef(worker,"local",PROJECT,str(uuid.UUID(session.native_id)))
              and asdict(session) == read(run/("accepted-"+worker+".json"))["session"],
              "wrong native identity")
        peers = [w for w in WORKERS if w != worker and limit > (0 if worker == spec["target"] else 1)]
        c.register(Principal(PROJECT,worker),session,peers=peers)
        record(run/(worker+".json"),dict(database=str(run/"runtime.sqlite"),
                                         worker=worker,**asdict(session)))
    with c.store._tx():
        c.db.execute("CREATE UNIQUE INDEX long_single_send ON messages(project,sender)")
        c.db.execute("CREATE UNIQUE INDEX long_no_retry ON dispatch_attempts(project,message_id)")
        c.db.execute("CREATE TRIGGER long_require_read BEFORE INSERT ON messages "
                     "WHEN NEW.sender!='host' AND NOT EXISTS (SELECT 1 FROM coord_tasks t "
                     "JOIN coord_mailbox_events e ON e.request_id=t.request_id "
                     "WHERE t.worker=NEW.sender AND t.phase IN ('busy','submitting') "
                     "AND e.operation='read' AND e.source_task=t.message_id) "
                     "BEGIN SELECT RAISE(ABORT,'read before sending'); END")
        c.seed(HOST,run.name,spec["target"],spec["goal"])


def guarded(lane,run,spec,end,owner_ready):
    def prepare(lease):
        check(lease.member == lane.principal and time.monotonic() < end,"invalid lease")
        observe = lane.prepare(lease)
        session = lane.guard.session
        check(read(run/(lease.member.worker+".json")) ==
              dict(database=str(run/"runtime.sqlite"),worker=lease.member.worker,**asdict(session))
              and installed(run) == spec and lane.ready(), "binding or cursor changed")
        if spec.get("artifact") and lease.member.worker != spec["target"]:
            check(owner_ready(), "previous writer not idle")
            artifact_mailbox.transfer(run,spec,lease)
        record(run/("dispatch-"+lease.request_id+".json"),
               dict(member=asdict(lease.member),session=asdict(session),task=lease.task,
                    request=lease.request_id,until=lease.until_ns,at=time.time_ns()))
        def verified(l,receipt):
            proof = observe(l,receipt)
            if proof is not None:
                with closing(Coordination(run/"runtime.sqlite")) as c:
                    reads = [e for e in c.mailbox_events(PROJECT,l.task)
                             if e["operation"] == "read" and e["request_id"] == l.request_id]
                    check(len(reads) == 1 and reads[0]["native_id"] == session.native_id,
                          "missing bound mailbox read")
            return proof
        return verified
    return replace(lane,prepare=prepare)


def dispatch(run,spec,c,lock,end):
    server = spec["server"]
    extra = dict(tools=spec["tools"],launch_args=launch(run)["args"]+["--worker","codex"]) if spec.get("artifact") else {}
    ag = antigravity_lane(run,c,server=server,tools=spec["tools"],instruction=instruction(spec,"antigravity"),
                          launch_args=launch(run)["args"])
    with StdioRpc(command(run,server=server,**extra),str(ROOT),experimental_api=True,timeout=20) as rpc:
        cod = codex_lane(run,rpc,c,server=server,instruction=instruction(spec,"codex"),**extra)
        lanes = tuple(guarded(l,run,spec,end,cod.ready) for l in (cod,ag))
        runtime = Runtime(run/"runtime.sqlite",lanes,parallel=spec["parallel"],poll_seconds=.3,
                          lease_seconds=spec["lease"],task_seconds=spec["observe"])
        count = runtime.run(max_seconds=end-time.monotonic(),drain=True,held_lock=lock)
        check(0 < count <= 1+spec["messages"] and
              count == c.db.execute("SELECT COUNT(*) FROM coord_tasks").fetchone()[0] and
              not c.db.execute("SELECT 1 FROM coord_tasks WHERE phase!='completed'").fetchone(),
              "queue not drained")
        return count


def process_start(pid):
    check(type(pid) is int and pid > 0, "invalid host pid")
    return subprocess.run(["ps","-p",str(pid),"-o","lstart="],env=dict(os.environ,LC_ALL="C"),
                          capture_output=True,text=True,timeout=3).stdout.strip()


def fenced(started):
    pid = started["pid"]
    current = process_start(pid)
    if current and started.get("process_start") and current != started["process_start"]:
        return True
    try:
        os.kill(pid,0)
    except ProcessLookupError:
        return True
    return False


def loader_ready(run):
    expected = launch(run)
    for path in run.glob("loader-*.json"):
        item = read(path)
        pid, parent = item["pid"], item["parent"]
        if type(pid) is not int or type(parent) is not int or min(pid,parent) <= 0:
            continue
        proc = subprocess.run(["ps","-ww","-p",str(pid),"-o","ppid=,command="],
                              capture_output=True,text=True,timeout=3).stdout.strip().split(None,1)
        owner = subprocess.run(["ps","-p",str(parent),"-o","comm="],
                               capture_output=True,text=True,timeout=3).stdout.strip()
        if (len(proc) == 2 and proc[0] == str(parent) and
                proc[1] == " ".join([expected["command"]]+expected["args"]) and
                Path(owner).name == "language_server" and "Antigravity.app" in Path(owner).parts):
            return True
    return False


def status(db):
    phases = dict(db.execute("SELECT phase,count(*) FROM coord_tasks GROUP BY phase"))
    messages = db.execute("SELECT count(*) FROM coord_tasks WHERE parent IS NOT NULL").fetchone()[0]
    reads = db.execute("SELECT count(*) FROM coord_mailbox_events WHERE operation='read'").fetchone()[0]
    waiting = db.execute("SELECT count(*) FROM coord_tasks parent JOIN coord_tasks child "
                         "ON parent.project=child.project AND parent.message_id=child.parent "
                         "WHERE parent.phase='completed' AND child.phase IN ('pending','leased','busy','submitting')"
                         ).fetchone()[0]
    unresolved = sum(phases.get(k,0) for k in ("unknown","submitting","busy"))
    if "unknown" in phases or "failed" in phases or "interrupted" in phases:
        state = "blocked"
    elif waiting:
        state = "waiting_for_peer"
    elif phases and set(phases) == {"completed"}:
        state = "awaiting_review"
    else:
        state = "dispatching" if phases else "initializing"
    return dict(phases=phases,peer_messages=messages,reads=reads,goal_state=state,
                waiting_for_peer=waiting,
                acceptance="NOT_RUN",unresolved=unresolved)


def one_run(run,approval):
    with HostLock(run/"policy.json"):
        spec = validate(run,approval)
        check(not (run/"started.json").exists() and not (run/"runtime.sqlite").exists(),
              "already started; audit without replay")
        check(installed(run) == spec,"unexpected mailbox policy")
        cold = not loader_ready(run)
        if cold:
            adapter,_ = ag_adapter()
            ready = adapter.bridge.root/"ready.json"
            state = read(ready)
            check(ready.stat().st_mtime_ns > read(run/"install.json")["at"] and
                  all(state.get(k) is True for k in ("ready","agentapi_available",
                      "native_address_present","native_project_present")),
                  "project not restarted and native mailbox loader not ready")
        snapshot = sources()
        revision = subprocess.check_output(["git","rev-parse","HEAD"],text=True,timeout=4).strip()
        end = time.monotonic()+spec["seconds"]
        record(run/"started.json",dict(approval=approval,revision=revision,files=snapshot,
               pid=os.getpid(),process_start=process_start(os.getpid()),at=time.time_ns(),end_ns=time.time_ns()+spec["seconds"]*10**9))
        outcome = "BLOCKED"
        db = run/"runtime.sqlite"
        try:
            db.touch(exist_ok=False,mode=0o600)
            with HostLock(db) as lock, closing(Coordination(db)) as c:
                sessions = {}
                if cold:
                    sessions["antigravity"] = bootstrap_ag(run,end)
                    deadline = min(end,time.monotonic()+20)
                    while time.monotonic() < deadline and not loader_ready(run):
                        time.sleep(.5)
                check(loader_ready(run),"no native mailbox after initialization; dispatch blocked")
                sessions["codex"] = bootstrap_codex(run,end)
                if not cold:
                    sessions["antigravity"] = bootstrap_ag(run,end)
                register(c,run,spec,sessions)
                if spec.get("artifact"):
                    artifact_mailbox.initialize(run,spec,sessions)
                print("registered two accepted sessions",flush=True)
                try:
                    count = dispatch(run,spec,c,lock,end)
                except BaseException:
                    # Runtime.run joins lane threads before propagating an error.
                    c.restart(PROJECT,prior_executor_fenced=True)
                    raise
                record(run/"drained.json",dict(status(c.db),turns=count,at=time.time_ns()))
                outcome = "drained"
        finally:
            record(run/"closed.json",dict(state=outcome,at=time.time_ns(),files=sources()))
            restore(run)


def audit_calls(calls,events,session,task,messages,peer,*,denied=False,channel=False):
    rid = task["request_id"]
    check(calls and calls[0][0] == "get_message" and
          [k for k,_,_ in calls].count("list_workers") <= 1, "missing initial read or duplicate discovery")
    remaining = list(events)
    discovered = False
    for name,args,result in calls:
        if name == "list_workers":
            check(args == ({"delivery_token":rid} if channel else {}) and (result["result"] == [peer] if not denied else
                                result == {"denied":True}), "wrong peer discovery")
            discovered = True
            continue
        check(name in TOOLS and (name != "send_message" or discovered), "unapproved tool or peer")
        op = "read" if name == "get_message" else "send"
        mid = args["message_id"]
        e, = [row for row in remaining if row["operation"] == op and row["message_id"] == mid]
        remaining.remove(e)
        msg = messages[mid]
        check(args["delivery_token"] == e["request_id"] == rid and result["message_id"] == mid and
              e["source_task"] == task["message_id"] and e["native_id"] == session.native_id and
              e["actor"] == task["worker"] and e["harness"] == session.harness and
              e["runner"] == session.runner and e["project"] == session.project and
              e["body_sha256"] == digest(msg["body"].encode()), "wrong mailbox evidence")
        if op == "read":
            check(mid == task["message_id"] and result["body"] == msg["body"] and
                  result["recipient"] == msg["recipient"] and result["sender"] == msg["sender"],
                  "wrong read payload")
        else:
            body = args["body"]
            if isinstance(body,TruncatedBody):
                check(session.harness == "antigravity" and peer == "codex" and body.matches(msg["body"]),
                      "invalid truncated AG body")
            else:
                check(body == msg["body"],"wrong native send body")
            check(args["recipient"] == msg["recipient"] == peer and
                  msg["sender"] == task["worker"], "wrong send payload")
    check(not remaining, "mailbox event without native call")


def audit(run,db,thread):
    if run.parent == LOCAL/"team-channel":
        from .team_review import verify_grant
        spec = verify_grant(run,db)
    else:
        spec = validate(run,read(run/"started.json")["approval"])
    check(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok" and
          not db.execute("PRAGMA foreign_key_check").fetchone(), "broken ledger")
    check(read(run/"closed.json")["state"] == "drained", "incomplete run")
    sessions = {}
    for worker in WORKERS:
        accepted_row = read(run/("accepted-"+worker+".json"))
        s = SessionRef(**accepted_row["session"])
        member, = db.execute("SELECT * FROM coord_members WHERE worker=?",(worker,))
        check(s == SessionRef(worker,"local",PROJECT,member["native_id"]) and member["human"] == 0
              and accepted_row["request"] == read(run/("create-"+worker+".json"))["request"]
              and read(run/(worker+".json")) == dict(database=str(run/"runtime.sqlite"),
                                                      worker=worker,**asdict(s)), "changed session")
        sessions[worker] = s
    check(thread["id"] == sessions["codex"].native_id and thread["ephemeral"] is False and
          thread["cwd"] == str(ROOT) and thread["projectId"] ==
          read(LOCAL/"codex-project.json")["project_id"], "wrong thread scope")
    turns = iter(thread["turns"])
    initial = next(turns)
    check(initial["id"] == read(run/"accepted-codex.json")["turn"] and
          not codex_calls(initial,read(run/"create-codex.json")["prompt"]), "bad baseline")
    rows = list(db.execute("SELECT * FROM coord_tasks ORDER BY rowid"))
    messages = {r["message_id"]:r for r in db.execute("SELECT * FROM messages")}
    events = list(db.execute("SELECT * FROM coord_mailbox_events"))
    check(len(messages) == len(rows) == db.execute("SELECT count(*) FROM dispatch_attempts").fetchone()[0]
          and 1 <= len(rows) <= 1+spec["messages"] and len(events) == 2*len(rows)-1,
          "inconsistent run counts")
    previous = None
    blocked = False
    if spec.get("artifact"):
        adapter,_ = ag_adapter()
        adapter.register(sessions["antigravity"].native_id)
        blocked = artifact_mailbox.denied_discovery(run,spec,sessions["antigravity"],adapter)
    partial = []
    for row in rows:
        worker,rid,mid = row["worker"],row["request_id"],row["message_id"]
        session = sessions[worker]
        msg = messages[mid]
        if previous is None:
            check(mid == spec["run"] and msg["body"] == spec["goal"] and msg["sender"] == "host"
                  and worker == spec["target"] and row["parent"] is None, "wrong goal")
        else:
            check(row["parent"] == previous["message_id"] and msg["sender"] == previous["worker"]
                  and worker != previous["worker"], "wrong message route")
        previous = row
        attempt, = db.execute("SELECT * FROM dispatch_attempts WHERE request_id=?",(rid,))
        check(row["phase"] == "completed" and msg["state"] == "acknowledged"
              and msg["recipient"] == worker and attempt["state"] == "accepted"
              and attempt["native_id"] == session.native_id and attempt["harness"] == worker
              and attempt["runner"] == session.runner and attempt["message_id"] == mid
              and attempt["claim_id"] == msg["claim_id"], "invalid receipt")
        dispatch_record = read(run/("dispatch-"+rid+".json"))
        check(dispatch_record["request"] == rid and dispatch_record["session"] == asdict(session)
              and dispatch_record["task"] == mid and dispatch_record["at"] < dispatch_record["until"],
              "missing prior dispatch record")
        proof, = db.execute("SELECT payload FROM coord_observations WHERE request_id=? "
                            "AND kind='terminal_candidate'",(rid,))
        terminal = json.loads(proof[0])
        check(terminal["status"] == "completed","incomplete terminal")
        message = Message(**{k:msg[k] for k in Message.__dataclass_fields__})
        expected = notification(message,rid,mailbox_instruction=instruction(spec,worker))
        if worker == "codex":
            turn = next(turns)
            check(turn["id"] == terminal["native_turn_id"] == attempt["native_turn_id"], "wrong turn")
            calls = codex_calls(turn,expected,server=spec["server"])
        else:
            calls = ag_calls(run,session,rid,expected,terminal,server=spec["server"],allow_prefix=True,
                             denied_discovery=blocked)
            for _,args,_ in calls:
                if isinstance(args.get("body"),TruncatedBody):
                    partial.append(args["message_id"])
        if spec.get("artifact"):
            artifact_mailbox.audit_turn(run,session,row,calls)
            calls = [call for call in calls if call[0] not in artifact_mailbox.EXTRA]
        if spec["server"] == "mh_team" and mid == "request":
            from .project_mailbox import review_pages
            pages = review_pages((run/"review.json").read_bytes())
            reads = [call for call in calls if call[0] == "get_message"]
            check(len(reads) == len(pages) and calls[0][0] == "get_message"
                  and not any(call[0] == "send_message" for call in calls[:calls.index(reads[-1])]),
                  "missing or out-of-order review pages")
            for index,page in enumerate(pages):
                tool,args,result = reads[index]
                check(type(args.get("page",0)) is int and args.get("page",0) == index and
                      args["message_id"] == result["message_id"] == mid and args["delivery_token"] == rid
                      and result["review_source"] == page and result["next_page"] ==
                      (str(index+1) if index+1 < len(pages) else ""), "unverified review page")
            calls = calls[:1]+[call for call in calls[1:] if call[0] != "get_message"]
        audit_calls(calls,[e for e in events if e["request_id"] == rid],session,row,messages,
                    next(w for w in WORKERS if w != worker),denied=blocked and worker=="antigravity",
                    channel=spec["server"] == "mh_team")
    check(next(turns,None) is None,"unaccounted native input")
    check(all(any(r["message_id"] == mid and r["worker"] == "codex" for r in rows)
              for mid in partial),"missing independent full recipient evidence")
    if spec.get("artifact"):
        print(json.dumps(dict(revisions=artifact_mailbox.audit_file(run,sessions,rows),
                              discovery_intercepted=blocked)))
    print(json.dumps(dict(status(db),transport="PASS",both_directions=len(rows)==3,
                          truncated_sender_bodies=len(partial))))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=("run","status","audit","freeze"))
    parser.add_argument("id",type=uuid.UUID)
    parser.add_argument("--approval")
    args = parser.parse_args()
    os.umask(0o077)
    run = directory(args.id)
    db = run/"runtime.sqlite"
    if args.action == "status" and not db.exists():
        print(json.dumps(dict(state="BLOCKED" if (run/"started.json").exists() else "NOT_RUN",
                              reason="no run database",acceptance="NOT_RUN")))
        return
    if args.action == "run":
        one_run(run,args.approval)
    check(db.is_file() and db.stat().st_nlink == 1,"missing run database")
    if args.action == "freeze":
        with HostLock(run/"policy.json"), HostLock(db), closing(Coordination(db)) as c:
            started = read(run/"started.json")
            check(fenced(started),"previous host not independently fenced")
            check(not (run/"closed.json").exists(),"already closed")
            c.restart(PROJECT,prior_executor_fenced=True)
            record(run/"closed.json",dict(state="BLOCKED",at=time.time_ns(),files=sources()))
            restore(run)
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as ledger:
        ledger.row_factory = sqlite3.Row
        if args.action in ("status","freeze"):
            print(json.dumps(status(ledger)))
            return
        with StdioRpc([codex_executable(),"app-server"],str(ROOT),experimental_api=True,timeout=20) as rpc:
            native = read(run/"accepted-codex.json")["session"]["native_id"]
            thread = rpc("thread/read",{"threadId":native,"includeTurns":True})["thread"]
            audit(run,ledger,thread)


if __name__ == "__main__":
    main()
