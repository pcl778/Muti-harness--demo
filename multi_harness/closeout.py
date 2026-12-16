"""Trusted local operator for a single isolated Codex acceptance run."""
import argparse
from contextlib import closing
from dataclasses import asdict
from hashlib import sha256
import json
import multiprocessing
import os
from pathlib import Path
import secrets
import time
import uuid

from .adapter import CodexAdapter, SessionRef
from .codex_rpc import StdioRpc
from .coordination import Coordination
from .dispatch import notification, result_handoff
from .message_store import Principal
from .native_audit import codex_calls
from .native_runtime import (LOCAL, ROOT, PROJECT, SERVER, check, codex_executable,
                             read, record)
from .runtime import HostLock, Lane, Runtime
from .session_guard import SessionGuard, SessionState, TerminalEvidence

HOST = Principal(PROJECT, "host")
WORKER = Principal(PROJECT, "codex")
FAULTS = ("unknown", "accepted")
PROBE = "只回复 OK，不调用任何工具，不修改文件。"
FETCH = "仅调用一次 mh_p3_mailbox 的 get_message，读取下方通知对应的消息，只回复 OK。禁止其他工具及文件操作。"
QUEUED = "takeover"


def digest(value):
    return sha256(value.encode()).hexdigest()


def prompt(challenge):
    return f"人工接管验收：{challenge}。仅回复该 challenge，不调用工具、不修改文件。"


def cursor(turns):
    return [(t["id"], digest(json.dumps(t["items"], sort_keys=True))) for t in turns]


def verify_manual(before, turns, challenge):
    check(len(turns) == len(before)+1 and cursor(turns[:-1]) == before
          and len({t["id"] for t in turns}) == len(turns)
          and all(t["status"] == "completed" for t in turns), "history gap or concurrent input")
    turn = turns[-1]
    inputs = [i["content"] for i in turn["items"] if i["type"] == "userMessage"]
    expected = prompt(challenge)
    check(len(inputs) == 1 and len(inputs[0]) == 1 and inputs[0][0]["type"] == "text"
          and inputs[0][0]["text"] in (expected, expected + "\n"), "wrong manual input")
    check(not codex_calls(turn, inputs[0][0]["text"]) and
          [i["text"].strip() for i in turn["items"] if i["type"] == "agentMessage"] == [challenge],
          "unexpected manual response or tool")
    return turn["id"]


def adapter(invoke, project):
    return CodexAdapter("local", PROJECT, str(ROOT), invoke, native_project_id=project)


def controller(db, pipe, project, native, task):
    def invoke(method, params):
        pipe.send((method, params))
        result = pipe.recv()
        if method == "turn/start" and task == "unknown":
            os._exit(71)  # Drop before the adapter or ledger receives the reply.
        return result

    with HostLock(db), closing(Coordination(db)) as c:
        a = adapter(invoke, None if task == "unknown" else project)
        g = SessionGuard(a, a.register(native))
        c.discover(WORKER, g.session)
        check(a.status(g.session) == "idle", "not idle")
        g.activate(native_idle=True, history_reconciled=True)
        lease = c.claim(WORKER, g, seconds=150)
        check(lease and lease.task == ("accepted" if task == "pending" else task), "unexpected lease")
        if task == "pending":
            os._exit(70)
        receipt = c.submit(lease, g, handoff_instruction=PROBE)
        check(receipt.native_turn_id and g.state == SessionState.BUSY, "no accepted receipt")
        check(c.takeover(WORKER, g) == SessionState.TAKEOVER_PENDING, "busy takeover failed")
        pipe.send(("takeover", receipt.native_turn_id))
        os._exit(72)


def inject(db, rpc, project, native, task, deadline):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=controller, args=(db, child, project, native, task))
    proc.start()
    child.close()
    try:
        while parent.poll(max(0, deadline-time.monotonic())):
            try:
                method, params = parent.recv()
            except EOFError:
                break
            if method == "takeover":
                check(task == "accepted" and params, "invalid takeover")
                break
            check(method in ("thread/read", "turn/start") and params["threadId"] == native,
                  "invalid transport request")
            if method == "turn/start":
                check(time.monotonic() < deadline, "run budget exhausted")
                params["effort"] = "low"
            if task == "unknown" and method == "thread/read":
                params["includeTurns"] = True
            result = rpc(method, params)
            if method == "thread/read":
                t = result["thread"]
                check(t["id"] == native and t["cwd"] == str(ROOT) and t["ephemeral"] is False
                      and (t["projectId"] == project or (task == "unknown" and t["projectId"] is None))
                      and (task != "unknown" or t["turns"] == []), "changed scope")
            parent.send(result)
        proc.join(5)
        check(proc.exitcode == {"pending":70, "unknown":71, "accepted":72}[task],
              "unexpected controller exit; inspect before recovery")
        return {"pid": proc.pid, "exit": proc.exitcode}
    finally:
        parent.close()
        if proc.is_alive():
            proc.terminate()
            proc.join(5)
            if proc.is_alive():
                proc.kill()
                proc.join(2)
            check(proc.exitcode is not None, "controller still active; recovery blocked")


class Operator:
    def __init__(self, run, rpc):
        self.run, self.rpc = run, rpc
        self.db = run / "runtime.sqlite"
        info = read(LOCAL / "codex-project.json")
        self.project = info["project_id"]
        project = rpc("project/read", {"projectId": self.project})["project"]
        check(info["root"] == str(ROOT) and project["id"] == self.project
              and project["roots"] == [{"path": str(ROOT)}], "project mismatch")
        self.a = adapter(self.invoke, self.project)
        if (run / "binding.json").exists():
            binding = read(run / "binding.json")
            check(binding["project"] == self.project, "changed project")
            self.session = self.a.register(binding["native"])
            self.title = binding["title"]
            check(read(run / "codex.json") == self.manifest(), "manifest mismatch")

    def manifest(self):
        return dict(database=str(self.db), worker=WORKER.worker, **asdict(self.session))

    def invoke(self, method, params):
        if method == "turn/start":
            params = dict(params, effort="low")
        return self.rpc(method, params)

    def write(self, key, **fields):
        record(self.run / (key+".json"), dict(at=time.time_ns(), **fields))

    def effect(self, method, **params):
        rid = uuid.uuid4().hex
        self.write("intent-"+rid, request=rid, method=method, params=params)
        return self.rpc(method, params)["thread"] if method != "thread/name/set" else self.rpc(method, params)

    def scope(self, thread):
        check(thread["projectId"] == self.project and thread["cwd"] == str(ROOT)
              and thread["ephemeral"] is False and thread["id"] == self.session.native_id,
              "native scope mismatch")

    def history(self, idle=True):
        t = self.rpc("thread/read", {"threadId":self.session.native_id,"includeTurns":True})["thread"]
        self.scope(t)
        if idle:
            check(t["status"]["type"] == "idle" and all(x["status"] == "completed"
                  for x in t["turns"]), "native idle not established")
        return t["turns"]

    def attach(self):
        self.scope(self.effect("thread/resume", threadId=self.session.native_id,
                               cwd=str(ROOT), sandbox="read-only", approvalPolicy="never"))
        return self.history()

    def create(self):
        check(not (self.run / "binding.json").exists(), "already bound")
        thread = self.effect("thread/start", projectId=self.project, cwd=str(ROOT),
                             sandbox="read-only", approvalPolicy="never", ephemeral=False)
        self.session = self.a.register(thread["id"])
        self.scope(thread)
        self.title = "P3 人工接管验收 · Codex " + self.run.name[-6:]
        self.write("binding", native=self.session.native_id, project=self.project, title=self.title)
        record(self.run / "codex.json", self.manifest())
        with closing(Coordination(self.db)) as c:
            c.configure(PROJECT, parallel=1, budget=3, delegates=0, hops=0)
            c.register(HOST, SessionRef("operator","local",PROJECT,self.run.name), peers=[WORKER.worker])
            c.register(WORKER, self.session, peers=[])
            c.seed(HOST, "unknown", WORKER.worker, secrets.token_hex(8))

    def wait(self, count, deadline):
        while time.monotonic() < deadline:
            turns = self.history(False)
            check(len(turns) <= count, "unexpected input")
            if len(turns) == count and turns[-1]["status"] != "inProgress":
                return self.history()
            time.sleep(.4)
        raise TimeoutError("native result unresolved; no retry")

    def recover(self, c, task, before, deadline, process):
        c.discover(WORKER, self.session)
        key = "accepted" if task == "pending" else task
        row = c.inspect(PROJECT, key)
        rid = row["request_id"]
        check((task != "accepted" or c._member(WORKER,self.session)["human"] == 1)
              and row["phase"] == {"pending":"leased","unknown":"submitting","accepted":"busy"}[task],
              "wrong failure point")
        frozen = c.restart(PROJECT, prior_executor_fenced=True)
        if task == "pending":
            check(not frozen and c.inspect(PROJECT,key)["phase"] == "pending"
                  and not any(a.request_id == rid for a in c.dispatcher.attempts(PROJECT))
                  and cursor(self.history()) == before, "pending replay")
        else:
            check(len(frozen) == 1 and frozen[0]["request_id"] == rid, "not frozen")
            g = SessionGuard(self.a, self.session)
            turns = self.wait(len(before)+1, deadline)
            g.activate(native_idle=True, history_reconciled=True)
            check(c.claim(WORKER,g) is None, "unresolved work reclaimable")
            self.audit_probe(c, task, before, turns)
            c.reconcile(WORKER,self.session,key,rid,result="completed",authoritative=True,
                        prior_executor_fenced=True,evidence="thread/read "+turns[-1]["id"])
        self.write(task, process=process, phase=row["phase"], request=rid,
                   human=c._member(WORKER,self.session)["human"], before=before,
                   after=cursor(self.history()), event=asdict(self.rpc.event_cursor),
                   recovered=c.inspect(PROJECT,key)["phase"])

    def audit_probe(self, c, task, before, turns):
        check(len(turns) == len(before)+1 and cursor(turns[:-1]) == before, "unexpected history")
        turn = turns[-1]
        rid = c.inspect(PROJECT, task)["request_id"]
        msg = c.store.get(WORKER,task)
        attempt, = [a for a in c.dispatcher.attempts(PROJECT) if a.message_id == task]
        check(attempt.harness == self.session.harness and attempt.runner == self.session.runner
              and attempt.request_id == rid and attempt.native_id == self.session.native_id
              and attempt.claim_id == msg.claim_id and attempt.state == task
              and attempt.native_turn_id == (turn["id"] if task == "accepted" else None)
              and not codex_calls(turn, result_handoff(msg, rid, PROBE)), "probe mismatch")

    def matrix(self, resume=False):
        tasks = ("unknown","pending","accepted")
        end = time.monotonic() + (80 if resume else 190)
        if resume:
            with HostLock(self.db), closing(Coordination(self.db)) as c:
                before = [tuple(x) for x in read(self.run/"unknown.json")["after"]]
                check(cursor(self.attach()) == before and c.inspect(PROJECT,"unknown")["phase"] == "completed"
                      and len(c.dispatcher.attempts(PROJECT)) == 1, "unsafe restart")
                self.audit_probe(c,"unknown",[],self.history())
                check(read(self.run/"pending-start.json")["before"] == [list(x) for x in before],
                      "pending cursor changed")
                self.recover(c,"pending",before,end,{"reason":"operator recovery of unsent lease"})
            tasks = ("accepted",)
        else:
            self.create()
        for task in tasks:
            before = [] if task == "unknown" else cursor(self.history())
            deadline = min(end,time.monotonic()+110)
            self.write(task+"-start", before=before, event=asdict(self.rpc.event_cursor))
            process = inject(self.db,self.rpc,self.project,self.session.native_id,task,deadline)
            with HostLock(self.db), closing(Coordination(self.db)) as c:
                self.recover(c,task,before,deadline,process)
                if task == "unknown":
                    c.seed(HOST,"accepted",WORKER.worker,secrets.token_hex(8))
                print(task, "recovered", process["exit"], flush=True)
        self.effect("thread/name/set",threadId=self.session.native_id,name=self.title)

    def baseline(self,c):
        for task in FAULTS:
            row = c.inspect(PROJECT,task)
            check(row["phase"] == "completed" and row["request_id"] ==
                  read(self.run/(task+".json"))["request"], "unresolved probe")
        check(not c.db.execute("SELECT 1 FROM coord_tasks WHERE phase NOT IN ('completed','pending')").fetchone()
              and c._member(WORKER,self.session)["human"] == 1 and
              len(c.dispatcher.attempts(PROJECT)) == 2, "unsafe takeover")
        return [tuple(x) for x in read(self.run/"accepted.json")["after"]]

    def ready(self,c):
        before = self.baseline(c)
        check(cursor(self.history(False)) == before and cursor(self.attach()) == before,
              "changed takeover baseline")
        thread = self.rpc("thread/read",{"threadId":self.session.native_id,"includeTurns":False})["thread"]
        check(thread["name"] == self.title, "thread title not confirmed")
        g = SessionGuard(self.a,self.session)
        g.activate(native_idle=True,history_reconciled=True)
        check(c.takeover(WORKER,g) == SessionState.HUMAN, "unsafe ownership")
        if not c.db.execute("SELECT 1 FROM coord_tasks WHERE message_id=?", (QUEUED,)).fetchone():
            c._enqueue(HOST,None,None,QUEUED,WORKER.worker,"message",secrets.token_hex(12))
        ticks = []
        for _ in range(2):
            time.sleep(.5)
            check(c.claim(WORKER,g) is None and self.baseline(c) == cursor(self.history())
                  and c.inspect(PROJECT,QUEUED)["phase"] == c.store.get(WORKER,QUEUED).state == "pending",
                  "unexpected dispatch")
            ticks.append(time.time_ns())
        if not (self.run/"ready.json").exists():
            self.write("ready", challenge=secrets.token_hex(6), before=before, ticks=ticks,
                       event=asdict(self.rpc.event_cursor), human=1, idle=True, unresolved=0,
                       request=c.inspect(PROJECT,QUEUED)["request_id"])
        print("READY_TO_TAKEOVER", self.title, "human=1 idle unresolved=0 pending=1")
        print(prompt(read(self.run/"ready.json")["challenge"]))

    def release(self,c,lock,challenge):
        ready = read(self.run/"ready.json")
        check(challenge == ready["challenge"] and c.inspect(PROJECT,QUEUED)["request_id"] ==
              ready["request"] and c.inspect(PROJECT,QUEUED)["phase"] == "pending", "wrong release")
        before = self.baseline(c)
        check(before == [tuple(x) for x in ready["before"]], "changed baseline")
        observed = self.history(False)
        self.audit_matrix(c,observed)
        manual = verify_manual(before,observed,challenge)
        turns = self.attach()
        check(cursor(turns) == cursor(observed), "history changed during resume")
        baseline = cursor(turns)
        config = self.rpc("config/read",{"cwd":str(ROOT)})["config"]["mcp_servers"][SERVER]
        check(config["tools"] == {"get_message":{"approval_mode":"approve"}} and
              config["enabled_tools"] == ["get_message"] and
              config["default_tools_approval_mode"] == "prompt" and
              config["command"] == str(LOCAL/"mcp-venv/bin/python") and config["cwd"] == str(ROOT) and
              config["args"] == ["-m","multi_harness.coordinated_mailbox","--manifest",
                                 str(self.run/"codex.json")], "unexpected MCP permissions")
        status = self.rpc("mcpServerStatus/list",{})
        check(any(s["name"] == SERVER and set(s["tools"]) == {"get_message"}
                  for s in status["data"]), "get_message unavailable")
        g = SessionGuard(self.a,self.session)

        def unchanged():
            check(cursor(self.history()) == baseline, "unexpected input after manual turn")
            return True

        def prepare(lease):
            unchanged()
            def observe(l,receipt):
                current = self.history(False)
                if cursor(current) == baseline or current[-1]["status"] == "inProgress":
                    return None
                check(cursor(current[:-1]) == baseline and current[-1]["id"] == receipt.native_turn_id,
                      "concurrent input")
                with closing(Coordination(self.db)) as ledger:
                    self.verify_read(ledger,current[-1])
                return TerminalEvidence(self.session,l.request_id,receipt.native_turn_id,
                                        "completed","thread/read + get_message")
            return observe

        unchanged()
        with c.store._tx():
            check(not c.db.execute("SELECT 1 FROM coord_mailbox_events").fetchone(), "prior mailbox use")
            c.db.execute("CREATE TRIGGER operator_single_read BEFORE INSERT ON coord_mailbox_events "
                         "WHEN NEW.operation != 'read' OR EXISTS(SELECT 1 FROM coord_mailbox_events) "
                         "BEGIN SELECT RAISE(ABORT,'single read exhausted'); END")
            c.db.execute("CREATE TABLE operator_release(request TEXT PRIMARY KEY, manual TEXT, "
                         "cursor TEXT, event TEXT, at_ns INTEGER)")
            c.db.execute("INSERT INTO operator_release VALUES(?,?,?,?,?)",
                         (ready["request"],manual,json.dumps(baseline),
                          json.dumps(asdict(self.rpc.event_cursor)),time.time_ns()))
            c.release(WORKER,g,native_idle=True,history_reconciled=True)
        lane = Lane(WORKER,g,unchanged,prepare,mailbox_instruction=FETCH)
        rt = Runtime(self.db,(lane,),parallel=1,lease_seconds=150,task_seconds=110)
        check(rt.run(max_seconds=110,drain=True,held_lock=lock) == 1, "incomplete resume")
        self.audit(c)

    def verify_read(self,c,turn):
        msg = c.store.get(WORKER,QUEUED)
        rid = c.inspect(PROJECT,QUEUED)["request_id"]
        attempt, = [a for a in c.dispatcher.attempts(PROJECT) if a.message_id == QUEUED]
        check(attempt.harness == self.session.harness and attempt.runner == self.session.runner
              and msg.sender == HOST.worker and msg.recipient == WORKER.worker
              and msg.state == "acknowledged" and attempt.claim_id == msg.claim_id and
              attempt.request_id == rid and attempt.state == "accepted" and
              attempt.native_turn_id == turn["id"] and attempt.native_id == self.session.native_id,
              "resume receipt mismatch")
        call, = codex_calls(turn,notification(msg,rid,mailbox_instruction=FETCH))
        tool,args,data = call
        event, = c.mailbox_events(PROJECT,QUEUED)
        check(tool == "get_message" and args == {"message_id":QUEUED,"delivery_token":rid}
              and all(data[k] == getattr(msg,k) for k in ("message_id","sender","recipient","body"))
              and event["harness"] == self.session.harness and event["runner"] == self.session.runner
              and event["native_id"] == self.session.native_id and event["request_id"] == rid
              and event["source_task"] == QUEUED and event["actor"] == WORKER.worker
              and event["operation"] == "read" and event["body_sha256"] == digest(msg.body),
              "resume read mismatch")

    def audit_matrix(self,c,turns):
        check(len(turns) >= 2 and c.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
              and not c.db.execute("PRAGMA foreign_key_check").fetchall(), "invalid ledger")
        c.discover(WORKER,self.session)
        for task,phase,start,end in (("unknown","submitting",0,1),
                                     ("pending","leased",1,1),("accepted","busy",1,2)):
            proof = read(self.run/(task+".json"))
            initial = read(self.run/(task+"-start.json"))
            key = "accepted" if task == "pending" else task
            row = c.inspect(PROJECT,key)
            check(proof["request"] == row["request_id"] and row["phase"] == "completed"
                  and proof["phase"] == phase and proof["human"] == int(task == "accepted")
                  and proof["recovered"] == ("pending" if task == "pending" else "completed")
                  and proof["before"] == initial["before"] == [list(x) for x in cursor(turns[:start])]
                  and proof["after"] == [list(x) for x in cursor(turns[:end])]
                  and c.store.get(WORKER,key).state == "acknowledged", "probe evidence mismatch")
            if task != "pending":
                self.audit_probe(c,task,cursor(turns[:start]),turns[:end])
        ready = read(self.run/"ready.json")
        check(ready["human"] == 1 and ready["idle"] and ready["unresolved"] == 0
              and ready["ticks"][0] < ready["ticks"][1] <= ready["at"]
              and ready["before"] == [list(x) for x in cursor(turns[:2])]
              and c.inspect(PROJECT,QUEUED)["request_id"] == ready["request"], "bad ready proof")
        return ready

    def audit(self,c):
        turns = self.history(False)
        ready = self.audit_matrix(c,turns)
        if c._member(WORKER,self.session)["human"]:
            check(c.inspect(PROJECT,QUEUED)["phase"] == c.store.get(WORKER,QUEUED).state == "pending"
                  and len(c.dispatcher.attempts(PROJECT)) == 2 and not c.mailbox_events(PROJECT,QUEUED),
                  "unexpected automatic dispatch")
            if len(turns) != 2:
                verify_manual(cursor(turns[:2]),turns,ready["challenge"])
            print("Recovery verified; human=1 pending=1 manual turns:",len(turns)-2)
            return
        check(len(turns) == 4 and len(c.dispatcher.attempts(PROJECT)) == 3, "incomplete run")
        manual = verify_manual([tuple(x) for x in ready["before"]],turns[:3],ready["challenge"])
        release, = c.db.execute("SELECT * FROM operator_release")
        check(release["request"] == ready["request"] and release["manual"] == manual
              and release["cursor"] == json.dumps(cursor(turns[:3])), "bad release")
        self.verify_read(c,turns[-1])
        terminal, = c.db.execute("SELECT payload FROM coord_observations WHERE request_id=? "
                                 "AND kind='terminal_candidate'",(ready["request"],))
        check(json.loads(terminal[0])["status"] == "completed" and
              json.loads(terminal[0])["native_turn_id"] == turns[-1]["id"] and
              c.inspect(PROJECT,QUEUED)["phase"] == "completed", "missing terminal")
        print("PASS Codex resume",digest(ready["request"])[:12],digest(c.store.get(WORKER,QUEUED).body)[:12])


def command(run, fetch):
    cmd = [codex_executable(),"app-server"]
    if fetch:
        settings = {"command":str(LOCAL/"mcp-venv/bin/python"), "cwd":str(ROOT),
                    "args":["-m","multi_harness.coordinated_mailbox","--manifest",str(run/"codex.json")],
                    "enabled_tools":["get_message"],"default_tools_approval_mode":"prompt",
                    "tools.get_message.approval_mode":"approve"}
        for k,v in settings.items():
            cmd.extend(["-c",f"mcp_servers.{SERVER}.{k}={json.dumps(v)}"])
    return cmd


def main():
    parser = argparse.ArgumentParser(description=(
        "prepare 和 recover-leased 成功后自动执行 ready，接管期间只排队。"
        "仅在用户明确交还控制权并授权单次读取后执行 release-and-authorize-read。"))
    parser.add_argument("action",choices=("prepare","recover-leased","ready","release-and-authorize-read","audit"))
    parser.add_argument("run",type=uuid.UUID)
    parser.add_argument("--challenge")
    args = parser.parse_args()
    os.umask(0o077)
    run = LOCAL / ("closeout-"+args.run.hex)
    db = run/"runtime.sqlite"
    check(Path.cwd() == ROOT and run.resolve() == run, "unsafe workspace")
    if args.action == "prepare":
        run.mkdir(mode=0o700)
        with StdioRpc(command(run,False),str(ROOT),experimental_api=True,timeout=20) as rpc:
            Operator(run,rpc).matrix()
    fetch = args.action == "release-and-authorize-read"
    check(db.resolve(strict=True) == db and db.stat().st_nlink == 1 and
          not any(p.is_symlink() for p in run.iterdir()), "unsafe run")
    if args.action == "recover-leased":
        with StdioRpc(command(run,False),str(ROOT),experimental_api=True,timeout=20) as rpc:
            Operator(run,rpc).matrix(resume=True)
    with HostLock(db) as lock, closing(Coordination(db)) as c, StdioRpc(
            command(run,fetch),str(ROOT),experimental_api=True,timeout=20) as rpc:
        op = Operator(run,rpc)
        if fetch:
            op.release(c,lock,args.challenge)
        elif args.action == "audit":
            op.audit(c)
        elif args.action in ("prepare", "recover-leased", "ready"):
            op.ready(c)


if __name__ == "__main__":
    main()
