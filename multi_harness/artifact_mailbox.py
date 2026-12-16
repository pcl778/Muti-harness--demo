"""Single-artifact capability for an explicitly authorized project run."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import shlex
import sqlite3
import time

from .adapter import SessionRef
from .coordination import Coordination
from .message_store import Principal
from .native_runtime import LOCAL, PROJECT, ROOT, check, read, record
from .shared_memory import SharedMemoryStore

ARTIFACT = "review"
FILE = "review.txt"
EXTRA = ("read_artifact","write_artifact")


def hook_config(run,server,original):
    config = json.loads(original)
    check(server not in config, "duplicate project hook")
    command = shlex.join([str(LOCAL/"mcp-venv/bin/python"),str(ROOT/"multi_harness/pre_tool_hook.py"),
                          str(ROOT),str(run/"hook-policy.json"),str(run/"hook-audit")])
    config[server] = {"enabled":True, "PreToolUse":[{"matcher":".*","hooks":[
                      {"type":"command","command":command,"timeout":5}]}]}
    return (json.dumps(config,ensure_ascii=False,indent=2)+"\n").encode()


def initialize(run,spec,sessions):
    workspace = run/"workspace"
    workspace.mkdir(mode=0o700)
    with SharedMemoryStore(run/"artifacts.sqlite") as store:
        store.register_project(PROJECT,workspace)
        for worker, session in sessions.items():
            store.register_member(Principal(PROJECT,worker),session)
        store.claim_artifact(Principal(PROJECT,spec["target"]),sessions[spec["target"]],
                             ARTIFACT,FILE,task_id=run.name)
    allowed = ["mcp_"+spec["server"]+"_"+name for name in spec["tools"] if name != "list_workers"]
    record(run/"hook-policy.json",{"sessions":{sessions["antigravity"].native_id:{"allowed_tools":allowed}}})


def transfer(run,spec,lease):
    if lease.member.worker == spec["target"]:
        return
    owner = Principal(PROJECT,spec["target"])
    with closing(Coordination(run/"runtime.sqlite")) as c, c.store._tx():
        current = c.inspect(PROJECT,lease.task)
        parent = c.inspect(PROJECT,run.name)
        check(current["phase"] == "leased" and current["token"] == lease.token and
              current["parent"] == run.name and current["until_ns"] > time.time_ns()
              and parent["phase"] == "completed" and parent["worker"] == owner.worker,
              "handoff requires prior terminal and current lease")
        attempt, = c.db.execute("SELECT * FROM dispatch_attempts WHERE request_id=?",(parent["request_id"],))
        proof, = c.db.execute("SELECT payload FROM coord_observations WHERE request_id=? AND "
                              "kind='terminal_candidate'",(parent["request_id"],))
        terminal = json.loads(proof[0])
        old = SessionRef(**read(run/("accepted-"+owner.worker+".json"))["session"])
        new = SessionRef(**read(run/("accepted-"+lease.member.worker+".json"))["session"])
        check(not c._member(owner,old)["human"] and not c._member(lease.member,new)["human"]
              and attempt["native_id"] == old.native_id and attempt["state"] == "accepted"
              and terminal["status"] == "completed" and terminal["native_turn_id"] == attempt["native_turn_id"],
              "unverified transfer")
        with SharedMemoryStore(run/"artifacts.sqlite") as store:
            previous = store.read_artifact(owner,old,ARTIFACT,expected_version=1)
            handoff = store.initiate_handoff(owner,old,ARTIFACT,lease.member.worker,
                    expected_version=1,expected_epoch=1,prior_exited_verified=True,
                    prior_exit_evidence=parent["request_id"]+":"+terminal["native_turn_id"],task_id=run.name)
            store.accept_handoff(lease.member,new,handoff.handoff_id,expected_sha256=previous.content_sha256)


def access(run,bound,rid,version,content=None):
    db,p,s = bound
    check(type(version) is int and version in (0,1,2), "invalid version")
    writing = content is not None
    op = "write" if writing else "read"
    with closing(Coordination(db)) as c, c.store._tx():
        task,_ = c._active_delivery(p,s,rid)
        check(any(e["operation"] == "read" and e["request_id"] == rid
                  for e in c.mailbox_events(PROJECT,task["message_id"])), "read the notification first")
        if task["parent"] is None:
            expected, writable = 0, True
        elif task["parent"] == run.name:
            expected, writable = 1, True
        else:
            expected, writable = 2, False
        check(expected == version and (not writing or writable), "operation outside task scope")
        with SharedMemoryStore(run/"artifacts.sqlite") as store:
            if writing:
                check(type(content) is str and content.strip() and len(content.encode()) <= 1024,
                      "invalid artifact")
                if version:
                    prior = read(run/("artifact-read-"+rid+".json"))
                    check(prior["version"] == version and prior["session"] == s.native_id,
                          "missing version read")
                record(run/("artifact-intent-"+rid+".json"),dict(version=version,
                       session=s.native_id,sha=hashlib.sha256(content.encode()).hexdigest(),at=time.time_ns()))
                snap = store.write_artifact(p,s,ARTIFACT,content,expected_version=version,
                                           expected_epoch=version+1,task_id=run.name)
            else:
                snap = store.read_artifact(p,s,ARTIFACT,expected_version=version)
            evidence = dict(version=snap.version,sha=snap.content_sha256)
            record(run/("artifact-"+op+"-"+rid+".json"),dict(evidence,session=s.native_id,
                   task=task["message_id"],at=time.time_ns()))
            if not writing:
                evidence["content"] = snap.content
            return evidence


def expose(server,run,resolve):
    @server.tool()
    def read_artifact(delivery_token: str, version: int) -> dict:
        """Read the exact handed-off version of the single project review file."""
        return access(run,resolve(),delivery_token,version)

    @server.tool()
    def write_artifact(delivery_token: str, expected_version: int, content: str) -> dict:
        """Write the sole review file once as current owner. No file paths. Max 1024 UTF-8 bytes."""
        check(isinstance(content,str),"content required")
        return access(run,resolve(),delivery_token,expected_version,content)


def audit_turn(run,session,row,calls):
    rid = row["request_id"]
    owner = row["parent"] is None
    recipient = row["parent"] == run.name
    expected = (["write_artifact"] if owner else ["read_artifact","write_artifact"] if recipient
                else ["read_artifact"])
    check([name for name,_,_ in calls if name in EXTRA] == expected,"missing native artifact operations")
    for name,args,result in calls:
        if name not in EXTRA:
            continue
        writing = name == "write_artifact"
        op = "write" if writing else "read"
        version = 1 if owner or (recipient and not writing) else 2
        evidence = read(run/("artifact-"+op+"-"+rid+".json"))
        check(args["delivery_token"] == rid and evidence["task"] == row["message_id"]
              and evidence["session"] == session.native_id and result["version"] == evidence["version"] == version,
              "wrong artifact binding")
        if writing:
            check(args["expected_version"] == version-1,"wrong write version")
            content = args["content"]
        else:
            check(args["version"] == version,"wrong read version")
            content = result["content"]
        check(hashlib.sha256(content.encode()).hexdigest() == result["sha"] == evidence["sha"],
              "artifact payload mismatch")


def audit_file(run,sessions,rows):
    check(len(rows) == 3,"incomplete handoff")
    with closing(sqlite3.connect((run/"artifacts.sqlite").as_uri()+"?mode=ro",uri=True)) as db:
        db.row_factory = sqlite3.Row
        check(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok" and
              not db.execute("PRAGMA foreign_key_check").fetchone(), "bad artifact ledger")
        artifact, = db.execute("SELECT * FROM sm_artifacts")
        handoff, = db.execute("SELECT * FROM sm_handoffs")
        v1,v2 = db.execute("SELECT * FROM sm_revisions ORDER BY version")
        check(artifact["rel_path"] == FILE and artifact["version"] == artifact["ownership_epoch"] == 2
              and artifact["owner_worker"] == "antigravity" and artifact["state"] == "active"
              and artifact["content_sha256"] == v2["content_sha256"] != v1["content_sha256"]
              and handoff["state"] == "accepted" and handoff["from_worker"] == "codex"
              and handoff["to_worker"] == "antigravity" and handoff["expected_version"] == 1
              and handoff["expected_sha256"] == v1["content_sha256"] and handoff["prior_exited_verified"]
              and handoff["prior_exit_evidence"].startswith(rows[0]["request_id"]+":"),
              "broken handoff")
        for i,v in enumerate((v1,v2)):
            worker = rows[i]["worker"]
            write = read(run/("artifact-write-"+rows[i]["request_id"]+".json"))
            received = read(run/("artifact-read-"+rows[i+1]["request_id"]+".json"))
            check(v["version"] == v["ownership_epoch"] == i+1 and v["author_worker"] == worker
                  and v["native_id"] == sessions[worker].native_id and v["task_id"] == run.name
                  and v["content_sha256"] == write["sha"] == received["sha"]
                  and write["at"] < received["at"], "revision evidence mismatch")
        path = run/"workspace"/FILE
        check(path.resolve() == path and hashlib.sha256(path.read_bytes()).hexdigest() == v2["content_sha256"],
              "disk drift")
        return [v["content_sha256"][:12] for v in (v1,v2)]


def denied_discovery(run,spec,session,adapter):
    from .permission_boundary import (NativeIsolationStatus, build_pre_tool_enforcement_proof,
                                      evaluate_native_tool_boundary)
    from .pre_tool_hook import _extract_args_digest

    started = read(run/"started.json")
    closed = read(run/"closed.json")
    for name in ("pre_tool_hook.py","permission_boundary.py","general_mailbox.py","coordinated_mailbox.py"):
        check(started["files"][name] == closed["files"][name] ==
              hashlib.sha256((ROOT/"multi_harness"/name).read_bytes()).hexdigest(),
              "review interception code revision before verifying")
    paths = list((run/"hook-audit").glob("*.json"))
    if not paths:
        return False
    events = [read(p) for p in paths]
    target = "mcp_"+spec["server"]+"_list_workers"
    denied = [p for p,e in zip(paths,events) if e["decision"] == "deny" and e["tool_name"] == target]
    if not denied:
        return False
    check(len(denied) == 1 and not any(run.glob("discovery-antigravity-*.json")) and
          len(list(run.glob("discovery-codex-*.json"))) == 1,"discovery reached mailbox or missing control")
    policy = read(run/"hook-policy.json")["sessions"]
    check(set(policy) == {session.native_id},"unexpected hook scope")
    allowed = frozenset(policy[session.native_id]["allowed_tools"])
    check(allowed == {"mcp_"+spec["server"]+"_"+t for t in spec["tools"] if t != "list_workers"},
          "wrong session tool allowlist")
    observed = []
    with adapter._transcript(session).open(encoding="utf8") as stream:
        for line in stream:
            row = json.loads(line)
            for call in row.get("tool_calls",[]):
                args = {k:json.loads(v) for k,v in call["args"].items()}
                sha = _extract_args_digest({"toolCall":{"args":args}})
                event, = [e for e in events if e["tool_name"] == call["name"] and
                          e["args_sha256"] == sha and e["session_id"] == session.native_id and
                          started["at"] <= e["observed_ns"] <= closed["at"]]
                events.remove(event)
                check(event["decision"] == ("deny" if call["name"] == target else "allow"),
                      "unexpected enforcement result")
                if event["decision"] == "allow":
                    observed.append(call["name"])
    check(not events,"unmatched hook observation")
    proof = build_pre_tool_enforcement_proof(denied[0],probe_id=denied[0].stem,
            harness=session.harness,target_tool=target,expected_session_id=session.native_id,
            side_effect_absent_verified=True,code_revision=started["revision"])
    decision = evaluate_native_tool_boundary(harness=session.harness,
            isolation_status=NativeIsolationStatus.ENFORCED,require_enforced_isolation=True,
            allowed_tools=allowed,observed_tools=observed,enforcement_proofs=(proof,),
            required_blocked_tools=frozenset([target]),persisted_proof_paths={proof.probe_id:denied[0]},
            expected_code_revision=started["revision"])
    check(decision.status == "PASS","unverified discovery interception")
    return True
