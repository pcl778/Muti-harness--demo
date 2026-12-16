"""Explicit, bounded P3 run on pre-registered dedicated native sessions."""
import argparse
import json
import os
from pathlib import Path
import shutil
import time
import uuid
from contextlib import closing

from .adapter import CodexAdapter
from .ag_completion import PendingTurn, correlated_stop
from .antigravity import AntigravityAdapter, FileBridge
from .codex_rpc import EventGap, StdioRpc
from .coordination import Coordination
from .dispatch import notification
from .message_store import Principal
from .native_scope import attach_antigravity, attach_codex
from .runtime import HostLock, Lane, Runtime
from .session_guard import SessionGuard, TerminalEvidence
from .stop_hook import load_events

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / ".local"
PROJECT = "Multi-Harness"
SERVER = "mh_p3_mailbox"
TOOLS = ("list_workers", "get_message", "send_message")
COMMON = ("New P3 MCP test. Previous probes are over. Use only mh_p3_mailbox, never "
          "the acceptance mailbox. Call get_message first. Pass this notification's "
          "delivery_token to get_message and send_message. Before sending, discover "
          "the peer via list_workers. Choose a fresh ASCII message_id. No other tools. ")
CODEX = COMMON + ("For sender host, read and perform the initial assignment. For a peer "
                  "reply, assess its reasoning in Chinese and finish without sending.")
AG = COMMON + ("Independently analyze the peer question and send one concise reply "
               "to the sender. No file changes.")


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def record(path, data):
    with path.open("x", encoding="utf8") as f:
        json.dump(data, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def codex_executable():
    bundled = Path("/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex")
    if bundled.is_file() and os.access(bundled, os.X_OK):
        return str(bundled)
    executable = shutil.which("codex")
    check(executable is not None, "Codex executable unavailable in desktop bundle and PATH")
    return executable


def command(run, *, server=SERVER, tools=TOOLS, launch_args=None):
    settings = {"command": str(LOCAL / "mcp-venv/bin/python"),
                "args": launch_args or ["-m", "multi_harness.coordinated_mailbox", "--manifest",
                         str(run / "codex.json")],
                "cwd": str(ROOT), "enabled_tools": tools,
                "default_tools_approval_mode": "prompt"}
    for name in tools:
        settings["tools." + name + ".approval_mode"] = "approve"
    cmd = [codex_executable(), "app-server"]
    for key, value in settings.items():
        cmd.extend(["-c", f"mcp_servers.{server}.{key}={json.dumps(value)}"])
    return cmd


def codex_lane(run, rpc, c, *, server=SERVER, instruction=CODEX, tools=TOOLS, launch_args=None):
    info = read(LOCAL / "codex-project.json")
    check(info["root"] == str(ROOT), "Codex project root mismatch")
    def invoke(method, params):
        if method == "turn/start":
            params = dict(params, effort="low")
        return rpc(method, params)
    adapter = CodexAdapter("local", PROJECT, str(ROOT), invoke, native_project_id=info["project_id"])
    session = attach_codex(adapter, read(run / "codex.json")["native_id"])
    principal = Principal(PROJECT, "codex")
    c.discover(principal, session)
    baseline = read(run / "codex-baseline.json")["turn"]
    last = c.db.execute(
        "SELECT a.native_turn_id FROM coord_tasks t JOIN dispatch_attempts a "
        "ON t.request_id=a.request_id WHERE t.project=? AND t.worker='codex' "
        "AND t.phase='completed' ORDER BY t.rowid DESC LIMIT 1", (PROJECT,)).fetchone()
    if last:
        baseline = last[0]

    def history():
        thread = rpc("thread/read", {"threadId": session.native_id, "includeTurns": True})["thread"]
        check(thread["projectId"] == info["project_id"] and thread["id"] == session.native_id
              and thread["cwd"] == str(ROOT) and thread["ephemeral"] is False, "Codex scope changed")
        return thread["turns"]

    def idle_history():
        turns = history()
        check(turns and turns[-1]["id"] == baseline and turns[-1]["status"] == "completed"
              and all(t["status"] in ("completed", "failed", "interrupted") for t in turns),
              "Codex history changed; inspect possible takeover")
        return [t["id"] for t in turns]

    idle_history()
    status = rpc("mcpServerStatus/list", {})
    check(not status.get("nextCursor") and any(x["name"] == server and set(x["tools"]) == set(tools)
          for x in status["data"]),
          "coordinated MCP tools unavailable")
    settings = rpc("config/read", {"cwd": str(ROOT)})["config"]["mcp_servers"][server]
    check(settings["default_tools_approval_mode"] == "prompt" and settings["tools"] ==
          {tool: {"approval_mode": "approve"} for tool in tools}, "unexpected mailbox approvals")
    if server != SERVER:
        check(settings["command"] == str(LOCAL/"mcp-venv/bin/python") and
              settings["cwd"] == str(ROOT) and set(settings["enabled_tools"]) == set(tools)
              and settings["args"] == (launch_args or ["-m","multi_harness.coordinated_mailbox","--manifest",
                                       str(run/"codex.json")]), "unexpected mailbox binding")
    rid = uuid.uuid4().hex
    record(run / ("resume-" + rid + ".json"), {"request": rid, "baseline": baseline,
                                               "session": session.native_id})
    resumed = rpc("thread/resume", {"threadId": session.native_id, "cwd": str(ROOT),
                                    "sandbox": "read-only", "approvalPolicy": "never"})
    check(resumed["thread"]["id"] == session.native_id, "unexpected resumed thread")
    guard = SessionGuard(adapter, session)
    def ready():
        idle_history()
        return adapter.status(session) == "idle"
    guard.activate(native_idle=ready(), history_reconciled=True)

    def prepare(lease):
        before = idle_history()
        cursor = rpc.event_cursor
        def observe(l, receipt):
            nonlocal baseline, cursor
            try:
                cursor, events = rpc.events_since(cursor, wait=.25)
            except EventGap:
                cursor, events = rpc.event_cursor, ()
            for _, event in events:
                params = event.get("params", {})
                if (event.get("method") == "turn/completed" and params.get("threadId") == session.native_id
                        and params["turn"]["id"] == receipt.native_turn_id):
                    if params["turn"]["status"] not in ("completed", "failed", "interrupted"):
                        raise RuntimeError("unrecognized native end")
            turns = history()
            if [t["id"] for t in turns] == before:
                return None
            check([t["id"] for t in turns] == before + [receipt.native_turn_id],
                  "unexpected concurrent Codex input")
            turn = turns[-1]
            if turn["status"] == "inProgress":
                return None
            inputs = [i for i in turn["items"] if i["type"] == "userMessage"]
            with closing(Coordination(run / "runtime.sqlite")) as ledger:
                expected = notification(ledger.store.get(principal, l.task), l.request_id,
                                        mailbox_instruction=instruction)
            check(len(inputs) == 1 and [v.get("text") for v in inputs[0]["content"]] == [expected],
                  "Codex input mismatch")
            check(all(i["type"] in ("agentMessage", "userMessage", "plan", "reasoning")
                      or (i["type"] == "mcpToolCall" and i["server"] == server and i["tool"] in tools)
                      for i in turn["items"]), "unexpected native tool")
            baseline = turn["id"]
            return TerminalEvidence(session, l.request_id, baseline, turn["status"], "native thread/read")
        return observe
    return Lane(principal, guard, ready, prepare, mailbox_instruction=instruction)


def antigravity_lane(run, c, *, server=SERVER, instruction=AG, launch_args=None, tools=TOOLS):
    mailbox = read(ROOT / ".agents/mcp_config.json")["mcpServers"][server]
    check(mailbox["command"] == str(LOCAL/"mcp-venv/bin/python") and mailbox["cwd"] == str(ROOT)
          and mailbox["args"] == (launch_args or ["-m", "multi_harness.coordinated_mailbox", "--manifest",
                                  str(run/"antigravity.json")])
          and set(mailbox["enabledTools"]) == set(mailbox["tools"]) == set(tools),
          "unexpected Antigravity mailbox configuration")
    home = Path.home() / ".gemini/antigravity"
    info = read(LOCAL / "ag-bridge-install.json")
    check(info["workspace"] == str(ROOT) and info["sidecar"] == "multi-harness-project-bridge",
          "unexpected bridge")
    bridge = FileBridge(home / "sidecar_data" / info["sidecar"] / "data", timeout=20)
    adapter = AntigravityAdapter("local", PROJECT, home / "brain", bridge)
    def scope():
        return attach_antigravity(adapter, read(run / "antigravity.json")["native_id"],
                                  project_id=info["project_id"], workspaces=[ROOT])
    session = scope()
    principal = Principal(PROJECT, "antigravity")
    c.discover(principal, session)
    guard = SessionGuard(adapter, session)
    def events():
        return load_events(LOCAL / "ag-stop-events")
    def proof(pending, rows):
        return correlated_stop(pending, rows, events(), owned=True, scope_verified=True,
                               receipt_confirmed=bridge.reconcile(pending.request_id) is not None)
    completed = c.db.execute("SELECT request_id FROM coord_tasks WHERE project=? AND "
                             "worker='antigravity' AND phase='completed' ORDER BY rowid DESC LIMIT 1",
                             (PROJECT,)).fetchone()
    old = read(run / (completed[0] + ".json" if completed else "verified.json"))
    cursor, history = adapter.read_page(session)
    last = max(i for i, m in enumerate(history) if m.role == "user")
    prior = PendingTurn(session, old["request"], old["prompt"], old["time"], frozenset())
    terminal = proof(prior, history[last:])
    check(terminal and terminal.status == "completed", "unverified Antigravity baseline")
    def ready():
        check(scope() == session and adapter.read_page(session, cursor)[0] == cursor,
              "Antigravity history changed; inspect possible takeover")
        return True
    guard.activate(native_idle=ready(), history_reconciled=True)

    def prepare(lease):
        nonlocal cursor
        with closing(Coordination(run / "runtime.sqlite")) as ledger:
            msg = ledger.store.get(principal, lease.task)
        prompt = notification(msg, lease.request_id, mailbox_instruction=instruction)
        base = frozenset(e["event_id"] for e in events())
        ready()
        pending = PendingTurn(session, lease.request_id, prompt, time.time_ns(), base)
        path = run / (lease.request_id + ".json")
        if path.exists():
            check(not path.is_symlink() and not (bridge.root / "client_intents" / path.name).exists(),
                  "unexpected prior native intent")
            previous = read(path)
            check(previous["request"] == lease.request_id and previous["prompt"] == prompt
                  and previous["offset"] == cursor.offset and previous["anchor"] == cursor.anchor,
                  "prepared input changed")
        else:
            record(path, {"request": lease.request_id, "prompt": prompt, "time": pending.submitted_ns,
                          "offset": cursor.offset, "anchor": cursor.anchor})
        rows = []
        def observe(l, receipt):
            nonlocal cursor
            cursor, batch, observed = adapter.read_observations(session, cursor)
            check(all(t.name in {"mcp_" + server + "_" + name for name in tools}
                      for t in observed), "unexpected Antigravity tool")
            rows.extend(batch)
            check(sum(m.role == "user" for m in rows) <= 1, "possible Antigravity takeover")
            evidence = proof(pending, tuple(rows))
            if evidence:
                ready()
            return evidence
        return observe
    return Lane(principal, guard, ready, prepare, mailbox_instruction=instruction)


def resume_pending(c):
    rows = c.db.execute("SELECT * FROM coord_tasks WHERE project=? ORDER BY rowid", (PROJECT,)).fetchall()
    check(1 <= len(rows) <= 3 and rows[0]["message_id"] == "root"
          and [r["worker"] for r in rows] == ["codex", "antigravity", "codex"][:len(rows)]
          and [r["parent"] for r in rows] == [None] + [r["message_id"] for r in rows[:-1]]
          and all(r["phase"] == "completed" for r in rows[:-1])
          and rows[-1]["phase"] == "pending", "only an unsubmitted tail may resume")
    check(not c.db.execute("SELECT 1 FROM coord_members WHERE project=? AND human=1", (PROJECT,)).fetchone(),
          "human takeover")
    attempts = c.db.execute("SELECT request_id,state FROM dispatch_attempts WHERE project=?", (PROJECT,)).fetchall()
    check(len(attempts) == len(rows)-1 and
          {r["request_id"] for r in rows[:-1]} == {a[0] for a in attempts if a[1]=="accepted"},
          "prior native attempts require reconciliation")
    return len(attempts)


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--authorized-once", action="store_true")
    mode.add_argument("--authorized-resume-pending", action="store_true",
                      help="Explicit authorization to continue only previously unsent work.")
    mode.add_argument("--recover-fenced", action="store_true",
                      help="Prior executor isolated. Freeze ambiguous work without launching a model.")
    args = parser.parse_args()
    os.umask(0o077)
    run = LOCAL / "p3-delivery"
    db = run / "runtime.sqlite"
    check(Path.cwd() == ROOT and run.resolve() == run and db.resolve(strict=True) == db,
          "dedicated workspace required")
    with HostLock(db) as lock, closing(Coordination(db)) as c:
        c.configure(PROJECT, parallel=2, budget=3, delegates=0, hops=2)
        for worker in ("codex", "antigravity"):
            check(not (run / (worker + ".json")).is_symlink(), "symlinked worker manifest")
            config = read(run / (worker + ".json"))
            check(config["database"] == str(db) and config["project"] == PROJECT
                  and config["worker"] == config["harness"] == worker and config["runner"] == "local",
                  "wrong native manifest")
        if args.recover_fenced:
            frozen = c.restart(PROJECT, prior_executor_fenced=True)
            print("unresolved:", len(frozen), "pending:", c.db.execute(
                "SELECT count(*) FROM coord_tasks WHERE project=? AND phase='pending'", (PROJECT,)).fetchone()[0])
            check(not frozen, "native evidence required before release")
            return
        completed = 0
        if args.authorized_resume_pending:
            completed = resume_pending(c)
        else:
            check(not c.db.execute("SELECT 1 FROM coord_tasks").fetchone(), "existing run; reconcile first")
        ag = antigravity_lane(run, c)
        with StdioRpc(command(run), str(ROOT), experimental_api=True, timeout=20) as rpc:
            cod = codex_lane(run, rpc, c)
            if args.authorized_once:
                c.seed(Principal(PROJECT, "host"), "root", "codex",
                       "请自主提出一个关于运行时异常恢复的具体技术问题，通过协调邮箱向发现的同伴发一条简短消息，"
                       "结束本轮等待自动唤醒。收到答复后独立判断该方案是否安全，中文说明理由，不再发信。")
            runtime = Runtime(db, (cod, ag), parallel=2, poll_seconds=.5,
                              lease_seconds=150, task_seconds=110)
            count = runtime.run(max_seconds=300, drain=True, held_lock=lock)
            print("terminal turns:", count)
            check(completed + count == 3 and all(r[0] == "completed" for r in c.db.execute(
                "SELECT phase FROM coord_tasks")), "incomplete exchange; inspect evidence")
    from .native_audit import main as audit
    audit()


if __name__ == "__main__":
    main()
