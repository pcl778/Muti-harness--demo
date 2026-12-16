"""Read-only audit for the three native turns. Does not start or resume a turn."""
from contextlib import closing
from dataclasses import dataclass
import re
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from .adapter import SessionRef
from .ag_completion import PendingTurn, correlated_stop
from .antigravity import AntigravityAdapter, FileBridge
from .codex_rpc import StdioRpc
from .native_runtime import LOCAL, ROOT, PROJECT, SERVER, AG, CODEX, check, read, codex_executable
from .stop_hook import load_events
from .dispatch import notification
from .message_store import Message


def ag_calls(run, session, rid, expected, terminal, *, server=SERVER, allow_prefix=False, denied_discovery=False, allowed_send_errors=()):
    home = Path.home() / ".gemini/antigravity"
    bridge = FileBridge(home / "sidecar_data/multi-harness-project-bridge/data")
    adapter = AntigravityAdapter("local", PROJECT, home / "brain", bridge)
    adapter.register(session.native_id)
    metadata = read(run / (rid + ".json"))
    check(metadata["request"] == rid and metadata["prompt"] == expected, "wrong AG input")
    path = adapter._transcript(session)
    with path.open("rb") as f:
        f.seek(metadata["offset"])
        records = []
        for line in f:
            row = json.loads(line)
            if records and row["type"] == "USER_INPUT":
                break
            records.append(row)
    check(records and records[0]["type"] == "USER_INPUT", "missing AG input")
    history = adapter.history(session)
    start = next(i for i, m in enumerate(history) if m.role == "user" and
                 m.native_id == str(records[0]["step_index"]))
    end = next((i for i in range(start+1, len(history)) if history[i].role == "user"), len(history))
    proof = correlated_stop(PendingTurn(session, rid, expected, metadata["time"], frozenset()),
                            history[start:end], load_events(LOCAL/"ag-stop-events"),
                            owned=True, scope_verified=True, receipt_confirmed=bridge.reconcile(rid) is not None)
    check(proof and proof.status == "completed" and proof.event_id == terminal["event_id"]
          and proof.input_sha256 == terminal["input_sha256"], "unverified Stop")
    return ag_tool_pairs(
        records,
        server,
        allow_prefix=allow_prefix,
        denied_discovery=denied_discovery,
        allowed_send_errors=allowed_send_errors,
    )


@dataclass(frozen=True)
class TruncatedBody:
    prefix: str
    omitted: int

    def matches(self, body):
        serialized = json.dumps(body, ensure_ascii=False).encode()
        prefix = self.prefix.encode()
        return (2045 <= len(prefix) <= 2048 and serialized.startswith(prefix)
                and len(serialized) - len(prefix) == self.omitted > 0)


def ag_tool_pairs(records, server, *, allow_prefix=False, denied_discovery=False, allowed_send_errors=()):
    calls, pending = [], []
    prefix = "mcp_" + server + "_"
    for row in records:
        if row.get("tool_calls"):
            check(row["status"] == "DONE" and not pending, "overlapping AG tool batches")
            for call in row["tool_calls"]:
                check(call["name"].startswith(prefix), "unexpected AG tool")
                tool = call["name"][len(prefix):]
                args = {}
                for key, raw in call["args"].items():
                    if key == "toolSummary":
                        continue
                    cut = re.fullmatch(r'(.+)\n<truncated ([1-9][0-9]*) bytes>',raw,re.DOTALL)
                    if cut:
                        check(allow_prefix and tool == "send_message" and key == "body"
                              and "tool_calls" in row.get("truncated_fields",[]),
                              "unverified truncated argument")
                        args[key] = TruncatedBody(cut[1],int(cut[2]))
                    else:
                        args[key] = json.loads(raw)
                pending.append(len(calls))
                calls.append((tool,args,None))
        elif row["type"] == "GENERIC":
            check(pending, "unmatched AG tool result")
            body = row["content"].split("\n",2)[2].strip()
            if row["status"] != "DONE":
                if allowed_send_errors and row["status"] == "ERROR":
                    matched_err = next(
                        (
                            err
                            for err in allowed_send_errors
                            if body == f"Encountered error in step execution: Error executing tool send_message: {err}"
                        ),
                        None,
                    )
                    if matched_err is not None:
                        send_pending = [i for i in pending if calls[i][0] == "send_message"]
                        check(len(send_pending) == 1, "ambiguous AG send_message error")
                        idx = send_pending[0]
                        pending.remove(idx)
                        calls[idx] = ("send_message", calls[idx][1], {"rejected": True, "error": matched_err})
                        continue
                expected = ("Encountered error in step execution: tool call denied by pre-tool hook: "
                            "Blocked by Multi-Harness PreToolUse policy: tool '"
                            + prefix + "list_workers' not in session allowlist")
                check(denied_discovery and row["status"] == "ERROR" and body == expected
                      and len(pending) == 1 and calls[pending[0]][0] == "list_workers",
                      "unexpected AG tool failure")
                calls[pending.pop()] = ("list_workers",{},{"denied":True})
                continue
            if body.startswith("{"):
                result = json.loads(body)
                if "sha" in result and "version" in result:
                    kind = "read_artifact" if "content" in result else "write_artifact"
                else:
                    kind = "get_message" if "body" in result else "send_message"
            else:
                result, kind = {"result":[body]}, "list_workers"
            matches = [i for i in pending if calls[i][0] == kind and
                       calls[i][1].get("message_id") == result.get("message_id")]
            check(len(matches) == 1, "ambiguous AG tool result")
            i = matches[0]
            pending.remove(i)
            calls[i] = (kind,calls[i][1],result)
    check(not pending, "missing AG result")
    return calls


def codex_calls(turn, expected, *, server=SERVER, allowed_send_errors=()):
    check(turn["status"] == "completed", "Codex turn not completed")
    inputs = [i for i in turn["items"] if i["type"] == "userMessage"]
    check(len(inputs) == 1 and [v.get("text") for v in inputs[0]["content"]] == [expected],
          "wrong Codex input")
    calls = []
    for item in turn["items"]:
        if item["type"] in ("userMessage", "agentMessage", "reasoning", "plan"):
            continue
        check(item["type"] == "mcpToolCall" and item["server"] == server, "unverified Codex call")
        res_obj = item.get("result") or {}
        is_failed = (
            item.get("status") != "completed"
            or bool(item.get("error"))
            or (isinstance(res_obj, dict) and bool(res_obj.get("isError")))
        )
        if is_failed:
            if item.get("tool") == "send_message" and allowed_send_errors:
                parts = []
                if item.get("error"):
                    parts.append(json.dumps(item["error"], ensure_ascii=False) if isinstance(item["error"], (dict, list)) else str(item["error"]))
                if isinstance(res_obj, dict):
                    for c in res_obj.get("content", ()):
                        if isinstance(c, dict) and isinstance(c.get("text"), str):
                            parts.append(c["text"])
                err_text = "\n".join(parts)
                matched_err = next((err for err in allowed_send_errors if err in err_text), None)
                if matched_err is not None:
                    calls.append(("send_message", item["arguments"], {"rejected": True, "error": matched_err}))
                    continue
            raise RuntimeError("unverified Codex call")
        result = res_obj.get("structuredContent")
        if result is None and item["tool"] in ("claim_artifact","write_artifact","read_artifact"):
            part, = res_obj["content"]
            check(part["type"] == "text","unexpected artifact result")
            result = json.loads(part["text"])
            check(type(result) is dict,"invalid artifact result")
        calls.append((item["tool"], item["arguments"], result))
    check(turn["items"][-1]["type"] == "agentMessage" and turn["items"][-1]["text"].strip(),
          "missing final Codex response")
    return calls


def verify(db, run, thread):
    db.row_factory = sqlite3.Row
    tasks = db.execute("SELECT * FROM coord_tasks WHERE project=? ORDER BY rowid", (PROJECT,)).fetchall()
    check([t["worker"] for t in tasks] == ["codex", "antigravity", "codex"]
          and [t["parent"] for t in tasks] == [None, "root", tasks[1]["message_id"]]
          and tasks[0]["message_id"] == "root", "invalid task chain")
    check(thread["projectId"] == read(LOCAL/"codex-project.json")["project_id"]
          and thread["cwd"] == str(ROOT) and thread["ephemeral"] is False, "Codex scope mismatch")
    messages = [Message(**dict(r)) for r in db.execute(
        "SELECT seq,message_id,project,sender,recipient,body,state,claim_id,deadline_ns "
        "FROM messages WHERE project=? ORDER BY seq", (PROJECT,))]
    check(len(messages) == 3 and db.execute("SELECT count(*) FROM coord_mailbox_events").fetchone()[0] == 5,
          "unexpected message or event count")
    for index, (task, msg) in enumerate(zip(tasks, messages)):
        worker, rid = task["worker"], task["request_id"]
        session = SessionRef(worker, "local", PROJECT, read(run/(worker+".json"))["native_id"])
        check(msg.message_id == task["message_id"] and msg.sender == ("host" if not index else tasks[index-1]["worker"])
              and msg.recipient == worker and task["phase"] == "completed" and msg.state == "acknowledged",
              "message route or status mismatch")
        attempt = db.execute("SELECT * FROM dispatch_attempts WHERE request_id=?", (rid,)).fetchone()
        check(attempt and attempt["state"] == "accepted" and attempt["claim_id"] == msg.claim_id
              and attempt["message_id"] == msg.message_id and attempt["project"] == PROJECT
              and attempt["native_id"] == session.native_id and attempt["harness"] == worker
              and attempt["runner"] == session.runner, "attempt mismatch")
        terminal, = db.execute("SELECT payload FROM coord_observations WHERE request_id=? "
                               "AND kind='terminal_candidate'", (rid,))
        evidence = json.loads(terminal[0])
        check(evidence["status"] == "completed", "no terminal")
        if worker == "codex":
            check(thread["id"] == session.native_id and evidence["native_turn_id"] == attempt["native_turn_id"],
                  "Codex turn mismatch")
            turn, = [t for t in thread["turns"] if t["id"] == attempt["native_turn_id"]]
            calls = codex_calls(turn, notification(msg, rid, mailbox_instruction=CODEX))
        else:
            calls = ag_calls(run, session, rid, notification(msg, rid, mailbox_instruction=AG), evidence)
        check([x[0] for x in calls] == (["get_message", "list_workers", "send_message"]
                                        if index < 2 else ["get_message"]), "wrong tool sequence")
        for name, args, result in calls:
            if name == "list_workers":
                check(result["result"] == [messages[index+1].recipient], "wrong roster")
                continue
            sending = name == "send_message"
            target = messages[index + int(sending)]
            check(args["delivery_token"] == rid and args["message_id"] == result["message_id"] == target.message_id,
                  "tool identity mismatch")
            data = args if sending else result
            check(data["recipient"] == target.recipient and data["body"] == target.body
                  and (sending or data["sender"] == target.sender), "tool payload mismatch")
            digest = sha256(target.body.encode()).hexdigest()
            event = db.execute("SELECT * FROM coord_mailbox_events WHERE project=? AND request_id=? "
                               "AND message_id=? AND operation=?", (PROJECT, rid, target.message_id,
                               "send" if sending else "read")).fetchone()
            check(event and event["actor"] == event["harness"] == worker and event["runner"] == session.runner
                  and event["source_task"] == msg.message_id and event["native_id"] == session.native_id
                  and event["body_sha256"] == digest, "mailbox event mismatch")
        print(worker, sha256(rid.encode()).hexdigest()[:12], sha256(msg.body.encode()).hexdigest()[:12])


def main():
    run = LOCAL / "p3-delivery"
    with StdioRpc([codex_executable(), "app-server"], str(ROOT), experimental_api=True) as rpc:
        thread = rpc("thread/read", {"threadId": read(run/"codex.json")["native_id"],
                                     "includeTurns": True})["thread"]
    with closing(sqlite3.connect((run/"runtime.sqlite").as_uri()+"?mode=ro", uri=True)) as db:
        verify(db, run, thread)
    print("PASS: native history, receipts, tool calls and mailbox events")


if __name__ == "__main__":
    main()
