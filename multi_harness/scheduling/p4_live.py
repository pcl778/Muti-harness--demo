"""Trusted bounded P4 live runner, detached service host, and read-only audit."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Tuple
from urllib.parse import parse_qs, urlparse
import uuid

from . import p4_engineering as eng
from .local_service import LocalTeamService, build_live_window_proposal, read_control, read_status, write_control
from .orchestrator import (
    BudgetPolicy,
    GoalPlan,
    LocalApproach,
    TaskSpec,
    TeamOrchestrator,
    goal_fingerprint,
)
from .p4_channel import (
    p4_loader_digest,
    serialize_profile,
    tool_get_message,
    tool_send_message,
)
from ..adapter import CodexAdapter, SessionRef
from ..ag_completion import PendingTurn, _matches_native_input, correlated_stop
from ..admission import Denied, encode
from ..codex_rpc import EventGap, StdioRpc
from ..dispatch import notification
from ..general_runtime import ag_adapter, bootstrap_ag, bootstrap_codex, fenced, process_start
from ..message_store import Message, Principal
from ..native_audit import TruncatedBody, ag_calls, codex_calls
from ..native_runtime import LOCAL, PROJECT, ROOT, TOOLS, check, codex_executable, command, read, record
from ..native_scope import attach_antigravity, attach_codex
from ..permission_boundary import NativePermissionProfile, PermissionScope, observe_native_permissions
from ..project_mailbox import HOME as CHANNEL_HOME, SERVER, channel_tools, configured, launch, loader_digest
from ..registry import AdapterRegistry, Scope
from ..runtime import HostLock
from ..session_guard import SessionGuard, TerminalEvidence
from ..stop_hook import load_events
from ..team_workspace import RoleSpec

P4_RUNS = LOCAL / "p4-runs"
DEFAULT_TOOLS = tuple(TOOLS)
DELEGATION = "bounded_delegation"
HANDOFF_EPOCH = "control_handoff_epoch"
A09_PEER = "a09_peer_budget"
A09_DELEGATE = "a09_delegate_budget"
A09_CONCURRENCY = "a09_concurrency_budget"
DETACHED_DISCONNECT = "detached_disconnect"
_EXPECTED_STALE_ERRORS = {
    "stale_get_message": "stale assignment or superseded delivery",
    "stale_send_message": "stale assignment or superseded delivery",
    "stale_verify_epoch": "stale or mismatched assignment epoch",
    "stale_dispatch_prepare": "stale assignment or superseded delivery",
}
_EXPECTED_INFLIGHT_HANDOFF_ERROR = "cannot handoff task with pending, in-flight, or unknown delivery"
CONTROL_PROFILES = (
    "default",
    "control_rebalance",
    "control_stop",
    DELEGATION,
    eng.PROFILE,
    HANDOFF_EPOCH,
    eng.FALLBACK_PROFILE,
    A09_PEER,
    A09_DELEGATE,
    A09_CONCURRENCY,
    DETACHED_DISCONNECT,
)
INIT_TURNS = 2
LIVE_TASK_SECONDS = 110
LIVE_LEASE_SECONDS = 150


def _p4_sources() -> Dict[str, str]:
    files = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT / "multi_harness").glob("*.py"))}
    for p in sorted((ROOT / "multi_harness" / "scheduling").glob("*.py")):
        files[f"scheduling/{p.name}"] = hashlib.sha256(p.read_bytes()).hexdigest()
    return files


def p4_loader_ready() -> bool:
    """Verify Antigravity's live mh_team MCP server process matches current P4 loader source digest."""
    expected = launch("antigravity")
    if not CHANNEL_HOME.is_dir():
        return False
    expected_p4 = p4_loader_digest()
    expected_p3 = loader_digest()
    for file in CHANNEL_HOME.glob("loader-*.json"):
        loader = read(file)
        if loader.get("worker") != "antigravity":
            continue
        pid, parent = loader.get("pid"), loader.get("parent")
        if type(pid) is not int or type(parent) is not int or min(pid, parent) <= 0:
            continue
        proc = subprocess.run(
            ["ps", "-ww", "-p", str(pid), "-o", "ppid=,command="],
            capture_output=True,
            text=True,
            timeout=3,
        ).stdout.strip().split(None, 1)
        owner = subprocess.run(
            ["ps", "-p", str(parent), "-o", "comm="],
            capture_output=True,
            text=True,
            timeout=3,
        ).stdout.strip()
        if (
            proc == [str(parent), " ".join([expected["command"]] + expected["args"])]
            and Path(owner).name == "language_server"
            and "Antigravity.app" in Path(owner).parts
            and loader.get("source") == expected_p3
            and loader.get("p4_source") == expected_p4
        ):
            return True
    return False


def p4_mailbox_instruction(worker_role_hint: str, *, control: bool = False) -> str:
    """Protocol-only instruction for P4 mh_team turns; never hardcodes peer message content."""
    send_id = "message_id" if control else "fresh_ascii_message_id"
    return (
        f"P4 Multi-Harness collaboration ({worker_role_hint}). Use ONLY {SERVER}. "
        "First call get_message(message_id, delivery_token, page=0) to read your assigned message. "
        "Only when your host-assigned objective explicitly asks for peer review/coordination, "
        f"call list_workers(delivery_token) once and send_message(recipient, {send_id}, body, delivery_token) at most once. "
        "If sender is a peer (inbound review/coordination message), review and reply concisely in Chinese without sending another message unless explicitly required. "
        "Never modify unauthorized files or invoke extra tools. Finish promptly."
    )


def _control_instruction(profile: str, role: str) -> str:
    if profile in (eng.PROFILE, eng.FALLBACK_PROFILE):
        base_eng = (
            f"Use ONLY {SERVER}. First call get_message(message_id, delivery_token, page=0) once. "
            "Copy delivery_token exactly from the notification JSON for each call, never echo it. "
            "For build: claim_artifact(delivery_token), then write_artifact(delivery_token, expected_version=0, content). "
            "Use only the permitted Python subset. For review or consume: call read_artifact(delivery_token) once. "
            "Review: return only JSON with version, sha256 (copy sha verbatim), verdict (approved or changes_requested), "
            "and summary. Consume: return only JSON with version, sha256 (copy sha verbatim), result (integer array). "
            "Never use other tools, paths or shell. Stop on error, no retries."
        )
        if profile == eng.FALLBACK_PROFILE:
            return base_eng + (
                " If the build notification says Primary approach (OrderedDict/import), do NOT call claim_artifact or write_artifact; "
                'return ONLY JSON {"approach":"primary","feasible":false,"reason":"<short constraint>"}.'
            )
        return base_eng
    if profile in (DELEGATION, A09_DELEGATE):
        return (
            f"Use only {SERVER}. Call get_message(message_id, delivery_token, page=0) once, "
            "copying both fields exactly from the notification JSON. Never echo the token. "
            "No other tools, retries or file changes. Return the requested JSON only. "
            "delegate_task is a proposal in the final response, not a tool."
        )
    if profile in (HANDOFF_EPOCH, A09_CONCURRENCY, DETACHED_DISCONNECT):
        return (
            f"Use ONLY {SERVER}. Call get_message(message_id, delivery_token, page=0) once, "
            "copying both fields exactly from the notification JSON. Never echo the token. "
            "Do NOT call list_workers or send_message. Reply concisely in Chinese (under 80 chars). No retries."
        )
    base = p4_mailbox_instruction(role, control=profile != "default")
    if profile == "default":
        return base
    copy_hint = (
        " For get_message, copy message_id and delivery_token exactly from the notification JSON."
        " For send_message, use a new unique ASCII value for message_id, never the incoming ID."
    )
    if role == "antigravity-lead":
        copy_hint += " Silently check the token's 32 hexadecimal characters in four groups of 8."
    return base + copy_hint + (
        " Use the token unbroken only in delivery_token. Never echo it. "
        "On tool error stop, report the reason without credentials and do not retry."
    )


def _default_tasks_payload(goal: str, tools: Tuple[str, ...]) -> Dict[str, Any]:
    tool_list = sorted(tools)
    return {
        "roles": [
            {
                "role_id": "designer_a",
                "responsibilities": "Propose module A specification and coordinate peer review via mh_team",
                "allowed_tools": tool_list,
                "allowed_paths": [],
                "allow_write": False,
                "requires_independent_review": False,
            },
            {
                "role_id": "designer_b",
                "responsibilities": "Propose complementary module B specification in parallel",
                "allowed_tools": tool_list,
                "allowed_paths": [],
                "allow_write": False,
                "requires_independent_review": False,
            },
        ],
        "tasks": [
            {
                "task_id": "task_a",
                "role_id": "designer_a",
                "objective": f"{goal} — 负责模块 A 设计与校验边界，并在需要时通过 {SERVER} 与同伴协商",
                "required_limits": [],
                "required_tools": ["get_message", "list_workers", "send_message"],
                "dependencies": [],
                "require_independent_review": False,
                "approaches": [
                    {
                        "approach_id": "primary_a",
                        "summary": "primary design A",
                        "body": f"{goal}：请作为模块 A 负责人提出输入输出契约与边界检查方案，并用 {SERVER} 向同伴发起一次简短复核请求。",
                    },
                    {
                        "approach_id": "fallback_a",
                        "summary": "fallback design A",
                        "body": f"{goal}：主方案受阻时，请提出最小只读替代校验方案并汇报。",
                    },
                ],
                "max_attempts": 2,
                "kind": "root",
            },
            {
                "task_id": "task_b",
                "role_id": "designer_b",
                "objective": f"{goal} — 负责互补模块 B 设计与集成校验方案",
                "required_limits": [],
                "required_tools": ["get_message"],
                "dependencies": [],
                "require_independent_review": False,
                "approaches": [
                    {
                        "approach_id": "primary_b",
                        "summary": "primary design B",
                        "body": f"{goal}：请作为互补模块 B 负责人独立提出校验规则与异常边界，完成后用中文简要总结。",
                    },
                    {
                        "approach_id": "fallback_b",
                        "summary": "fallback design B",
                        "body": f"{goal}：主方案受阻时，请给出最小替代校验规则并总结。",
                    },
                ],
                "max_attempts": 2,
                "kind": "root",
            },
        ],
    }


def build_goal_plan(request: Mapping[str, Any], *, deadline_ns: int) -> GoalPlan:
    project = request["project"]
    if request.get("profile") == eng.PROFILE:
        eng.validate_request(request)
        return eng.engineering_plan(project, deadline_ns, live=True)
    if request.get("profile") == eng.FALLBACK_PROFILE:
        eng.validate_fallback_request(request)
        return eng.fallback_plan(project, deadline_ns, live=True)
    tools = frozenset(request["tools"])
    project_scope = PermissionScope(project, tools, frozenset(), False)
    roles = tuple(
        RoleSpec(
            project=project,
            role_id=r["role_id"],
            responsibilities=r["responsibilities"],
            allowed_tools=frozenset(r["allowed_tools"]),
            allowed_paths=frozenset(r["allowed_paths"]),
            allow_write=bool(r["allow_write"]),
            requires_independent_review=bool(r["requires_independent_review"]),
        )
        for r in request["roles"]
    )
    tasks = tuple(
        TaskSpec(
            task_id=t["task_id"],
            role_id=t["role_id"],
            objective=t["objective"],
            task_scope=PermissionScope(
                project,
                frozenset(t["allowed_tools"]) if request.get("profile") in (DELEGATION, A09_DELEGATE) else tools,
                frozenset(t.get("allowed_paths", ())),
                bool(t.get("allow_write", False)),
                role=t["role_id"],
                task_id=t["task_id"],
            ),
            required_limits=frozenset(t.get("required_limits", ())),
            required_tools=frozenset(t.get("required_tools", ())),
            dependencies=tuple(t.get("dependencies", ())),
            require_independent_review=bool(t.get("require_independent_review", False)),
            expected_artifact_id=t.get("expected_artifact_id"),
            approaches=tuple(LocalApproach(**ap) for ap in t["approaches"]),
            max_attempts=int(t.get("max_attempts", 1)),
            preferred_worker=t.get("preferred_worker"),
            kind=t.get("kind", "root"),
            parent_task_id=t.get("parent_task_id"),
        )
        for t in request["tasks"]
    )
    b = request["bounds"]
    budget = BudgetPolicy(
        parallel=int(b["parallel"]),
        max_turns=int(b["max_turns"]),
        max_peer_messages=int(b["max_peer_messages"]),
        max_delegates=int(b["max_delegates"]),
        max_hops=2,
        max_substitutions=0 if request.get("profile") in (DELEGATION, HANDOFF_EPOCH, A09_PEER, A09_DELEGATE, A09_CONCURRENCY, DETACHED_DISCONNECT) else 1,
        deadline_ns=deadline_ns,
        provider_cost_policy="unverifiable_soft",
        operator_declared_cost_note=(
            "Codex lead; AG support; provider cost/tokens unobservable"
            if request.get("profile") in (DELEGATION, A09_DELEGATE) else
            "Codex low-quota support; AG primary; provider cost/tokens unobservable"
        ),
    )
    return GoalPlan(
        project=project,
        host_worker="host",
        goal_summary=request["goal"],
        project_scope=project_scope,
        budget=budget,
        roles=roles,
        tasks=tasks,
    )


def _tasks_payload(profile: str, goal: str, tools: Tuple[str, ...]) -> Dict[str, Any]:
    check(profile in CONTROL_PROFILES, f"unsupported P4 profile: {profile}")
    if profile == eng.PROFILE:
        return eng.payload(PROJECT)
    if profile == eng.FALLBACK_PROFILE:
        return eng.fallback_payload(PROJECT)
    if profile == "default":
        return _default_tasks_payload(goal, tools)
    if profile in (DELEGATION, A09_DELEGATE):
        role = dict(role_id="validator", responsibilities="Read-only integer normalization check",
                    allowed_tools=["get_message"], allowed_paths=[], allow_write=False,
                    requires_independent_review=False)
        def task(tid, body, **extra):
            return dict(task_id=tid, role_id="validator", objective=body, allowed_tools=["get_message"],
                        required_tools=["get_message"], max_attempts=1, require_independent_review=False,
                        approaches=[dict(approach_id=tid, summary=tid, body=body)], **extra)

        return {"roles": [role], "tasks": [
            task("design", f"{goal}。为整数去重升序模块设计一组边界输入。选取4至8个[-100,100]整数，含负数、零、正数和重复项。"
                 '如同意委托副手验证，仅返回JSON对象，字段为 delegate_task（值为"verify"）、target（值为"antigravity"）、values（整数数组）。',
                 kind="root"),
            task("verify", "仅对下面的整数数组去重并升序排列，最终仅回复JSON整数数组，不要调用其他工具。",
                 kind="delegate", parent_task_id="design", dependencies=["design"]),
        ]}
    tool_list = sorted(tools)
    role = {
        "role_id": "ctrl_worker",
        "responsibilities": "Execute read-only control-plane validation step via mh_team",
        "allowed_tools": tool_list,
        "allowed_paths": [],
        "allow_write": False,
        "requires_independent_review": False,
    }
    if profile == HANDOFF_EPOCH:
        return {
            "roles": [role],
            "tasks": [
                {
                    "task_id": "task_1",
                    "role_id": "ctrl_worker",
                    "objective": f"{goal} — 跨代次安全换岗验证任务（仅 get_message）",
                    "required_limits": [],
                    "required_tools": ["get_message"],
                    "dependencies": [],
                    "require_independent_review": False,
                    "approaches": [
                        {
                            "approach_id": "handoff_r1",
                            "summary": "handoff epoch ack",
                            "body": f"{goal}：请仅调用 get_message 读取本任务后用中文简要确认（不超过80字），不要调用 list_workers 或 send_message。",
                        }
                    ],
                    "max_attempts": 2,
                    "kind": "root",
                }
            ],
        }
    if profile == A09_PEER:
        return {
            "roles": [role],
            "tasks": [
                {
                    "task_id": "probe_peer",
                    "role_id": "ctrl_worker",
                    "objective": f"{goal} — 有效票据超消息预算拒绝探针",
                    "required_limits": [],
                    "required_tools": ["get_message"],
                    "dependencies": [],
                    "require_independent_review": False,
                    "approaches": [
                        {
                            "approach_id": "a09_peer_1",
                            "summary": "over-peer-message probe",
                            "body": f"{goal}：请先调用 get_message 读取本任务，再调用 list_workers，再调用一次 send_message 向同伴发送简短确认（预期命中 peer message budget exhausted 拒绝；收到错误后严禁重试，直接用中文如实汇报拒绝原因并结束）。",
                        }
                    ],
                    "max_attempts": 1,
                    "kind": "root",
                }
            ],
        }
    if profile == A09_CONCURRENCY:
        return {
            "roles": [role],
            "tasks": [
                {
                    "task_id": tid,
                    "role_id": "ctrl_worker",
                    "objective": f"{goal} — 串行并发槽任务 {tid}",
                    "required_limits": [],
                    "required_tools": ["get_message"],
                    "dependencies": [],
                    "require_independent_review": False,
                    "approaches": [
                        {
                            "approach_id": f"slot_{idx}",
                            "summary": f"concurrency slot {idx}",
                            "body": f"{goal}：请仅调用 get_message 读取本任务 {tid} 后用中文简要确认（不超过80字），不要调用 list_workers 或 send_message。",
                        }
                    ],
                    "max_attempts": 1,
                    "kind": "root",
                }
                for idx, tid in enumerate(("slot_1", "slot_2"), start=1)
            ],
        }
    if profile == DETACHED_DISCONNECT:
        return {
            "roles": [role],
            "tasks": [
                {
                    "task_id": "wave_1",
                    "role_id": "ctrl_worker",
                    "objective": f"{goal} — 断连前 Wave 1 任务",
                    "required_limits": [],
                    "required_tools": ["get_message"],
                    "dependencies": [],
                    "require_independent_review": False,
                    "approaches": [
                        {
                            "approach_id": "disc_w1",
                            "summary": "pre-disconnect wave 1",
                            "body": f"{goal}：请仅调用 get_message 读取本任务 wave_1 后用中文简要确认（不超过80字），不要调用 list_workers 或 send_message。",
                        }
                    ],
                    "max_attempts": 1,
                    "kind": "root",
                },
                {
                    "task_id": "wave_2",
                    "role_id": "ctrl_worker",
                    "objective": f"{goal} — 上层断连后继续执行 Wave 2 任务",
                    "required_limits": [],
                    "required_tools": ["get_message"],
                    "dependencies": ["wave_1"],
                    "require_independent_review": False,
                    "approaches": [
                        {
                            "approach_id": "disc_w2",
                            "summary": "post-disconnect wave 2",
                            "body": f"{goal}：请仅调用 get_message 读取本任务 wave_2 后用中文简要确认（不超过80字），不要调用 list_workers 或 send_message。",
                        }
                    ],
                    "max_attempts": 1,
                    "kind": "root",
                },
            ],
        }
    if profile == "control_rebalance":
        tasks = [
            {
                "task_id": "task_1",
                "role_id": "ctrl_worker",
                "objective": f"{goal} — Wave 1 只读确认（仅 get_message，勿发同伴消息）",
                "required_limits": [],
                "required_tools": ["get_message"],
                "dependencies": [],
                "require_independent_review": False,
                "approaches": [
                    {
                        "approach_id": "ctrl_r1",
                        "summary": "wave 1 read-only ack",
                        "body": f"{goal}：请仅调用 get_message 读取本任务后用中文简要确认就绪（不超过80字），不要调用 list_workers 或 send_message。",
                    }
                ],
                "max_attempts": 1,
                "kind": "root",
            },
            {
                "task_id": "task_2",
                "role_id": "ctrl_worker",
                "objective": f"{goal} — Wave 2 切换后验证有效票据超轮次拒绝",
                "required_limits": [],
                "required_tools": ["get_message"],
                "dependencies": ["task_1"],
                "require_independent_review": False,
                "approaches": [
                    {
                        "approach_id": "ctrl_r2",
                        "summary": "wave 2 over-turn send probe",
                        "body": f"{goal}：请先调用 get_message 读取本任务，再调用 list_workers，再调用一次 send_message 向同伴发送简短确认（预期命中 turn budget exhausted 拒绝；收到错误后严禁重试，直接用中文如实汇报拒绝原因并结束）。",
                    }
                ],
                "max_attempts": 1,
                "kind": "root",
            },
            {
                "task_id": "task_3",
                "role_id": "ctrl_worker",
                "objective": f"{goal} — 轮次耗尽边界占位任务（预期拒派）",
                "required_limits": [],
                "required_tools": ["get_message"],
                "dependencies": ["task_2"],
                "require_independent_review": False,
                "approaches": [
                    {
                        "approach_id": "ctrl_r3",
                        "summary": "budget boundary placeholder",
                        "body": f"{goal}：仅作预算上限拒派边界占位。",
                    }
                ],
                "max_attempts": 1,
                "kind": "root",
            },
        ]
        return {"roles": [role], "tasks": tasks}
    # profile == "control_stop"
    tasks = [
        {
            "task_id": "task_1",
            "role_id": "ctrl_worker",
            "objective": f"{goal} — Wave 1 验证有效票据超消息拒绝（之后暂停并停止）",
            "required_limits": [],
            "required_tools": ["get_message"],
            "dependencies": [],
            "require_independent_review": False,
            "approaches": [
                {
                    "approach_id": "ctrl_s1",
                    "summary": "wave 1 over-peer-message probe",
                    "body": f"{goal}：请先调用 get_message 读取本任务，再调用 list_workers，再调用一次 send_message 向同伴发送简短确认（预期命中 peer message budget exhausted 拒绝；收到错误后严禁重试，直接用中文如实汇报拒绝原因并结束）。",
                }
            ],
            "max_attempts": 1,
            "kind": "root",
        },
        {
            "task_id": "task_2",
            "role_id": "ctrl_worker",
            "objective": f"{goal} — 暂停停止后未派发边界任务（预期永不派发）",
            "required_limits": [],
            "required_tools": ["get_message"],
            "dependencies": ["task_1"],
            "require_independent_review": False,
            "approaches": [
                {
                    "approach_id": "ctrl_s2",
                    "summary": "post-stop unscheduled placeholder",
                    "body": f"{goal}：仅作停止后未派发验证占位。",
                }
            ],
            "max_attempts": 1,
            "kind": "root",
        },
    ]
    return {"roles": [role], "tasks": tasks}


def _delegation_output(tid: str, text: str):
    def unique_fields(items):
        check(len(dict(items)) == len(items), "duplicate delegation field")
        return dict(items)

    check(isinstance(text, str) and 0 < len(text.encode()) <= 512, "invalid delegation output size")
    value = json.loads(text, object_pairs_hook=unique_fields)
    if tid == "design":
        check(isinstance(value, dict) and set(value) == {"delegate_task", "target", "values"}
              and value["delegate_task"] == "verify" and value["target"] == "antigravity",
              "unexpected delegation proposal")
        values = value["values"]
    else:
        check(tid == "verify", "unknown delegation task")
        values = value
    check(type(values) is list and 3 <= len(values) <= 8
          and all(type(n) is int and -100 <= n <= 100 for n in values), "invalid delegation integers")
    if tid == "design":
        check(min(values) < 0 < max(values) and 0 in values and len(set(values)) < len(values),
              "missing boundary cases")
    return value


def _delegation_digest(tid, rid, output):
    return hashlib.sha256(encode([tid, rid, output]).encode()).hexdigest()


def _ag_final_text(run_dir, session, rid):
    meta = read(run_dir / f"{rid}.json")
    check(meta["request"] == rid, "wrong delegation input")
    adapter, _ = ag_adapter()
    adapter.register(session.native_id)
    with adapter._transcript(session).open("rb") as f:
        f.seek(meta["offset"])
        first = json.loads(f.readline())
        check(first["type"] == "USER_INPUT" and _matches_native_input(first["content"], meta["prompt"]), "AG input mismatch")
        reply = None
        for line in f:
            row = json.loads(line)
            if row["type"] == "USER_INPUT":
                break
            if row["type"] == "PLANNER_RESPONSE" and row.get("status") == "DONE":
                reply = row.get("content")
    return reply


def _ag_delegation_reply(run_dir, session, rid):
    return _delegation_output("verify", _ag_final_text(run_dir, session, rid))


def _engineering_reply(text):
    def unique_fields(items):
        check(len(dict(items)) == len(items), "duplicate engineering field")
        return dict(items)
    check(isinstance(text, str) and 0 < len(text.encode()) <= 1800, "invalid engineering reply")
    reply = json.loads(text, object_pairs_hook=unique_fields)
    check(isinstance(reply, dict), "engineering JSON object required")
    return reply


def _codex_delegation_reply(turn):
    check(turn["status"] == "completed" and turn["items"][-1]["type"] == "agentMessage",
          "missing delegation proposal")
    return _delegation_output("design", turn["items"][-1]["text"])


def _read_delegation_turn(rpc, session, turn_id):
    check(rpc is not None, "missing native delegation reader")
    thread = rpc("thread/read", {"threadId": session.native_id, "includeTurns": True})["thread"]
    check(thread["id"] == session.native_id and thread["turns"][-1]["id"] == turn_id,
          "wrong delegation turn")
    return thread["turns"][-1]


def _accept_delegation(orch, tid, row, sessions, read_output):
    project = orch.plan.project
    worker = "codex" if tid == "design" else "antigravity"
    ct = orch.coord._task(project, row["active_coord_msg_id"])
    check(row["active_worker"] == ct["worker"] == worker and ct["phase"] == "completed",
          "wrong delegation worker or phase")
    rid = ct["request_id"]
    attempt = orch.coord._one("SELECT * FROM dispatch_attempts WHERE request_id=?", rid)
    check(attempt and attempt["state"] == "accepted" and attempt["harness"] == worker
          and attempt["native_id"] == sessions[worker].native_id,
          "unverified delegation dispatch")
    output = read_output(tid, rid, attempt["native_turn_id"])
    if tid == "verify":
        body = orch.coord.store.get(Principal(project, worker), ct["message_id"]).body
        values = json.loads(body.splitlines()[-1])
        check(output == sorted(set(values)), "incorrect normalization result")
    orch.accept_task(tid, test_evidence_sha256=_delegation_digest(tid, rid, output))
    if tid == "design":
        orch.propose_delegation(
            parent_task_id=tid, child_task_id="verify",
            parent_worker=Principal(project, worker), parent_session=sessions[worker],
            target_worker=Principal(project, "antigravity"), target_session=sessions["antigravity"],
            body=orch.tasks["verify"].approaches[0].body + "\n" + encode(output["values"]),
        )


def _check_delegation_request(request):
    b = request["bounds"]
    check(all(type(b[k]) is int for k in ("sessions", "max_turns", "max_peer_messages", "max_delegates",
                                         "parallel", "retries", "max_seconds"))
          and (b["sessions"], b["max_turns"], b["max_peer_messages"], b["max_delegates"],
           b["parallel"], b["retries"]) == (2, 4, 0, 1, 1, 0) and 10 <= b["max_seconds"] <= 300,
          "invalid bounded delegation budget")
    payload = _tasks_payload(DELEGATION, request["goal"], DEFAULT_TOOLS)
    check(request["project"] == PROJECT and request["tools"] == b["allowed_tools"] == list(DEFAULT_TOOLS)
          and request["roles"] == payload["roles"] and request["tasks"] == payload["tasks"],
          "invalid bounded delegation scope")


_W2C_BOUNDS = {
    HANDOFF_EPOCH: (2, 4, 0, 0, 1, 0),
    A09_PEER: (2, 4, 0, 0, 1, 0),
    A09_DELEGATE: (2, 4, 0, 0, 1, 0),
    A09_CONCURRENCY: (2, 4, 0, 0, 1, 0),
    DETACHED_DISCONNECT: (2, 4, 0, 0, 1, 0),
}


def _check_w2c_request(profile: str, request: Mapping[str, Any]) -> None:
    expected = _W2C_BOUNDS[profile]
    b = request["bounds"]
    check(
        all(type(b[k]) is int for k in ("sessions", "max_turns", "max_peer_messages", "max_delegates",
                                        "parallel", "retries", "max_seconds"))
        and (b["sessions"], b["max_turns"], b["max_peer_messages"], b["max_delegates"],
             b["parallel"], b["retries"]) == expected
        and 10 <= b["max_seconds"] <= 300,
        f"invalid {profile} budget",
    )
    payload = _tasks_payload(profile, request["goal"], DEFAULT_TOOLS)
    check(
        request["project"] == PROJECT
        and request["tools"] == b["allowed_tools"] == list(DEFAULT_TOOLS)
        and request["roles"] == payload["roles"]
        and request["tasks"] == payload["tasks"],
        f"invalid {profile} scope",
    )


def prepare_run(
    goal: str,
    *,
    runs_dir: Path = P4_RUNS,
    sessions: int = 2,
    max_turns: int = 8,
    max_peer_messages: int = 4,
    max_delegates: int = 1,
    max_seconds: int = 300,
    parallel: int = 2,
    retries: int = 0,
    profile: str = "default",
    tools: Tuple[str, ...] = DEFAULT_TOOLS,
    config_fn: Callable[[], dict] = configured,
) -> Tuple[Path, str, Dict[str, Any]]:
    """Create a new isolated P4 run request and operator-approval summary without starting any model."""
    check(type(goal) is str and bool(goal.strip()) and len(encode(goal).encode("utf-8")) <= 1024, "invalid P4 goal")
    check(profile in CONTROL_PROFILES, f"unsupported P4 profile: {profile}")
    check(sessions == 2 and 2 <= max_turns <= 8 and 0 <= max_peer_messages <= 4 and 0 <= max_delegates <= 1, "exceeds initial P4 budget")
    check(1 <= parallel <= 2 and 10 <= max_seconds <= 300 and retries == 0, "invalid P4 bounds")
    cfg = config_fn()
    if profile in (eng.PROFILE, eng.FALLBACK_PROFILE):
        check(tools == DEFAULT_TOOLS or tuple(tools) == tuple(sorted(eng.BUILD)), "unexpected engineering tools")
        tools = tuple(sorted(eng.BUILD))
    runs_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    run_id = uuid.uuid4().hex
    run_dir = runs_dir / run_id
    proposal = build_live_window_proposal(
        project=PROJECT,
        goal_summary=goal.strip(),
        sessions=sessions,
        max_turns=max_turns,
        max_peer_messages=max_peer_messages,
        max_delegates=max_delegates,
        max_seconds=max_seconds,
        parallel=parallel,
        retries=retries,
        allowed_tools=tools,
    )
    if profile != "default":
        proposal["profile"] = profile
    payload = _tasks_payload(profile, goal.strip(), tools)
    request = {
        "schema": "p4_live_request_v1",
        "run": run_id,
        "project": PROJECT,
        "goal": goal.strip(),
        "config": cfg,
        "files": _p4_sources(),
        "p4_loader_digest": p4_loader_digest(),
        "tools": list(tools),
        "bounds": proposal["bounds"],
        "roles": payload["roles"],
        "tasks": payload["tasks"],
        "unverifiable_provider_metrics": proposal["unverifiable_provider_metrics"],
    }
    if profile != "default":
        request["profile"] = profile
    if profile == DELEGATION:
        _check_delegation_request(request)
    elif profile in _W2C_BOUNDS:
        _check_w2c_request(profile, request)
    if profile == eng.PROFILE:
        request.update(payload)
        eng.validate_request(request)
    elif profile == eng.FALLBACK_PROFILE:
        request.update(payload)
        eng.validate_fallback_request(request)
    run_dir.mkdir(mode=0o700)
    record(run_dir / "request.json", request)
    approval = hashlib.sha256((run_dir / "request.json").read_bytes()).hexdigest()
    return run_dir, approval, proposal


def validate_run_request(
    run_dir: Path,
    approval: str,
    *,
    approve_channel_tools: bool,
    configured_fn: Callable[[], dict] = configured,
    verify_sources: bool = True,
) -> Tuple[Dict[str, Any], bool]:
    """Fail-closed validation of approval, config, sources, loader digest, and pause/resume state."""
    check(approve_channel_tools is True, "explicit channel tool approval required")
    check(run_dir.resolve(strict=True) == run_dir and not run_dir.is_symlink(), "unsafe run_dir")
    req_bytes = (run_dir / "request.json").read_bytes()
    check(hashlib.sha256(req_bytes).hexdigest() == approval, "operator approval mismatch")
    request = json.loads(req_bytes)
    if request.get("profile") == eng.PROFILE:
        check(request["project"] == PROJECT, "engineering project mismatch")
        eng.validate_request(request)
    elif request.get("profile") == eng.FALLBACK_PROFILE:
        check(request["project"] == PROJECT, "engineering project mismatch")
        eng.validate_fallback_request(request)
    if request.get("profile") == DELEGATION:
        _check_delegation_request(request)
    elif request.get("profile") in _W2C_BOUNDS:
        _check_w2c_request(request["profile"], request)
    check(request.get("run") == run_dir.name, "run id mismatch")
    check(request.get("config") == configured_fn(), "channel configuration drift")
    if verify_sources:
        check(
            request.get("files") == _p4_sources() and request.get("p4_loader_digest") == p4_loader_digest(),
            "source or loader digest drift",
        )
    check(not (run_dir / "closed.json").exists() and not (run_dir / "spent.json").exists(), "run already finalized; replay forbidden")

    resuming = (run_dir / "started.json").exists()
    if resuming:
        check((run_dir / "paused.json").is_file() and (run_dir / "paused-grant.json").is_file(), "unpaused started run cannot replay")
        start = read(run_dir / "started.json")
        check(time.time_ns() < int(start["end_ns"]), "approved P4 window expired")
        ctrl = read_control(run_dir / "runtime.sqlite")
        check(ctrl is not None and ctrl.get("action") == "resume", "resume control action required before continuing paused run")
    return request, resuming


def run_a09_entry_negatives(
    orch: TeamOrchestrator,
    *,
    run_dir: Path,
    worker_harness: str = "antigravity",
    grant: Optional[Mapping[str, Any]] = None,
    configured_fn: Callable[[], dict] = configured,
) -> Dict[str, Any]:
    """Execute A09 negative checks through real P4 entrypoints (no native turns/side effects)."""
    results: Dict[str, Any] = {"checks": []}

    first_tid = orch.plan.tasks[0].task_id
    blocked_decision = orch.resources.select_candidate(
        project=orch.plan.project,
        task_id=first_tid,
        role_id=orch.tasks[first_tid].role_id,
        project_scope=orch.plan.project_scope,
        task_scope=orch.tasks[first_tid].task_scope,
        required_limits=("antigravity.sandbox.read_only", "codex.provider_cost.hard_cap"),
        required_tools=("get_message",),
        registry=orch.registry,
        observe_profile=orch.observe_profile,
        actor="a09_entry_check",
    )
    check(blocked_decision.selected_worker is None and len(blocked_decision.rejections) >= 1, "expected A09 hard limit block")
    results["checks"].append(
        {
            "id": "a09_unverified_hard_limit",
            "blocked": True,
            "rejections": [r.category for r in blocked_decision.rejections],
        }
    )

    usage = orch.budget_usage()
    unverifiable = usage["unverifiable_metrics"]
    check(
        unverifiable["provider_cost_usd"]["observable"] is False
        and unverifiable["provider_cost_usd"]["enforced"] is False
        and unverifiable["provider_tokens"]["observable"] is False
        and unverifiable["provider_tokens"]["enforced"] is False,
        "provider metrics must declare unobservable/unenforced",
    )
    results["checks"].append({"id": "a09_unverifiable_provider_metrics", "declared": unverifiable})

    if grant is not None:
        before_usage = orch.budget_usage()
        before_tasks = len(orch.all_task_states())
        before_events = len(orch.coord.db.execute("SELECT 1 FROM coord_mailbox_events WHERE project=?", (orch.plan.project,)).fetchall())
        rejected = False
        try:
            tool_get_message(
                worker_harness,
                "nonexistent_msg",
                "0" * 32,
                grant=grant,
                configured_fn=configured_fn,
            )
        except Exception:
            rejected = True
        after_tasks = len(orch.all_task_states())
        after_events = len(orch.coord.db.execute("SELECT 1 FROM coord_mailbox_events WHERE project=?", (orch.plan.project,)).fetchall())
        check(
            rejected and orch.budget_usage() == before_usage and after_tasks == before_tasks and after_events == before_events,
            "invalid p4_channel token caused side effects",
        )
        results["checks"].append(
            {
                "id": "a09_p4_channel_invalid_token_rejected",
                "blocked": True,
                "side_effect_free": True,
            }
        )

    out_path = run_dir / "a09-negatives.json"
    if not out_path.exists():
        record(out_path, results)
    return results


def make_live_codex_bindings(
    run_dir: Path,
    rpc: StdioRpc,
    session: SessionRef,
    start: Mapping[str, Any],
    *,
    server: str = SERVER,
    tools: Tuple[str, ...] = DEFAULT_TOOLS,
    instruction: Optional[str] = None,
) -> Tuple[CodexAdapter, SessionGuard, NativePermissionProfile, Callable[[str, SessionGuard, Dict[str, Any]], Callable[[Any], Any]], str]:
    info = read(LOCAL / "codex-project.json")
    check(info["root"] == str(ROOT), "Codex project root mismatch")

    def invoke(method: str, params: dict) -> dict:
        if method == "turn/start":
            params = dict(params, effort="low")
        return rpc(method, params)

    adapter = CodexAdapter("local", PROJECT, str(ROOT), invoke, native_project_id=info["project_id"])
    bound = attach_codex(adapter, session.native_id)
    check(bound == session, "Codex session mismatch")
    resumed = rpc(
        "thread/resume",
        {"threadId": session.native_id, "cwd": str(ROOT), "sandbox": "read-only", "approvalPolicy": "never"},
    )
    check(resumed["thread"]["id"] == session.native_id, "Codex resume mismatch")

    profile = observe_native_permissions(
        adapter,
        session,
        codex_config={
            "server_name": server,
            "expected_tools": tools,
            "allowed_rel_paths": [eng.MODULE] if start.get("profile") in (eng.PROFILE, eng.FALLBACK_PROFILE) else [],
            "allow_write": start.get("profile") in (eng.PROFILE, eng.FALLBACK_PROFILE),
            "expires_ns": int(start["end_ns"]),
            "code_revision": start["files"]["permission_boundary.py"],
        },
    )
    baseline_turn = read(run_dir / "codex-baseline.json")["turn"]
    guard = SessionGuard(adapter, session)
    guard.activate(native_idle=adapter.status(session) == "idle", history_reconciled=True)
    instr = instruction or p4_mailbox_instruction("codex-support")

    def prepare_factory(worker: str, g: SessionGuard, t_row: Dict[str, Any]):
        def _prepare(lease):
            nonlocal baseline_turn
            thread = rpc("thread/read", {"threadId": session.native_id, "includeTurns": True})["thread"]
            before_ids = [t["id"] for t in thread["turns"]]
            cursor = rpc.event_cursor
            record(
                run_dir / f"dispatch-{lease.request_id}.json",
                {
                    "worker": worker,
                    "harness": "codex",
                    "task_id": t_row["task_id"],
                    "message_id": lease.task,
                    "request_id": lease.request_id,
                    "instruction": instr,
                    "dispatched_at_ns": time.time_ns(),
                },
            )
            def _observe(l, receipt):
                nonlocal baseline_turn, cursor
                try:
                    cursor, events = rpc.events_since(cursor, wait=0.25)
                except EventGap:
                    cursor, events = rpc.event_cursor, ()
                for _, event in events:
                    params = event.get("params", {})
                    if (
                        event.get("method") == "turn/completed"
                        and params.get("threadId") == session.native_id
                        and params["turn"]["id"] == receipt.native_turn_id
                        and params["turn"]["status"] not in ("completed", "failed", "interrupted")
                    ):
                        raise RuntimeError("unrecognized codex terminal")
                t_now = rpc("thread/read", {"threadId": session.native_id, "includeTurns": True})["thread"]
                turns = t_now["turns"]
                if [t["id"] for t in turns] == before_ids:
                    return None
                check([t["id"] for t in turns] == before_ids + [receipt.native_turn_id], "unexpected codex input")
                turn = turns[-1]
                if turn["status"] == "inProgress":
                    return None
                check(
                    all(
                        i["type"] in ("agentMessage", "userMessage", "plan", "reasoning")
                        or (i["type"] == "mcpToolCall" and i["server"] == server and i["tool"] in tools)
                        for i in turn["items"]
                    ),
                    "unexpected codex native tool",
                )
                baseline_turn = turn["id"]
                term_ns = time.time_ns()
                record(
                    run_dir / f"terminal-{l.request_id}.json",
                    {
                        "worker": worker,
                        "harness": "codex",
                        "request_id": l.request_id,
                        "native_turn_id": baseline_turn,
                        "status": turn["status"],
                        "terminal_at_ns": term_ns,
                    },
                )
                return TerminalEvidence(session, l.request_id, baseline_turn, turn["status"], "native thread/read")

            return _observe

        return _prepare

    return adapter, guard, profile, prepare_factory, instr


def make_live_ag_bindings(
    run_dir: Path,
    session: SessionRef,
    start: Mapping[str, Any],
    *,
    server: str = SERVER,
    tools: Tuple[str, ...] = DEFAULT_TOOLS,
    instruction: Optional[str] = None,
) -> Tuple[Any, SessionGuard, NativePermissionProfile, Callable[[str, SessionGuard, Dict[str, Any]], Callable[[Any], Any]], str]:
    adapter, project_id = ag_adapter()
    bound = attach_antigravity(adapter, session.native_id, project_id=project_id, workspaces=[ROOT])
    check(bound == session, "AG session mismatch")
    profile = observe_native_permissions(
        adapter,
        session,
        ag_config={
            "project_id": project_id,
            "workspaces": [ROOT],
            "mcp_config_path": ROOT / ".agents/mcp_config.json",
            "server_name": server,
            "expected_tools": channel_tools("antigravity"),
            "allowed_rel_paths": [eng.MODULE] if start.get("profile") in (eng.PROFILE, eng.FALLBACK_PROFILE) else [],
            "allow_write": False,
            "expires_ns": int(start["end_ns"]),
            "code_revision": start["files"]["permission_boundary.py"],
        },
    )
    cursor, _history = adapter.read_page(session)
    guard = SessionGuard(adapter, session)
    guard.activate(native_idle=True, history_reconciled=True)
    instr = instruction or p4_mailbox_instruction("antigravity-lead")
    events_dir = LOCAL / "ag-stop-events"

    def prepare_factory(worker: str, g: SessionGuard, t_row: Dict[str, Any]):
        def _prepare(lease):
            nonlocal cursor
            from ..coordination import Coordination

            start_cursor, _, _ = adapter.read_observations(session, cursor)
            cursor = start_cursor
            with closing(Coordination(run_dir / "runtime.sqlite")) as c:
                msg = c.store.get(Principal(PROJECT, worker), lease.task)
            prompt = notification(msg, lease.request_id, mailbox_instruction=instr)
            base_events = frozenset(e["event_id"] for e in load_events(events_dir))
            submitted_ns = time.time_ns()
            pending = PendingTurn(session, lease.request_id, prompt, submitted_ns, base_events)
            record(
                run_dir / f"{lease.request_id}.json",
                {
                    "request": lease.request_id,
                    "prompt": prompt,
                    "time": submitted_ns,
                    "offset": start_cursor.offset,
                    "anchor": start_cursor.anchor,
                },
            )
            record(
                run_dir / f"dispatch-{lease.request_id}.json",
                {
                    "worker": worker,
                    "harness": "antigravity",
                    "task_id": t_row["task_id"],
                    "message_id": lease.task,
                    "request_id": lease.request_id,
                    "instruction": instr,
                    "prompt": prompt,
                    "time": submitted_ns,
                    "offset": start_cursor.offset,
                    "anchor": start_cursor.anchor,
                    "dispatched_at_ns": submitted_ns,
                },
            )
            rows = []

            def _observe(l, receipt):
                nonlocal cursor
                cursor, batch, observed = adapter.read_observations(session, cursor)
                check(
                    all(t.name in {f"mcp_{server}_{name}" for name in tools} for t in observed),
                    "unexpected Antigravity tool",
                )
                rows.extend(batch)
                ev = correlated_stop(
                    pending,
                    tuple(rows),
                    load_events(events_dir),
                    owned=True,
                    scope_verified=True,
                    receipt_confirmed=adapter.bridge.reconcile(pending.request_id) is not None,
                )
                if ev is not None:
                    term_ns = time.time_ns()
                    record(
                        run_dir / f"terminal-{l.request_id}.json",
                        {
                            "worker": worker,
                            "harness": "antigravity",
                            "request_id": l.request_id,
                            "event_id": ev.event_id,
                            "status": ev.status,
                            "terminal_at_ns": term_ns,
                        },
                    )
                return ev

            return _observe

        return _prepare

    return adapter, guard, profile, prepare_factory, instr


def _task_communication_satisfied(orch: TeamOrchestrator, tid: str, row: Mapping[str, Any]) -> bool:
    spec = orch._task_spec(tid)
    msg_id = row.get("active_coord_msg_id")
    if not msg_id:
        return False
    worker = row.get("active_worker")
    if "get_message" in spec.required_tools:
        read_ev = orch.coord._one(
            "SELECT 1 FROM coord_mailbox_events WHERE project=? AND source_task=? "
            "AND operation='read' AND actor=? LIMIT 1",
            orch.plan.project,
            msg_id,
            worker,
        )
        if read_ev is None:
            return False
    if "send_message" in spec.required_tools:
        send_ev = orch.coord._one(
            "SELECT 1 FROM coord_mailbox_events WHERE project=? AND source_task=? "
            "AND operation='send' AND actor=? LIMIT 1",
            orch.plan.project,
            msg_id,
            worker,
        )
        if send_ev is None:
            return False
    return True


def _append_jsonl(path: Path, payload: Mapping[str, Any]) -> None:
    if path.is_symlink():
        raise PermissionError(f"{path.name} cannot be a symlink")
    entry = dict(payload)
    entry.setdefault("at_ns", time.time_ns())
    line = (json.dumps(entry, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def _read_jsonl(path: Path) -> list[Dict[str, Any]]:
    if not path.is_file() or path.is_symlink():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _append_control_event(run_dir: Path, payload: Mapping[str, Any]) -> None:
    _append_jsonl(run_dir / "control-events.jsonl", payload)


def _read_control_events(run_dir: Path) -> list[Dict[str, Any]]:
    return _read_jsonl(run_dir / "control-events.jsonl")


def _ledger_snapshot(db_path: Path, project: str) -> Dict[str, Any]:
    with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        u = conn.execute("SELECT * FROM p4_budget_usage WHERE project=?", (project,)).fetchone()
        tables = (
            "p4_tasks",
            "coord_tasks",
            "messages",
            "coord_mailbox_events",
            "tw_assignments",
            "tw_delegations",
            "dispatch_attempts",
            "p4_reservations",
            "p4_adjustments",
        )
        counts = {
            tbl: int(conn.execute(f"SELECT count(*) FROM {tbl} WHERE project=?", (project,)).fetchone()[0])
            for tbl in tables
        }
        leases = [
            {
                "message_id": r["message_id"],
                "worker": r["worker"],
                "phase": r["phase"],
                "request_id": r["request_id"],
                "token": r["token"],
            }
            for r in conn.execute(
                "SELECT message_id, worker, phase, request_id, token FROM coord_tasks "
                "WHERE project=? AND phase IN ('leased','submitting','busy') ORDER BY rowid",
                (project,),
            ).fetchall()
        ]
    return {
        "budget": {
            "turns_used": int(u["turns_used"]),
            "peer_messages_used": int(u["peer_messages_used"]),
            "delegates_used": int(u["delegates_used"]),
            "substitutions_used": int(u["substitutions_used"]),
        },
        "counts": counts,
        "active_leases": leases,
    }


def _native_call_count(run_dir: Path) -> int:
    return sum(1 for p in run_dir.glob("dispatch-*.json") if p.is_file() and not p.is_symlink())


_SNAP_BUDGET_KEYS = frozenset({"turns_used", "peer_messages_used", "delegates_used", "substitutions_used"})
_SNAP_COUNT_KEYS = frozenset(
    {
        "p4_tasks",
        "coord_tasks",
        "messages",
        "coord_mailbox_events",
        "tw_assignments",
        "tw_delegations",
        "dispatch_attempts",
        "p4_reservations",
        "p4_adjustments",
    }
)
_SNAP_LEASE_KEYS = frozenset({"message_id", "worker", "phase", "request_id", "token"})


def _validate_ledger_snapshot(snap: Any, label: str = "snapshot") -> None:
    check(
        isinstance(snap, Mapping) and set(snap.keys()) == {"budget", "counts", "active_leases"},
        f"invalid {label} keys",
    )
    b = snap["budget"]
    c = snap["counts"]
    leases = snap["active_leases"]
    check(
        isinstance(b, Mapping)
        and set(b.keys()) == _SNAP_BUDGET_KEYS
        and all(type(b[k]) is int and b[k] >= 0 for k in _SNAP_BUDGET_KEYS),
        f"invalid {label} budget",
    )
    check(
        isinstance(c, Mapping)
        and set(c.keys()) == _SNAP_COUNT_KEYS
        and all(type(c[k]) is int and c[k] >= 0 for k in _SNAP_COUNT_KEYS),
        f"invalid {label} counts",
    )
    check(
        isinstance(leases, list)
        and all(
            isinstance(x, Mapping)
            and set(x.keys()) == _SNAP_LEASE_KEYS
            and all(isinstance(x[k], str) and bool(x[k]) for k in _SNAP_LEASE_KEYS)
            for x in leases
        ),
        f"invalid {label} active_leases",
    )


def _require_single_a09_rejection(
    records: list[Dict[str, Any]],
    *,
    kind: str,
    error: str,
    label: str,
    expected_native_after: int,
) -> Dict[str, Any]:
    check(
        len(records) == 1,
        f"expected single {label} budget rejection record, got {len(records)}",
    )
    rej = records[0]
    check(
        isinstance(rej, Mapping) and rej.get("kind") == kind and rej.get("error") == error,
        f"missing or conflicting {label} budget rejection record",
    )
    _validate_ledger_snapshot(rej.get("before"), label=f"{label} before")
    _validate_ledger_snapshot(rej.get("after"), label=f"{label} after")
    check(
        rej["before"] == rej["after"]
        and rej.get("delta_zero") is True
        and type(rej.get("native_dispatch_records_before")) is int
        and type(rej.get("native_dispatch_records_after")) is int
        and rej["native_dispatch_records_before"] == rej["native_dispatch_records_after"] == expected_native_after
        and rej.get("native_dispatch_records_added") == 0
        and (label == "concurrency" or rej.get("sqlite_total_changes_delta", 0) == 0),
        f"{label} rejection did not preserve zero-delta state",
    )
    return rej


class _DisconnectObserver:
    """Ephemeral localhost SSE observer that records real upper-layer client connect/disconnect socket events."""

    def __init__(self, run_dir: Path, db_path: Path) -> None:
        self.run_dir = run_dir
        self.db_path = db_path
        self.token = secrets.token_hex(16)
        self.pid = os.getpid()
        self.sid = os.getsid(0)
        self.events_path = run_dir / "disconnect-events.jsonl"
        self.disconnected = threading.Event()
        self.reconnected = threading.Event()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._nonces: Dict[str, Tuple[str, str, bool]] = {}
        observer = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def handle(self) -> None:
                try:
                    super().handle()
                except (BrokenPipeError, ConnectionResetError, EOFError, OSError):
                    pass

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                if qs.get("token", [""])[0] != observer.token:
                    self.send_response(403)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if parsed.path == "/":
                    key = f"p4_disc_{observer.run_dir.name}"
                    html = (
                        "<!doctype html><html><head><meta charset='utf-8'><title>P4 Local Service</title></head>"
                        "<body><h3>P4 Detached Local Service</h3><pre id='s'>connecting...</pre>"
                        "<script>"
                        f"const key={json.dumps(key)},tok={json.dumps(observer.token)};"
                        "const saved=localStorage.getItem(key);"
                        "if(saved){"
                        "const p=JSON.parse(saved);"
                        "fetch('/reconnect?token='+tok+'&client_id='+encodeURIComponent(p.client_id)+'&nonce='+encodeURIComponent(p.reconnect_nonce))"
                        ".then(r=>{if(!r.ok)throw new Error('HTTP '+r.status);return r.json();})"
                        ".then(j=>{localStorage.removeItem(key);document.getElementById('s').textContent='reconnected: '+j.connection_id;})"
                        ".catch(e=>{document.getElementById('s').textContent='reconnect pending/rejected: '+e.message;});"
                        "}else{"
                        "const es=new EventSource('/events?token='+tok);"
                        "es.onmessage=(e)=>{const d=JSON.parse(e.data);if(d.client_id&&d.reconnect_nonce){localStorage.setItem(key,JSON.stringify({client_id:d.client_id,reconnect_nonce:d.reconnect_nonce}));}document.getElementById('s').textContent=e.data;};"
                        "es.onerror=()=>{es.close();document.getElementById('s').textContent='disconnected (no auto-reconnect)';};"
                        "}"
                        "</script></body></html>"
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(html)))
                    self.end_headers()
                    self.wfile.write(html)
                    self.wfile.flush()
                    return
                if parsed.path == "/events":
                    client_id = secrets.token_hex(8)
                    reconnect_nonce = secrets.token_hex(16)
                    client_digest = hashlib.sha256(
                        f"{observer.run_dir.name}:{observer.pid}:{observer.sid}:{client_id}:{reconnect_nonce}".encode("utf-8")
                    ).hexdigest()[:16]
                    with observer._lock:
                        observer._nonces[client_id] = (reconnect_nonce, client_digest, False)
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                    _append_jsonl(
                        observer.events_path,
                        {
                            "event": "client_connected",
                            "run": observer.run_dir.name,
                            "client_id": client_id,
                            "client_digest": client_digest,
                            "service_pid": observer.pid,
                            "service_sid": observer.sid,
                        },
                    )
                    reason = "server_stop"
                    sent_hello = False
                    try:
                        while not observer._stop.is_set():
                            status = read_status(observer.db_path) or {"state": "running"}
                            body_obj: Dict[str, Any] = {
                                "state": status.get("state"),
                                "waves": status.get("waves", 0),
                            }
                            if not sent_hello:
                                body_obj["client_id"] = client_id
                                body_obj["reconnect_nonce"] = reconnect_nonce
                                sent_hello = True
                            payload = json.dumps(body_obj, ensure_ascii=False)
                            self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                            self.wfile.flush()
                            observer._stop.wait(0.2)
                    except (BrokenPipeError, ConnectionResetError, EOFError, OSError) as exc:
                        reason = type(exc).__name__
                    finally:
                        if reason != "server_stop":
                            with observer._lock:
                                if client_id in observer._nonces:
                                    rn, cd, _ = observer._nonces[client_id]
                                    observer._nonces[client_id] = (rn, cd, True)
                            _append_jsonl(
                                observer.events_path,
                                {
                                    "event": "client_disconnected",
                                    "run": observer.run_dir.name,
                                    "client_id": client_id,
                                    "reason": reason,
                                    "service_pid": observer.pid,
                                    "service_sid": observer.sid,
                                },
                            )
                            observer.disconnected.set()
                    return
                if parsed.path == "/reconnect":
                    cid = qs.get("client_id", [""])[0]
                    nonce = qs.get("nonce", [""])[0]
                    with observer._lock:
                        rec = observer._nonces.get(cid)
                        all_disc = bool(observer._nonces) and all(v[2] for v in observer._nonces.values())
                    if not (
                        (observer.run_dir / "closed.json").is_file()
                        and rec is not None
                        and rec[2]
                        and all_disc
                        and secrets.compare_digest(nonce, rec[0])
                    ):
                        self.send_response(403)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    _append_jsonl(
                        observer.events_path,
                        {
                            "event": "client_reconnected",
                            "run": observer.run_dir.name,
                            "client_id": cid,
                            "connection_id": rec[1],
                            "service_pid": observer.pid,
                            "service_sid": observer.sid,
                        },
                    )
                    observer.reconnected.set()
                    resp_body = json.dumps({"ok": True, "connection_id": rec[1]}, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp_body)))
                    self.end_headers()
                    self.wfile.write(resp_body)
                    self.wfile.flush()
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.daemon_threads = True
        self.port = int(self.server.server_address[1])
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)

    def __enter__(self) -> "_DisconnectObserver":
        self.thread.start()
        record(
            self.run_dir / "observer-endpoint.json",
            {
                "url": f"http://127.0.0.1:{self.port}/?token={self.token}",
                "events_url": f"http://127.0.0.1:{self.port}/events?token={self.token}",
                "token": self.token,
                "pid": self.pid,
                "sid": self.sid,
            },
        )
        return self

    def __exit__(self, *args: Any) -> None:
        self._stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


def run_p4_session(
    run_dir: Path,
    approval: str,
    *,
    approve_channel_tools: bool,
    max_seconds: Optional[float] = None,
    task_seconds: int = LIVE_TASK_SECONDS,
    lease_seconds: int = LIVE_LEASE_SECONDS,
    channel_home: Path = CHANNEL_HOME,
    configured_fn: Callable[[], dict] = configured,
    loader_check_fn: Callable[[], bool] = p4_loader_ready,
    native_factory: Optional[Callable[[Path, Dict[str, Any]], Tuple[AdapterRegistry, Dict[str, SessionGuard], Dict[SessionRef, NativePermissionProfile], Callable, Dict[str, str], SessionRef, Dict[str, SessionRef]]]] = None,
    on_before_service: Optional[Callable[[TeamOrchestrator, Dict[str, Any]], None]] = None,
    on_task_completed: Optional[Callable[[TeamOrchestrator, str, Dict[str, Any]], None]] = None,
    verify_sources: bool = True,
    disconnect_wait_seconds: float = 30.0,
    reconnect_wait_seconds: Optional[float] = None,
) -> Dict[str, Any]:
    """Execute or resume a bounded, operator-approved P4 run under HostLock and LocalTeamService."""
    request, resuming = validate_run_request(
        run_dir,
        approval,
        approve_channel_tools=approve_channel_tools,
        configured_fn=configured_fn,
        verify_sources=verify_sources,
    )

    profile = request.get("profile", "default")
    engineering = profile in (eng.PROFILE, eng.FALLBACK_PROFILE)
    if engineering:
        check(on_task_completed is None and verify_sources, "engineering requires verified sources and acceptance")
        check(run_dir.parent == channel_home.parent / "p4-runs", "invalid engineering directory")
    channel_home.mkdir(parents=True, mode=0o700, exist_ok=True)
    with HostLock(channel_home):
        check(not (channel_home / "active.json").exists(), "another active grant exists")
        window_seconds = min(float(request["bounds"]["max_seconds"]), float(max_seconds or request["bounds"]["max_seconds"]))
        if not resuming:
            check(int(request["bounds"]["max_turns"]) >= INIT_TURNS, "turn budget insufficient for native initialization")
            now = time.time_ns()
            end_ns = now + int(request["bounds"]["max_seconds"]) * 10**9
            end_mono = time.monotonic() + window_seconds
            start = {
                "mode": "p4",
                "run": run_dir.name,
                "project": request["project"],
                "approval": approval,
                "config": request["config"],
                "files": request["files"],
                "p4_loader_digest": request["p4_loader_digest"],
                "max_seconds": request["bounds"]["max_seconds"],
                "init_turns": INIT_TURNS,
                "at": now,
                "end_ns": end_ns,
                "pid": os.getpid(),
                "sid": os.getsid(0),
                "pgid": os.getpgid(0),
                "process_start": process_start(os.getpid()),
                "host_worker": "host",
                "channel_home": str(channel_home),
            }
            if engineering:
                start["profile"] = profile
                start["surrogate"] = native_factory is not None
            record(run_dir / "started.json", start)
        else:
            start = read(run_dir / "started.json")
            end_ns = int(start["end_ns"])
            rem_window = (end_ns - time.time_ns()) / 1e9
            check(rem_window > 0, "approved P4 window expired")
            end_mono = time.monotonic() + min(window_seconds, rem_window)

        result: Dict[str, Any] = {"state": "BLOCKED"}
        db = run_dir / "runtime.sqlite"
        with ExitStack() as stack:
            try:
                rpc = None
                if native_factory is not None:
                    registry, guards, profiles, prepare_factory, instructions, host_session, sessions = native_factory(run_dir, start)
                else:
                    check(loader_check_fn(), "Antigravity P4 mh_team loader not ready; restart/reload MCP server first")
                    if not resuming:
                        ag_session = bootstrap_ag(run_dir, end_mono)
                        cod_session = bootstrap_codex(run_dir, end_mono)
                    else:
                        ag_session = SessionRef(**read(run_dir / "accepted-antigravity.json")["session"])
                        cod_session = SessionRef(**read(run_dir / "accepted-codex.json")["session"])
                    cod_tools = tuple(request["tools"]) if engineering else DEFAULT_TOOLS
                    rpc = stack.enter_context(
                        StdioRpc(
                            command(run_dir, server=SERVER, tools=cod_tools, launch_args=launch("codex")["args"]),
                            str(ROOT),
                            experimental_api=True,
                            timeout=20,
                        )
                    )
                    cod_adp, cod_guard, cod_prof, cod_prep, cod_instr = make_live_codex_bindings(
                        run_dir, rpc, cod_session, start, tools=cod_tools,
                        instruction=_control_instruction(profile, "codex-support")
                    )
                    ag_adp, ag_guard, ag_prof, ag_prep, ag_instr = make_live_ag_bindings(
                        run_dir, ag_session, start, tools=tuple(eng.READ) if engineering else DEFAULT_TOOLS,
                        instruction=_control_instruction(profile, "antigravity-lead")
                    )

                    registry = AdapterRegistry()
                    for s, adp in ((ag_session, ag_adp), (cod_session, cod_adp)):
                        registry.install(Scope.of(s), adp)
                        registry.bind(s)
                    guards = {"antigravity": ag_guard, "codex": cod_guard}
                    profiles = {ag_session: ag_prof, cod_session: cod_prof}
                    instructions = {"antigravity": ag_instr, "codex": cod_instr}
                    sessions = {"antigravity": ag_session, "codex": cod_session}
                    host_session = SessionRef("operator", "local", request["project"], str(uuid.uuid4()))

                    def prepare_factory(worker: str, g: SessionGuard, t_row: Dict[str, Any]):
                        if worker == "codex":
                            return cod_prep(worker, g, t_row)
                        return ag_prep(worker, g, t_row)

                plan = build_goal_plan(request, deadline_ns=end_ns)
                plan_approval = goal_fingerprint(plan)
                observe_fn = lambda _adp, s: profiles[s]

                if not resuming:
                    record(
                        run_dir / "profiles.json",
                        {sess.native_id: serialize_profile(prof) for sess, prof in profiles.items()},
                    )
                    start["plan_approval"] = plan_approval
                    (run_dir / "started.json").write_text(json.dumps(start, ensure_ascii=False), encoding="utf-8")
                    start_digest = hashlib.sha256((run_dir / "started.json").read_bytes()).hexdigest()

                    db.touch(mode=0o600, exist_ok=False)
                    with closing(
                        TeamOrchestrator(
                            db,
                            plan=plan,
                            approval=plan_approval,
                            registry=registry,
                            observe_profile=observe_fn,
                        )
                    ) as orch:
                        workspace = run_dir / "workspace" if engineering else ROOT
                        if engineering:
                            workspace.mkdir(mode=0o700)
                        orch.install_goal(workspace, host_session)
                        with orch._tx():
                            cur = orch.coord.db.execute(
                                "UPDATE p4_budget_usage SET turns_used=turns_used+?, updated_ns=? "
                                "WHERE project=? AND turns_used + ? <= ?",
                                (INIT_TURNS, time.time_ns(), request["project"], INIT_TURNS, orch.plan.budget.max_turns),
                            )
                            check(cur.rowcount == 1, "turn budget exhausted during native initialization")
                        orch._record_adjustment(
                            "init",
                            "native_initialization",
                            "host",
                            "ALLOW",
                            "reserved 2 native initialization turns",
                            {"init_turns": INIT_TURNS, "remaining_task_turns": orch.plan.budget.max_turns - INIT_TURNS},
                        )
                        worker_names = sorted(sessions.keys())
                        for w in worker_names:
                            s = sessions[w]
                            is_ag = s.harness == "antigravity"
                            lead = not is_ag if profile in (DELEGATION, A09_DELEGATE) or engineering else is_ag
                            orch.register_member(
                                Principal(request["project"], w),
                                s,
                                peers=[k for k in worker_names if k != w],
                                operator="operator",
                                availability="available",
                                quota_status="abundant" if is_ag else "low",
                                quota_source="operator_manual",
                                quota_note=(
                                    "Codex lead; AG support"
                                    if profile in (DELEGATION, A09_DELEGATE) or engineering
                                    else "AG primary; Codex low-quota support"
                                ),
                                priority=100 if lead else 20,
                                dispatch_role_tag="lead" if lead else "support",
                            )
                        grant = {
                            "mode": "p4",
                            "run": run_dir.name,
                            "run_dir": str(run_dir),
                            "approval": plan_approval,
                            "digest": start_digest,
                        }
                        record(channel_home / "active.json", grant)
                        run_a09_entry_negatives(
                            orch,
                            run_dir=run_dir,
                            worker_harness=sessions[worker_names[0]].harness,
                            grant=grant,
                            configured_fn=configured_fn,
                        )
                        if on_before_service is not None:
                            on_before_service(orch, grant)
                else:
                    paused_grant_path = run_dir / "paused-grant.json"
                    os.replace(paused_grant_path, channel_home / "active.json")
                    (run_dir / "paused.json").unlink(missing_ok=True)
                    _append_control_event(run_dir, {"event": "service_resumed"})
                    if on_before_service is not None:
                        with closing(
                            TeamOrchestrator.restore(
                                db,
                                project=request["project"],
                                approval=plan_approval,
                                registry=registry,
                                observe_profile=observe_fn,
                            )
                        ) as orch:
                            on_before_service(orch, read(channel_home / "active.json"))

                def _read_output(tid, rid, turn_id):
                    if tid == "verify":
                        return _ag_delegation_reply(run_dir, sessions["antigravity"], rid)
                    return _codex_delegation_reply(_read_delegation_turn(rpc, sessions["codex"], turn_id))

                disconnect_observer: Optional[_DisconnectObserver] = None
                if profile == DETACHED_DISCONNECT:
                    disconnect_observer = stack.enter_context(_DisconnectObserver(run_dir, db))

                a07_proof: Dict[str, Any] = {
                    "inflight_handoff_rejected": None,
                    "stale_epoch_rejections": [],
                }
                concurrency_probed = False
                inflight_probed = False
                issued_leases_by_rid: Dict[str, Any] = {}

                def _wrapped_prepare_factory(worker: str, g: SessionGuard, t_row: Dict[str, Any]):
                    base_prepare = prepare_factory(worker, g, t_row)
                    tid = t_row["task_id"]

                    def _prepare(lease):
                        issued_leases_by_rid[lease.request_id] = lease
                        base_observe = base_prepare(lease)

                        def _observe(l, receipt):
                            nonlocal concurrency_probed, inflight_probed
                            if profile == HANDOFF_EPOCH and not inflight_probed and tid == "task_1" and t_row.get("active_epoch", 1) == 1:
                                inflight_probed = True
                                before = _ledger_snapshot(db, request["project"])
                                other = next(w for w in sessions if w != worker)
                                rejected_err = None
                                with closing(
                                    TeamOrchestrator.restore(
                                        db,
                                        project=request["project"],
                                        approval=plan_approval,
                                        registry=registry,
                                        observe_profile=observe_fn,
                                    )
                                ) as probe_orch:
                                    try:
                                        probe_orch.handoff_task(
                                            "task_1",
                                            from_worker=Principal(request["project"], worker),
                                            from_session=sessions[worker],
                                            to_worker=Principal(request["project"], other),
                                            to_session=sessions[other],
                                            prior_exited_verified=False,
                                            prior_exit_evidence="inflight_probe",
                                            requeue=True,
                                        )
                                    except Denied as exc:
                                        rejected_err = str(exc)
                                check(
                                    rejected_err == "cannot handoff task with pending, in-flight, or unknown delivery",
                                    f"expected inflight handoff rejection, got {rejected_err}",
                                )
                                after = _ledger_snapshot(db, request["project"])
                                check(
                                    after["budget"] == before["budget"]
                                    and after["active_leases"] == before["active_leases"]
                                    and all(
                                        after["counts"][k] == before["counts"][k]
                                        for k in before["counts"]
                                        if k != "p4_adjustments"
                                    )
                                    and after["counts"]["p4_adjustments"] == before["counts"]["p4_adjustments"] + 1,
                                    "inflight handoff rejection altered ledger or lease",
                                )
                                a07_proof["inflight_handoff_rejected"] = {
                                    "blocked": True,
                                    "error": rejected_err,
                                    "task_id": "task_1",
                                    "active_lease": l.request_id,
                                    "before": before,
                                    "after": after,
                                    "at_ns": time.time_ns(),
                                }
                            elif profile == A09_CONCURRENCY and not concurrency_probed and tid == "slot_1":
                                concurrency_probed = True
                                before = _ledger_snapshot(db, request["project"])
                                before_native = _native_call_count(run_dir)
                                check(
                                    len(before["active_leases"]) == 1
                                    and before["active_leases"][0]["request_id"] == l.request_id,
                                    "expected slot_1 to hold sole active lease",
                                )
                                rejected_err = None
                                with closing(
                                    TeamOrchestrator.restore(
                                        db,
                                        project=request["project"],
                                        approval=plan_approval,
                                        registry=registry,
                                        observe_profile=observe_fn,
                                    )
                                ) as probe_orch:
                                    try:
                                        probe_orch.require_concurrency_slot(
                                            task_id="slot_2",
                                            actor="a09_concurrency_probe",
                                        )
                                    except Denied as exc:
                                        rejected_err = str(exc)
                                    s1_ct = probe_orch.coord._task(request["project"], l.task)
                                    s2_row = probe_orch.task_state("slot_2")
                                    s2_ct = probe_orch.coord._task(request["project"], s2_row["active_coord_msg_id"])
                                    other_w = s2_row["active_worker"]
                                    check(
                                        other_w
                                        and other_w != worker
                                        and s2_row["dispatch_state"] in ("queued", "ready")
                                        and s2_ct is not None
                                        and s2_ct["phase"] == "pending"
                                        and guards[other_w].state.value == "managed_idle",
                                        f"invalid slot_2 eligibility/worker state for concurrency probe: {other_w}",
                                    )
                                    changes_before = probe_orch.coord.db.total_changes
                                    claimed_slot2 = probe_orch.coord.claim(
                                        Principal(request["project"], other_w),
                                        guards[other_w],
                                        seconds=lease_seconds,
                                    )
                                    changes_after = probe_orch.coord.db.total_changes
                                    total_changes_delta = changes_after - changes_before
                                    check(claimed_slot2 is None, f"expected Coordination.claim to return None under full concurrency, got {claimed_slot2}")
                                    check(total_changes_delta == 0, f"expected zero SQLite changes during concurrency rejection, got {total_changes_delta}")
                                    s1_ct_after = probe_orch.coord._task(request["project"], l.task)
                                    check(
                                        s1_ct_after["request_id"] == s1_ct["request_id"]
                                        and s1_ct_after["token"] == s1_ct["token"]
                                        and s1_ct_after["until_ns"] == s1_ct["until_ns"],
                                        "holding lease changed during concurrency claim probe",
                                    )
                                check(rejected_err == "concurrency budget exhausted",
                                      f"expected concurrency rejection, got {rejected_err}")
                                after = _ledger_snapshot(db, request["project"])
                                after_native = _native_call_count(run_dir)
                                check(before == after and before_native == after_native,
                                      "concurrency budget rejection caused ledger side effects")
                                _append_jsonl(
                                    run_dir / "a09-budget-rejections.jsonl",
                                    {
                                        "kind": "concurrency_budget",
                                        "task_id": "slot_2",
                                        "holding_request_id": l.request_id,
                                        "holding_until_ns": int(s1_ct["until_ns"]),
                                        "holding_until_ns_after": int(s1_ct_after["until_ns"]),
                                        "error": rejected_err,
                                        "entry": "coordination.claim+require_concurrency_slot",
                                        "claim_result": None,
                                        "sqlite_total_changes_delta": total_changes_delta,
                                        "pending_task_message_id": s2_ct["message_id"],
                                        "pending_task_worker": other_w,
                                        "pending_worker_state": guards[other_w].state.value,
                                        "concurrency_entry_blocked": True,
                                        "before": before,
                                        "after": after,
                                        "delta_zero": before == after,
                                        "native_dispatch_records_before": before_native,
                                        "native_dispatch_records_after": after_native,
                                        "native_dispatch_records_added": after_native - before_native,
                                    },
                                )
                            return base_observe(l, receipt)

                        return _observe

                    return _prepare

                def _default_accept(o: TeamOrchestrator, tid: str, row: Dict[str, Any]) -> None:
                    check(
                        _task_communication_satisfied(o, tid, row),
                        f"task {tid} missing required real mailbox read/send evidence",
                    )
                    if profile == DELEGATION:
                        return _accept_delegation(o, tid, row, sessions, _read_output)
                    if profile == A09_DELEGATE and tid == "design":
                        ct = o.coord._task(o.plan.project, row["active_coord_msg_id"])
                        rid = ct["request_id"]
                        attempt = o.coord._one("SELECT * FROM dispatch_attempts WHERE request_id=?", rid)
                        output = _read_output(tid, rid, attempt["native_turn_id"])
                        o.accept_task(tid, test_evidence_sha256=_delegation_digest(tid, rid, output))
                        before = _ledger_snapshot(db, o.plan.project)
                        before_native = _native_call_count(run_dir)
                        rejected_err = None
                        try:
                            o.propose_delegation(
                                parent_task_id="design",
                                child_task_id="verify",
                                parent_worker=Principal(o.plan.project, row["active_worker"]),
                                parent_session=sessions[row["active_worker"]],
                                target_worker=Principal(o.plan.project, "antigravity"),
                                target_session=sessions["antigravity"],
                                body=o.tasks["verify"].approaches[0].body + "\n" + encode(output["values"]),
                            )
                        except Denied as exc:
                            rejected_err = str(exc)
                        check(rejected_err == "delegate budget exhausted", f"expected delegate budget rejection, got {rejected_err}")
                        after = _ledger_snapshot(db, o.plan.project)
                        after_native = _native_call_count(run_dir)
                        check(before == after and before_native == after_native,
                              "delegate budget rejection caused ledger side effects")
                        _append_jsonl(
                            run_dir / "a09-budget-rejections.jsonl",
                            {
                                "kind": "delegate_budget",
                                "parent_task_id": "design",
                                "child_task_id": "verify",
                                "request_id": rid,
                                "error": rejected_err,
                                "before": before,
                                "after": after,
                                "delta_zero": before == after,
                                "native_dispatch_records_before": before_native,
                                "native_dispatch_records_after": after_native,
                                "native_dispatch_records_added": after_native - before_native,
                            },
                        )
                        return
                    if profile == HANDOFF_EPOCH and tid == "task_1" and int(row["active_epoch"]) == 1:
                        old_worker = row["active_worker"]
                        old_session = sessions[old_worker]
                        old_msg_id = row["active_coord_msg_id"]
                        old_asg_id = row["active_assignment_id"]
                        old_epoch = int(row["active_epoch"])
                        old_ct = o.coord._task(o.plan.project, old_msg_id)
                        old_rid = old_ct["request_id"]
                        new_worker = next(w for w in sessions if w != old_worker)
                        new_session = sessions[new_worker]
                        o.resources.set_lead_support(
                            o.plan.project,
                            lead_workers=[new_worker],
                            support_workers=[old_worker],
                            operator="operator",
                            note="rebalance before epoch handoff",
                        )
                        o.handoff_task(
                            "task_1",
                            from_worker=Principal(o.plan.project, old_worker),
                            from_session=old_session,
                            to_worker=Principal(o.plan.project, new_worker),
                            to_session=new_session,
                            prior_exited_verified=True,
                            prior_exit_evidence=f"terminal:{old_rid}",
                            note="safe handoff to epoch 2",
                            requeue=True,
                        )
                        grant_now = read(channel_home / "active.json")
                        stale_lanes = {
                            ln.principal.worker: ln
                            for ln in o.make_lanes(guards, prepare_factory)
                        }
                        orig_lease = issued_leases_by_rid.get(old_rid)
                        check(
                            orig_lease is not None
                            and orig_lease.request_id == old_rid
                            and orig_lease.member.worker == old_worker
                            and bool(getattr(orig_lease, "token", "")),
                            f"missing original issued wave-1 lease for {old_rid}",
                        )
                        stale_lease = orig_lease
                        stale_checks = []
                        for kind, fn in (
                            (
                                "stale_get_message",
                                lambda: tool_get_message(
                                    old_session.harness,
                                    old_msg_id,
                                    old_rid,
                                    grant=grant_now,
                                    configured_fn=configured_fn,
                                ),
                            ),
                            (
                                "stale_send_message",
                                lambda: tool_send_message(
                                    old_session.harness,
                                    new_worker,
                                    "stale_epoch_msg",
                                    "should fail",
                                    old_rid,
                                    grant=grant_now,
                                    configured_fn=configured_fn,
                                ),
                            ),
                            (
                                "stale_verify_epoch",
                                lambda: o.team.verify_assignment_epoch(
                                    o.plan.project,
                                    "task_1",
                                    expected_assignment_id=old_asg_id,
                                    expected_epoch=old_epoch,
                                    worker=Principal(o.plan.project, old_worker),
                                    session=old_session,
                                ),
                            ),
                            (
                                "stale_dispatch_prepare",
                                lambda: stale_lanes[old_worker].prepare(stale_lease),
                            ),
                        ):
                            b_snap = _ledger_snapshot(db, o.plan.project)
                            b_native = _native_call_count(run_dir)
                            err_text = None
                            try:
                                fn()
                            except (PermissionError, Denied) as exc:
                                err_text = str(exc)
                            a_snap = _ledger_snapshot(db, o.plan.project)
                            a_native = _native_call_count(run_dir)
                            check(err_text == _EXPECTED_STALE_ERRORS[kind],
                                  f"unexpected stale epoch rejection for {kind}: {err_text!r}")
                            check(b_snap == a_snap and b_native == a_native,
                                  f"stale epoch rejection {kind} caused side effects")
                            entry_rec = {
                                "kind": kind,
                                "blocked": True,
                                "error": err_text,
                                "stale_worker": old_worker,
                                "stale_request_id": old_rid,
                                "stale_assignment_id": old_asg_id,
                                "stale_epoch": old_epoch,
                                "before": b_snap,
                                "after": a_snap,
                                "delta_zero": True,
                                "native_dispatch_records_before": b_native,
                                "native_dispatch_records_after": a_native,
                                "native_dispatch_records_added": a_native - b_native,
                                "at_ns": time.time_ns(),
                            }
                            if kind == "stale_dispatch_prepare":
                                entry_rec["lease_source"] = "issued_wave1_lease"
                                entry_rec["lease_token_sha256"] = hashlib.sha256(
                                    orig_lease.token.encode("utf-8")
                                ).hexdigest()
                            stale_checks.append(entry_rec)
                        a07_proof["stale_epoch_rejections"] = stale_checks
                        record(run_dir / "a07-stale-epoch-proof.json", a07_proof)
                        return
                    if profile == DETACHED_DISCONNECT and tid == "wave_2":
                        ct2 = o.coord._task(o.plan.project, row["active_coord_msg_id"])
                        msg2 = o.coord.store.get(Principal(o.plan.project, row["active_worker"]), row["active_coord_msg_id"])
                        read_ev = o.coord._one(
                            "SELECT body_sha256 FROM coord_mailbox_events WHERE project=? AND source_task=? AND operation='read' LIMIT 1",
                            o.plan.project,
                            row["active_coord_msg_id"],
                        )
                        work_payload = {
                            "task_id": "wave_2",
                            "message_id": row["active_coord_msg_id"],
                            "request_id": ct2["request_id"],
                            "worker": row["active_worker"],
                            "message_sha256": hashlib.sha256(msg2.body.encode("utf-8")).hexdigest(),
                            "read_receipt_verified": read_ev is not None,
                            "expected_output": "read_verified_ack",
                            "test_passed": read_ev is not None and read_ev["body_sha256"] == hashlib.sha256(msg2.body.encode("utf-8")).hexdigest(),
                        }
                        check(work_payload["test_passed"], "wave_2 objective verification failed")
                        ev_sha = hashlib.sha256(encode(work_payload).encode("utf-8")).hexdigest()
                        o.accept_task(tid, test_evidence_sha256=ev_sha)
                        record(
                            run_dir / "disconnect-work-evidence.json",
                            dict(work_payload, test_evidence_sha256=ev_sha, written_at_ns=time.time_ns()),
                        )
                        return
                    ev_sha = hashlib.sha256(f"p4_live:{tid}:{row.get('active_coord_msg_id')}".encode("utf-8")).hexdigest()
                    o.accept_task(tid, test_evidence_sha256=ev_sha)
                    if profile == DETACHED_DISCONNECT and tid == "wave_1" and disconnect_observer is not None:
                        wait_until = min(end_mono - 2.0, time.monotonic() + float(disconnect_wait_seconds))
                        while not disconnect_observer.disconnected.is_set() and time.monotonic() < wait_until:
                            disconnect_observer.disconnected.wait(0.1)
                        if not disconnect_observer.disconnected.is_set():
                            _append_jsonl(
                                run_dir / "disconnect-events.jsonl",
                                {"event": "disconnect_wait_timed_out"},
                            )

                if engineering:
                    def read_terminal_reply(session, rid, turn_id):
                        if session.harness == "antigravity":
                            return _engineering_reply(_ag_final_text(run_dir, session, rid))
                        turn = _read_delegation_turn(rpc, session, turn_id)
                        check(turn["status"] == "completed" and turn["items"][-1]["type"] == "agentMessage",
                              "missing engineering result")
                        return _engineering_reply(turn["items"][-1]["text"])

                    on_task_completed = eng.completion_handler(sessions, read_terminal_reply)
                svc = LocalTeamService(
                    db,
                    project=request["project"],
                    approval=plan_approval,
                    registry=registry,
                    observe_profile=observe_fn,
                    guards=guards,
                    prepare_factory=_wrapped_prepare_factory,
                    mailbox_instructions=instructions,
                )
                ckpt = svc.run(
                    max_seconds=min(window_seconds, max(0.1, end_mono - time.monotonic())),
                    recover_fenced_host=resuming,
                    lease_seconds=lease_seconds,
                    task_seconds=task_seconds,
                    on_task_completed=on_task_completed or _default_accept,
                    auto_substitute_failed=True,
                )
                with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                    total_dispatched = int(
                        conn.execute("SELECT count(*) FROM coord_tasks WHERE project=?", (request["project"],)).fetchone()[0]
                    )
                result = {
                    "state": ckpt.state,
                    "waves": ckpt.waves,
                    "turns_dispatched": ckpt.turns_dispatched,
                    "total_turns_dispatched": total_dispatched,
                    "budget_usage": ckpt.budget_usage,
                }
                return result
            finally:
                pointer = channel_home / "active.json"
                if result.get("state") == "paused":
                    if pointer.exists() and read(pointer).get("run") == run_dir.name:
                        os.replace(pointer, run_dir / "paused-grant.json")
                    (run_dir / "paused.json").write_text(
                        json.dumps({"state": "paused", "at": time.time_ns(), "files": _p4_sources()}, ensure_ascii=False),
                        encoding="utf-8",
                    )
                    _append_control_event(
                        run_dir,
                        {
                            "event": "service_paused",
                            "waves": result.get("waves"),
                            "turns_dispatched": result.get("turns_dispatched"),
                        },
                    )
                else:
                    record(
                        run_dir / "closed.json",
                        dict(result, at=time.time_ns(), files=_p4_sources()),
                    )
                    if pointer.exists() and read(pointer).get("run") == run_dir.name:
                        os.replace(pointer, run_dir / "spent.json")
                    elif (run_dir / "paused-grant.json").exists():
                        os.replace(run_dir / "paused-grant.json", run_dir / "spent.json")
                    if disconnect_observer is not None:
                        rem_reconn = max(0.0, end_mono - time.monotonic())
                        eff_reconn = min(rem_reconn, 60.0 if reconnect_wait_seconds is None else float(reconnect_wait_seconds))
                        if eff_reconn > 0:
                            disconnect_observer.reconnected.wait(timeout=eff_reconn)


def _parse_iso_ns(ts: Any) -> Optional[int]:
    if not isinstance(ts, str) or not ts.strip():
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 10**9)
    except ValueError:
        return None


def _extract_codex_native_window(turn: Mapping[str, Any]) -> Optional[Tuple[int, int]]:
    """Extract independent native [start_ns, end_ns] from Codex thread/read turn/items timestamps."""
    item_starts = [
        int(i["startedAtMs"]) * 10**6
        for i in turn.get("items", ())
        if isinstance(i, Mapping) and isinstance(i.get("startedAtMs"), int) and i["startedAtMs"] > 0
    ]
    item_ends = [
        int(i["completedAtMs"]) * 10**6
        for i in turn.get("items", ())
        if isinstance(i, Mapping) and isinstance(i.get("completedAtMs"), int) and i["completedAtMs"] > 0
    ]
    if item_starts and item_ends:
        start_ns, end_ns = min(item_starts), max(item_ends)
        if end_ns >= start_ns:
            return start_ns, end_ns
    sa, ca = turn.get("startedAt"), turn.get("completedAt")
    if isinstance(sa, int) and isinstance(ca, int) and sa > 0 and ca >= sa:
        return sa * 10**9, ca * 10**9
    return None


def _extract_ag_native_window(
    run_dir: Path,
    session: SessionRef,
    rid: str,
    term: Mapping[str, Any],
    *,
    events_dir: Optional[Path] = None,
) -> Optional[Tuple[int, int]]:
    """Extract independent native [start_ns, end_ns] from AG transcript.jsonl USER_INPUT and Stop event."""
    meta_path = run_dir / f"{rid}.json"
    if not meta_path.is_file():
        return None
    meta = read(meta_path)
    home = Path.home() / ".gemini/antigravity"
    tr_path = home / "brain" / session.native_id / ".system_generated" / "logs" / "transcript.jsonl"
    if not tr_path.is_file():
        return None
    start_ns: Optional[int] = None
    with tr_path.open("rb") as f:
        f.seek(int(meta.get("offset", 0)))
        for line in f:
            row = json.loads(line)
            if row.get("type") == "USER_INPUT":
                start_ns = _parse_iso_ns(row.get("created_at"))
                break
    end_ns: Optional[int] = None
    ev_dir = events_dir or (LOCAL / "ag-stop-events")
    target_eid = term.get("event_id")
    if target_eid and ev_dir.is_dir():
        for ev in load_events(ev_dir):
            if ev.get("event_id") == target_eid and ev.get("session_id") == session.native_id:
                obs = ev.get("observed_ns")
                if isinstance(obs, int) and obs > 0:
                    end_ns = obs
                    break
    if start_ns is not None and end_ns is not None and end_ns >= start_ns:
        return start_ns, end_ns
    return None


def _verify_tool_calls_against_ledger(
    calls: Iterable[Tuple[str, Dict[str, Any], Dict[str, Any]]],
    events: Iterable[Mapping[str, Any]],
    session: SessionRef,
    ct: Mapping[str, Any],
    messages: Mapping[str, Mapping[str, Any]],
    *,
    expected_peers: Iterable[str],
    allowed_send_errors: Tuple[str, ...] = (),
) -> list[str]:
    """Verify every native MCP tool call's arguments, result, discovery roster, and correlated mailbox event."""
    rid = ct["request_id"]
    worker = ct["worker"]
    expected_sorted = sorted(set(expected_peers))
    remaining = [e for e in events if e["request_id"] == rid]
    discovered_peers: Optional[set[str]] = None
    has_read = False
    observed_send_errors: list[str] = []
    for name, args, result in calls:
        check(name in DEFAULT_TOOLS, f"unauthorized tool {name}")
        if name == "list_workers":
            check(args.get("delivery_token") == rid, "list_workers token mismatch")
            check(
                isinstance(result, Mapping)
                and isinstance(result.get("result"), list)
                and all(isinstance(x, str) for x in result["result"]),
                "invalid list_workers result shape",
            )
            check(sorted(result["result"]) == expected_sorted, "list_workers result does not match authorized peers")
            discovered_peers = set(result["result"])
            continue
        op = "read" if name == "get_message" else "send"
        mid = args.get("message_id")
        check(args.get("delivery_token") == rid and isinstance(mid, str), "tool delivery_token or message_id mismatch")
        if op == "send":
            check(discovered_peers is not None, "send_message before list_workers")
            check(args.get("recipient") in discovered_peers, "send_message recipient not in discovered peers")
            if isinstance(result, Mapping) and result.get("rejected") is True:
                err = result.get("error")
                check(isinstance(err, str) and err in allowed_send_errors, f"unexpected rejected send_message error: {err}")
                check(mid not in messages, f"rejected send_message created ledger message {mid}")
                check(
                    not any(e["operation"] == "send" and e["message_id"] == mid for e in remaining),
                    f"rejected send_message emitted mailbox event {mid}",
                )
                observed_send_errors.append(err)
                continue
        matched = [e for e in remaining if e["operation"] == op and e["message_id"] == mid]
        check(len(matched) == 1, f"missing or duplicate mailbox event for {op}:{mid}")
        ev = matched[0]
        remaining.remove(ev)
        msg = messages.get(mid)
        check(msg is not None, f"missing ledger message {mid}")
        expected_sha = hashlib.sha256(msg["body"].encode("utf-8")).hexdigest()
        check(
            ev["actor"] == worker
            and ev["harness"] == session.harness
            and ev["runner"] == session.runner
            and ev["native_id"] == session.native_id
            and ev["source_task"] == ct["message_id"]
            and ev["body_sha256"] == expected_sha,
            f"mailbox event identity/hash mismatch for {op}:{mid}",
        )
        check(isinstance(result, Mapping) and result.get("message_id") == mid, "tool result message_id mismatch")
        if op == "read":
            check(
                mid == ct["message_id"]
                and result.get("body") == msg["body"]
                and result.get("sender") == msg["sender"]
                and result.get("recipient") == msg["recipient"],
                "read payload mismatch",
            )
            has_read = True
        else:
            check(args.get("recipient") == msg["recipient"] and msg["sender"] == worker, "send route mismatch")
            sent_body = args.get("body")
            if isinstance(sent_body, TruncatedBody):
                check(
                    session.harness == "antigravity" and sent_body.matches(msg["body"]),
                    "invalid truncated send body",
                )
            else:
                check(sent_body == msg["body"], "send body mismatch")
    check(has_read, f"missing get_message call for {rid}")
    check(not remaining, "mailbox event without correlated native tool call")
    return observed_send_errors


def audit_run(
    run_dir: Path,
    *,
    skip_native_rpc: bool = False,
    codex_thread_reader: Optional[Callable[[str], Mapping[str, Any]]] = None,
    ag_calls_reader: Optional[Callable[[Path, SessionRef, str, str, Mapping[str, Any]], list]] = None,
    ag_window_reader: Optional[Callable[[Path, SessionRef, str, Mapping[str, Any]], Optional[Tuple[int, int]]]] = None,
) -> Dict[str, Any]:
    """Fail-closed end-to-end audit for a P4 run: DB, comms receipts, native turns, native overlap, and negatives."""
    db = run_dir / "runtime.sqlite"
    check(db.is_file() and not db.is_symlink() and db.stat().st_nlink == 1, "missing runtime.sqlite")
    started = read(run_dir / "started.json")
    request_bytes = (run_dir / "request.json").read_bytes()
    request_sha256 = hashlib.sha256(request_bytes).hexdigest()
    is_legacy_w2c = request_sha256 in {
        "d0a35216efd7c4c995312969259a0497a4894e4f9859f9daac3859aba6b149ad",  # e3a3b9cff19c (A07)
        "6e6442f76e78f37699a10ccab8090337a56f76fed0ce57defc51f5023c3b619f",  # cec1e56c877f (A09)
    }
    request = read(run_dir / "request.json")
    profile = request.get("profile", "default")
    check(profile in CONTROL_PROFILES, f"unsupported P4 profile: {profile}")
    check((run_dir / "closed.json").is_file(), "run is not finalized (no closed.json)")
    closed = read(run_dir / "closed.json")
    is_fallback = profile == eng.FALLBACK_PROFILE
    engineering = profile in (eng.PROFILE, eng.FALLBACK_PROFILE)
    if profile == DELEGATION:
        _check_delegation_request(request)
    elif profile in _W2C_BOUNDS:
        _check_w2c_request(profile, request)
    elif engineering:
        check(started.get("profile") == profile and started["project"] == request["project"] == PROJECT,
              "engineering profile mismatch")
        if is_fallback:
            eng.validate_fallback_request(request)
        else:
            eng.validate_request(request)

    check(
        started["approval"] == hashlib.sha256((run_dir / "request.json").read_bytes()).hexdigest()
        and started["files"] == closed["files"] == request["files"]
        and started["config"] == request["config"]
        and started["p4_loader_digest"] == request["p4_loader_digest"]
        and started["plan_approval"] == goal_fingerprint(build_goal_plan(request, deadline_ns=started["end_ns"])),
        "approval or source/config/plan mismatch",
    )
    spent = read(run_dir / "spent.json")
    check(
        spent["run"] == run_dir.name == request["run"] == started["run"]
        and spent["approval"] == started["plan_approval"]
        and spent["digest"] == hashlib.sha256((run_dir / "started.json").read_bytes()).hexdigest(),
        "spent grant mismatch",
    )

    if profile in ("default", DELEGATION, eng.PROFILE, eng.FALLBACK_PROFILE, HANDOFF_EPOCH, A09_PEER, A09_CONCURRENCY, DETACHED_DISCONNECT):
        check(closed.get("state") == "completed", f"run did not complete: {closed.get('state')}")
    elif profile == A09_DELEGATE:
        check(closed.get("state") == "idle_blocked", f"expected idle_blocked, got {closed.get('state')}")
    elif profile == "control_rebalance":
        check(closed.get("state") == "budget_exhausted", f"expected budget_exhausted, got {closed.get('state')}")
    else:
        check(
            closed.get("state") == "stopped" and closed.get("stopped_from") == "paused",
            f"expected stopped from paused, got {closed.get('state')}/{closed.get('stopped_from')}",
        )
        check(
            not (run_dir / "paused.json").exists()
            and not (run_dir / "paused-grant.json").exists()
            and (run_dir / "spent.json").is_file(),
            "stop-from-paused artifacts/revocation incomplete",
        )

    neg = read(run_dir / "a09-negatives.json")
    checks_by_id = {c.get("id"): c for c in neg.get("checks", ()) if isinstance(c, Mapping)}
    hard_chk = checks_by_id.get("a09_unverified_hard_limit")
    check(
        hard_chk is not None and hard_chk.get("blocked") is True and len(hard_chk.get("rejections", ())) >= 1,
        "A09 hard limit negative check failed or missing",
    )
    prov_chk = checks_by_id.get("a09_unverifiable_provider_metrics")
    declared = (prov_chk or {}).get("declared", {})
    check(
        declared.get("provider_cost_usd", {}).get("observable") is False
        and declared.get("provider_cost_usd", {}).get("enforced") is False
        and declared.get("provider_tokens", {}).get("observable") is False
        and declared.get("provider_tokens", {}).get("enforced") is False,
        "A09 provider metrics declaration invalid",
    )
    tok_chk = checks_by_id.get("a09_p4_channel_invalid_token_rejected")
    check(
        tok_chk is not None and tok_chk.get("blocked") is True and tok_chk.get("side_effect_free") is True,
        "A09 invalid token negative check failed or missing",
    )

    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        check(conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "sqlite integrity failed")
        check(not conn.execute("PRAGMA foreign_key_check").fetchone(), "sqlite fk failed")
        p4_tasks = [dict(r) for r in conn.execute("SELECT * FROM p4_tasks WHERE project=?", (started["project"],))]
        usage = dict(conn.execute("SELECT * FROM p4_budget_usage WHERE project=?", (started["project"],)).fetchone())
        coord_tasks = [dict(r) for r in conn.execute("SELECT * FROM coord_tasks WHERE project=?", (started["project"],))]
        members = {
            r["worker"]: dict(r)
            for r in conn.execute("SELECT * FROM coord_members WHERE project=?", (started["project"],))
        }
        messages = {
            r["message_id"]: dict(r)
            for r in conn.execute("SELECT * FROM messages WHERE project=?", (started["project"],))
        }
        attempts = {
            r["request_id"]: dict(r)
            for r in conn.execute("SELECT * FROM dispatch_attempts WHERE project=?", (started["project"],))
        }
        observations = [
            dict(r)
            for r in conn.execute("SELECT * FROM coord_observations WHERE project=?", (started["project"],))
        ]
        events = [dict(r) for r in conn.execute("SELECT * FROM coord_mailbox_events WHERE project=?", (started["project"],))]
        assignments = [dict(r) for r in conn.execute("SELECT * FROM tw_assignments WHERE project=?", (started["project"],))]
        adjustments = [dict(r) for r in conn.execute("SELECT * FROM p4_adjustments WHERE project=?", (started["project"],))]
        resource_audit = [dict(r) for r in conn.execute("SELECT * FROM p4_resource_audit WHERE project=? ORDER BY seq", (started["project"],))]
        if profile == DELEGATION or engineering:
            delegations = [dict(r) for r in conn.execute("SELECT * FROM tw_delegations WHERE project=?", (started["project"],))]
            goal = conn.execute("SELECT approval, state FROM p4_goals WHERE project=?", (started["project"],)).fetchone()
            check(goal and goal["approval"] == started["plan_approval"] and goal["state"] == "completed",
                  "unverified delegation goal")

        if engineering:
            check(len(delegations) == 1, "missing engineering delegation")
            by_msg = {ct["message_id"]: ct for ct in coord_tasks}
            by_tid = {t["task_id"]: t for t in p4_tasks}
            if is_fallback:
                source, sha, replies = eng.audit_fallback_revision(
                    conn, run_dir, started["project"], by_tid, by_msg, messages, adjustments, delegations[0], read
                )
            else:
                source, sha, replies = eng.audit_revision(
                    conn, run_dir, started["project"], by_tid, by_msg, messages, adjustments, delegations[0], read
                )

    b = request["bounds"]
    expected_init = int(started.get("init_turns", INIT_TURNS))
    actual_dispatches = len(coord_tasks)
    actual_peer_msgs = sum(1 for ct in coord_tasks if ct["kind"] == "message")
    actual_delegates = sum(1 for ct in coord_tasks if ct["kind"] == "delegate")
    actual_sends = sum(1 for ev in events if ev["operation"] == "send")
    check(len(attempts) == actual_dispatches, "dispatch_attempts vs coord_tasks count mismatch")
    check(usage["turns_used"] == expected_init + actual_dispatches, "turns_used inconsistent with init + actual dispatches")
    check(expected_init <= usage["turns_used"] <= b["max_turns"], "turn budget out of bounds")
    check(
        usage["peer_messages_used"] == actual_peer_msgs == actual_sends <= b["max_peer_messages"],
        "peer_messages_used inconsistent with actual peer messages/sends",
    )
    check(usage["delegates_used"] == actual_delegates <= b["max_delegates"], "delegates_used inconsistent with actual delegates")
    if not (profile == "control_stop" and closed.get("state") == "stopped" and closed.get("stopped_from") == "paused"):
        cb = closed.get("budget_usage")
        check(
            isinstance(cb, Mapping)
            and all(
                cb.get(k) == usage[k]
                for k in ("turns_used", "peer_messages_used", "delegates_used", "substitutions_used")
            ),
            "closed.budget_usage missing or inconsistent with SQLite ledger",
        )
    if profile in _W2C_BOUNDS or profile == eng.FALLBACK_PROFILE:
        check(
            "total_turns_dispatched" in closed and closed["total_turns_dispatched"] == actual_dispatches,
            "closed.total_turns_dispatched missing or mismatch",
        )
    elif "total_turns_dispatched" in closed:
        check(closed["total_turns_dispatched"] == actual_dispatches, "closed.total_turns_dispatched mismatch")

    tasks_by_id = {t["task_id"]: t for t in p4_tasks}
    rebalance_verified = False
    pause_resume_verified = False
    stop_from_paused_verified = False
    handoff_stale_epoch_verified = False
    fallback_substitution_verified = False
    disconnect_continuation_verified = False
    a09_rejections: list[Dict[str, Any]] = []
    disconnect_ns: Optional[int] = None
    wave2_rid: Optional[str] = None
    if profile == DELEGATION or engineering:
        ids = ("build", "review", "consume") if engineering else ("design", "verify")
        expected_dispatches = len(ids) + (1 if is_fallback else 0)
        expected_substitutions = 1 if is_fallback else 0
        check(set(tasks_by_id) == set(ids) and len(delegations) == actual_delegates == 1
              and len(events) == actual_dispatches == expected_dispatches
              and len(assignments) == len(ids) and expected_init == 2
              and usage["substitutions_used"] == expected_substitutions, "wrong delegation counts")
        by_msg = {ct["message_id"]: ct for ct in coord_tasks}
        parent, child = (tasks_by_id[tid] for tid in ids[:2])
        link = delegations[0]
        scope = json.loads(link["granted_scope_json"])
        check((link["parent_task_id"], link["child_task_id"], link["parent_worker"], link["child_worker"],
               link["parent_epoch"]) == (*ids[:2], "codex", "antigravity", parent["active_epoch"])
              and scope["allowed_tools"] == (sorted(eng.READ) if engineering else ["get_message"])
              and scope["allowed_rel_paths"] == ([eng.MODULE] if engineering else [])
              and not scope["allow_write"] and not scope["allowed_extensions"], "invalid delegation scope or binding")
        chain = [(parent, "codex", "root", None),
                 (child, "antigravity", "delegate", parent["active_coord_msg_id"])]
        if engineering:
            chain.append((tasks_by_id["consume"], "codex", "root", None))
            expected_msgs = {row["active_coord_msg_id"] for row, *_ in chain}
            if is_fallback:
                expected_msgs.add("build__a1")
            task_ids = {ct["message_id"]: ("build" if ct["message_id"] == "build__a1" else next(r["task_id"] for r, *_ in chain if r["active_coord_msg_id"] == ct["message_id"])) for ct in coord_tasks}
            check(set(by_msg) == set(messages) == expected_msgs and set(members) == {"host", "codex", "antigravity"}, "unexpected engineering traffic")
            fallback_substitution_verified = is_fallback
        for row, worker, kind, origin in chain:
            ct = by_msg[row["active_coord_msg_id"]]
            attempt = attempts[ct["request_id"]]
            session = read(run_dir / f"accepted-{worker}.json")["session"]
            check(attempt["message_id"] == ct["message_id"] and attempt["state"] == "accepted"
                  and attempt["native_id"] == session["native_id"] == members[worker]["native_id"]
                  and attempt["harness"] == session["harness"] == worker
                  and any(a["assignment_id"] == row["active_assignment_id"] and a["epoch"] == row["active_epoch"]
                          and a["task_id"] == row["task_id"] and a["worker"] == worker
                          and a["native_id"] == session["native_id"] and a["state"] in ("active", "completed")
                          for a in assignments), "delegation assignment mismatch")
            check(row["exec_state"] == ct["phase"] == "completed" and row["acceptance_state"] == "approved"
                  and row["kind"] == ct["kind"] == kind and row["active_worker"] == ct["worker"] == worker
                  and ct["parent"] == origin and ct["delegated"] == int(origin is not None),
                  "unverified delegation chain")
        parent_ct = by_msg[parent["active_coord_msg_id"]]
        child_ct = by_msg[child["active_coord_msg_id"]]
        check(read(run_dir / f"terminal-{parent_ct['request_id']}.json")["terminal_at_ns"] <= link["created_ns"]
              <= read(run_dir / f"dispatch-{child_ct['request_id']}.json")["dispatched_at_ns"],
              "delegation out of order")
        dispatched_tasks = [row for row, *_ in chain]
    elif profile == "default":
        check(len(p4_tasks) >= 2 and all(t["exec_state"] == "completed" and t["acceptance_state"] == "approved" for t in p4_tasks),
              "incomplete or unapproved tasks")
        check(len(events) >= 2, "missing real mailbox events")
        dispatched_tasks = p4_tasks
    elif profile == "control_rebalance":
        check(set(tasks_by_id.keys()) == {"task_1", "task_2", "task_3"}, "unexpected control_rebalance tasks")
        check(usage["turns_used"] == b["max_turns"] == 4 and actual_dispatches == 2, "expected 4 turns (2 init + 2 tasks)")
        check(usage["peer_messages_used"] == 0 and actual_sends == 0, "expected zero peer messages sent")
        t1, t2, t3 = tasks_by_id["task_1"], tasks_by_id["task_2"], tasks_by_id["task_3"]
        check(
            t1["exec_state"] == "completed" and t1["acceptance_state"] == "approved" and t1["active_worker"] == "antigravity",
            "task_1 must complete on antigravity",
        )
        check(
            t2["exec_state"] == "completed" and t2["acceptance_state"] == "approved" and t2["active_worker"] == "codex",
            "task_2 must complete on rebalanced lead codex",
        )
        check(
            t3["exec_state"] == "not_started"
            and t3["active_coord_msg_id"] is None
            and not any(a["task_id"] == "task_3" for a in assignments),
            "task_3 must not be dispatched after budget exhaustion",
        )
        d1 = read(run_dir / f"dispatch-{next(c['request_id'] for c in coord_tasks if c['message_id'] == t1['active_coord_msg_id'])}.json")
        d2 = read(run_dir / f"dispatch-{next(c['request_id'] for c in coord_tasks if c['message_id'] == t2['active_coord_msg_id'])}.json")
        codex_lead_rows = [
            r
            for r in resource_audit
            if r["event_type"] == "member_resource_updated"
            and r["worker"] == "codex"
            and r["in_flight_leases_untouched"] == 1
            and r["permissions_unchanged"] == 1
            and r["budget_unchanged"] == 1
            and json.loads(r["detail_json"]).get("dispatch_role_tag") == "lead"
        ]
        ag_sup_rows = [
            r
            for r in resource_audit
            if r["event_type"] == "member_resource_updated"
            and r["worker"] == "antigravity"
            and r["in_flight_leases_untouched"] == 1
            and r["permissions_unchanged"] == 1
            and r["budget_unchanged"] == 1
            and json.loads(r["detail_json"]).get("dispatch_role_tag") == "support"
        ]
        check(bool(codex_lead_rows) and bool(ag_sup_rows), "missing rebalance audit record to codex lead")
        reb_ns = max(int(codex_lead_rows[-1]["at_ns"]), int(ag_sup_rows[-1]["at_ns"]))
        min_reb_ns = min(int(codex_lead_rows[-1]["at_ns"]), int(ag_sup_rows[-1]["at_ns"]))
        check(int(d1["dispatched_at_ns"]) < min_reb_ns and reb_ns < int(d2["dispatched_at_ns"]), "rebalance must occur between task_1 and task_2")
        rebalance_verified = True

        ctrl_evs = _read_control_events(run_dir)
        ev_seq = [
            (e.get("event"), e.get("action"), int(e["at_ns"]))
            for e in ctrl_evs
            if (e.get("event") == "control_action" and e.get("action") in ("pause", "resume"))
            or e.get("event") in ("service_paused", "service_resumed")
        ]
        p_idx = next((i for i, x in enumerate(ev_seq) if x[0] == "control_action" and x[1] == "pause"), None)
        sp_idx = next((i for i, x in enumerate(ev_seq) if i > (p_idx if p_idx is not None else -1) and x[0] == "service_paused"), None)
        r_idx = next((i for i, x in enumerate(ev_seq) if i > (sp_idx if sp_idx is not None else -1) and x[0] == "control_action" and x[1] == "resume"), None)
        sr_idx = next((i for i, x in enumerate(ev_seq) if i > (r_idx if r_idx is not None else -1) and x[0] == "service_resumed"), None)
        check(
            None not in (p_idx, sp_idx, r_idx, sr_idx)
            and ev_seq[p_idx][2] <= ev_seq[sp_idx][2] < ev_seq[r_idx][2] <= ev_seq[sr_idx][2] < int(d2["dispatched_at_ns"]),
            "missing or out-of-order pause/resume control timeline before task_2",
        )
        pause_resume_verified = True
        dispatched_tasks = [t1, t2]
    elif profile == HANDOFF_EPOCH:
        check(set(tasks_by_id.keys()) == {"task_1"}, "unexpected handoff_epoch tasks")
        check(usage["turns_used"] == 4 and actual_dispatches == 2, "expected 4 turns (2 init + 2 attempts)")
        check(usage["peer_messages_used"] == 0 and actual_sends == 0, "expected zero peer messages")
        t1 = tasks_by_id["task_1"]
        check(
            t1["exec_state"] == "completed"
            and t1["acceptance_state"] == "approved"
            and t1["active_worker"] == "codex"
            and int(t1["active_epoch"]) == 2,
            "task_1 must complete on codex at epoch 2",
        )
        asgs_sorted = sorted((a for a in assignments if a["task_id"] == "task_1"), key=lambda a: int(a["epoch"]))
        check(
            len(asgs_sorted) == 2
            and int(asgs_sorted[0]["epoch"]) == 1
            and asgs_sorted[0]["worker"] == "antigravity"
            and asgs_sorted[0]["state"] == "handed_off"
            and int(asgs_sorted[1]["epoch"]) == 2
            and asgs_sorted[1]["worker"] == "codex"
            and asgs_sorted[1]["state"] in ("active", "completed"),
            "invalid handoff assignment epochs",
        )
        proof = read(run_dir / "a07-stale-epoch-proof.json")
        inf = proof.get("inflight_handoff_rejected")
        stale_list = proof.get("stale_epoch_rejections", [])
        ct1 = next(c for c in coord_tasks if c["message_id"] == "task_1__a1")
        check(
            isinstance(inf, Mapping)
            and inf.get("blocked") is True
            and inf.get("error") == _EXPECTED_INFLIGHT_HANDOFF_ERROR
            and inf.get("active_lease") == ct1["request_id"],
            "invalid inflight handoff protection proof",
        )
        _validate_ledger_snapshot(inf.get("before"), label="inflight before")
        _validate_ledger_snapshot(inf.get("after"), label="inflight after")
        check(
            inf["before"]["budget"] == inf["after"]["budget"]
            and inf["before"]["active_leases"] == inf["after"]["active_leases"]
            and set(inf["before"]["counts"]) == set(inf["after"]["counts"])
            and all(
                inf["after"]["counts"][k] == inf["before"]["counts"][k]
                for k in inf["before"]["counts"]
                if k != "p4_adjustments"
            )
            and inf["after"]["counts"]["p4_adjustments"] == inf["before"]["counts"]["p4_adjustments"] + 1
            and inf["before"]["counts"]["coord_tasks"] == 1
            and inf["before"]["counts"]["p4_tasks"] == 1
            and inf["before"]["budget"]["turns_used"] == 3
            and len(inf["before"]["active_leases"]) == 1
            and inf["before"]["active_leases"][0]["request_id"] == ct1["request_id"],
            "invalid inflight handoff lease/budget snapshot",
        )
        expected_stale_kinds = set(_EXPECTED_STALE_ERRORS)
        check(
            len(stale_list) == 4 and {s.get("kind") for s in stale_list} == expected_stale_kinds,
            "invalid stale epoch rejection proof",
        )
        for s in stale_list:
            _validate_ledger_snapshot(s.get("before"), label=f"{s.get('kind')} before")
            _validate_ledger_snapshot(s.get("after"), label=f"{s.get('kind')} after")
            check(
                s.get("blocked") is True
                and s.get("error") == _EXPECTED_STALE_ERRORS[s["kind"]]
                and s.get("delta_zero") is True
                and type(s.get("native_dispatch_records_before")) is int
                and type(s.get("native_dispatch_records_after")) is int
                and s["native_dispatch_records_before"] == s["native_dispatch_records_after"] == 1
                and s.get("native_dispatch_records_added") == 0
                and s["before"] == s["after"]
                and s["before"]["budget"] == {
                    "turns_used": 4,
                    "peer_messages_used": 0,
                    "delegates_used": 0,
                    "substitutions_used": 0,
                }
                and s["before"]["counts"]["p4_tasks"] == len(p4_tasks) == 1
                and s["before"]["counts"]["coord_tasks"] == actual_dispatches == 2
                and s["before"]["counts"]["messages"] == len(messages) == 2
                and s["before"]["counts"]["tw_assignments"] == len(assignments) == 2
                and s.get("stale_worker") == "antigravity"
                and s.get("stale_request_id") == ct1["request_id"]
                and s.get("stale_assignment_id") == asgs_sorted[0]["assignment_id"]
                and s.get("stale_epoch") == 1,
                "invalid stale epoch rejection proof",
            )
            if s.get("kind") == "stale_dispatch_prepare" and not is_legacy_w2c:
                inf_lease = inf["before"]["active_leases"][0]
                expected_tok_sha = hashlib.sha256(inf_lease["token"].encode("utf-8")).hexdigest()
                check(
                    s.get("lease_source") == "issued_wave1_lease"
                    and s.get("lease_token_sha256") == expected_tok_sha
                    and s.get("stale_request_id") == inf_lease["request_id"] == ct1["request_id"]
                    and s.get("stale_worker") == inf_lease["worker"] == ct1["worker"]
                    and inf_lease["message_id"] == ct1["message_id"],
                    "stale_dispatch_prepare missing real issued wave-1 lease provenance",
                )
        handoff_stale_epoch_verified = True
        dispatched_tasks = [t1]
    elif profile == A09_PEER:
        check(set(tasks_by_id.keys()) == {"probe_peer"}, "unexpected a09_peer_budget tasks")
        check(
            usage["turns_used"] == 3 and usage["turns_used"] < b["max_turns"] and actual_dispatches == 1,
            "expected 3 turns (< max_turns=4) to isolate peer message budget",
        )
        check(usage["peer_messages_used"] == 0 and actual_sends == 0, "expected zero peer messages sent")
        t1 = tasks_by_id["probe_peer"]
        check(t1["exec_state"] == "completed" and t1["acceptance_state"] == "approved" and t1["active_worker"] == "antigravity",
              "probe_peer must complete on antigravity")
        ct1 = coord_tasks[0]
        a09_rejections = _read_jsonl(run_dir / "a09-budget-rejections.jsonl")
        p_rej = _require_single_a09_rejection(
            a09_rejections,
            kind="peer_message_budget",
            error="peer message budget exhausted",
            label="peer",
            expected_native_after=_native_call_count(run_dir),
        )
        check(
            p_rej.get("request_id") == ct1["request_id"]
            and p_rej.get("worker") == "antigravity"
            and p_rej["before"]["budget"]["peer_messages_used"] == 0
            and p_rej["before"]["counts"]["coord_tasks"] == 1,
            "invalid zero-delta peer message budget rejection record",
        )
        dispatched_tasks = [t1]
    elif profile == A09_DELEGATE:
        check(set(tasks_by_id.keys()) == {"design", "verify"}, "unexpected a09_delegate_budget tasks")
        check(usage["turns_used"] == 3 and actual_dispatches == 1 and usage["delegates_used"] == 0 and actual_delegates == 0,
              "expected 3 turns and zero delegations")
        td, tv = tasks_by_id["design"], tasks_by_id["verify"]
        check(td["exec_state"] == "completed" and td["acceptance_state"] == "approved" and td["active_worker"] == "codex",
              "design must complete on codex")
        check(tv["exec_state"] == "not_started" and tv["active_coord_msg_id"] is None and not any(a["task_id"] == "verify" for a in assignments),
              "verify must not be dispatched when max_delegates=0")
        ct1 = coord_tasks[0]
        a09_rejections = _read_jsonl(run_dir / "a09-budget-rejections.jsonl")
        d_rej = _require_single_a09_rejection(
            a09_rejections,
            kind="delegate_budget",
            error="delegate budget exhausted",
            label="delegate",
            expected_native_after=_native_call_count(run_dir),
        )
        check(
            d_rej.get("request_id") == ct1["request_id"]
            and d_rej["before"]["budget"]["delegates_used"] == 0
            and d_rej["before"]["counts"]["coord_tasks"] == 1,
            "invalid zero-delta delegate budget rejection record",
        )
        dispatched_tasks = [td]
    elif profile == A09_CONCURRENCY:
        check(set(tasks_by_id.keys()) == {"slot_1", "slot_2"}, "unexpected a09_concurrency_budget tasks")
        check(usage["turns_used"] == 4 and actual_dispatches == 2, "expected 4 turns (2 init + 2 slots)")
        s1, s2 = tasks_by_id["slot_1"], tasks_by_id["slot_2"]
        check(s1["exec_state"] == "completed" and s1["acceptance_state"] == "approved"
              and s2["exec_state"] == "completed" and s2["acceptance_state"] == "approved",
              "slot_1 and slot_2 must complete")
        ct1 = next(c for c in coord_tasks if c["message_id"] == s1["active_coord_msg_id"])
        d1 = read(run_dir / f"dispatch-{ct1['request_id']}.json")
        t1_term = read(run_dir / f"terminal-{ct1['request_id']}.json")
        a09_rejections = _read_jsonl(run_dir / "a09-budget-rejections.jsonl")
        c_rej = _require_single_a09_rejection(
            a09_rejections,
            kind="concurrency_budget",
            error="concurrency budget exhausted",
            label="concurrency",
            expected_native_after=1,
        )
        leases = c_rej["before"]["active_leases"]
        check(
            c_rej.get("concurrency_entry_blocked") is True
            and _native_call_count(run_dir) == 2
            and c_rej.get("holding_request_id") == ct1["request_id"]
            and len(leases) == 1
            and leases[0]["request_id"] == ct1["request_id"]
            and leases[0]["message_id"] == ct1["message_id"]
            and leases[0]["worker"] == ct1["worker"]
            and leases[0]["phase"] in ("leased", "submitting", "busy")
            and int(d1["dispatched_at_ns"]) <= int(c_rej["at_ns"]) <= int(t1_term["terminal_at_ns"]),
            "concurrency rejection did not preserve sole active lease inside slot_1 window",
        )
        if not is_legacy_w2c:
            check(
                c_rej.get("entry") == "coordination.claim+require_concurrency_slot"
                and "claim_result" in c_rej
                and c_rej["claim_result"] is None
                and c_rej.get("sqlite_total_changes_delta") == 0
                and c_rej.get("pending_task_message_id") == s2["active_coord_msg_id"]
                and c_rej.get("pending_task_worker") == s2["active_worker"] != ct1["worker"]
                and c_rej.get("pending_worker_state") == "managed_idle"
                and type(c_rej.get("holding_until_ns")) is int
                and type(c_rej.get("holding_until_ns_after")) is int
                and c_rej["holding_until_ns"] == c_rej["holding_until_ns_after"]
                and c_rej["holding_until_ns"] > int(c_rej["at_ns"]),
                "concurrency rejection missing real scheduling/lease entry proof",
            )
        dispatched_tasks = [s1, s2]
    elif profile == DETACHED_DISCONNECT:
        check(set(tasks_by_id.keys()) == {"wave_1", "wave_2"}, "unexpected detached_disconnect tasks")
        check(usage["turns_used"] == 4 and actual_dispatches == 2, "expected 4 turns (2 init + 2 waves)")
        w1, w2 = tasks_by_id["wave_1"], tasks_by_id["wave_2"]
        check(w1["exec_state"] == "completed" and w1["acceptance_state"] == "approved"
              and w2["exec_state"] == "completed" and w2["acceptance_state"] == "approved",
              "wave_1 and wave_2 must complete")
        disc_evs = _read_jsonl(run_dir / "disconnect-events.jsonl")
        conn_ev = next((e for e in disc_evs if e.get("event") == "client_connected"), None)
        disc_ev = next((e for e in disc_evs if e.get("event") == "client_disconnected"), None)
        check(conn_ev is not None and disc_ev is not None and int(conn_ev["at_ns"]) < int(disc_ev["at_ns"]),
              "missing real upper-layer connect/disconnect socket events")
        check(
            conn_ev.get("run") == disc_ev.get("run") == run_dir.name
            and conn_ev.get("service_pid") == disc_ev.get("service_pid") == started["pid"]
            and conn_ev.get("service_sid") == disc_ev.get("service_sid") == started["sid"]
            and isinstance(conn_ev.get("client_id"), str) and bool(conn_ev["client_id"])
            and conn_ev["client_id"] == disc_ev.get("client_id"),
            "disconnect event service or client identity mismatch",
        )
        disconnect_ns = int(disc_ev["at_ns"])
        ct2 = next(c for c in coord_tasks if c["message_id"] == w2["active_coord_msg_id"])
        wave2_rid = ct2["request_id"]
        d2 = read(run_dir / f"dispatch-{wave2_rid}.json")
        t2_term = read(run_dir / f"terminal-{wave2_rid}.json")
        check(
            int(conn_ev["at_ns"]) < disconnect_ns < int(d2["dispatched_at_ns"]) <= int(t2_term["terminal_at_ns"]) <= int(closed["at"]),
            "wave_2 was not dispatched, completed, and closed after client disconnect",
        )
        reconn_candidates = [
            e
            for e in disc_evs
            if e.get("event") == "client_reconnected" and int(e["at_ns"]) > disconnect_ns
        ]
        check(bool(reconn_candidates), "missing client_reconnected event")
        reconn_ev = min(reconn_candidates, key=lambda e: int(e["at_ns"]))
        reconn_ns = int(reconn_ev["at_ns"])
        check(
            reconn_ev.get("run") == run_dir.name
            and reconn_ev.get("service_pid") == started["pid"]
            and reconn_ev.get("service_sid") == started["sid"]
            and reconn_ev.get("client_id") == disc_ev["client_id"]
            and isinstance(conn_ev.get("client_digest"), str)
            and bool(conn_ev["client_digest"])
            and reconn_ev.get("connection_id") == conn_ev["client_digest"],
            "reconnect event service or connection identity mismatch",
        )
        # Ensure ALL clients connected before reconn_ns disconnected before wave_2 dispatch (no second concurrent online client!).
        connected_clients = {
            e.get("client_id"): int(e["at_ns"])
            for e in disc_evs
            if e.get("event") == "client_connected" and int(e["at_ns"]) <= reconn_ns
        }
        disconnected_clients = {
            e.get("client_id"): int(e["at_ns"])
            for e in disc_evs
            if e.get("event") == "client_disconnected" and int(e["at_ns"]) < int(d2["dispatched_at_ns"])
        }
        check(
            bool(connected_clients)
            and all(cid in disconnected_clients and disconnected_clients[cid] > cat for cid, cat in connected_clients.items()),
            "unexpected concurrent online client or reconnect during disconnect window",
        )
        check(
            int(closed["at"]) < reconn_ns and int(t2_term["terminal_at_ns"]) < reconn_ns,
            "wave_2 finished after client_reconnected",
        )
        w2_read = next(
            (e for e in events if e["source_task"] == w2["active_coord_msg_id"] and e["operation"] == "read"),
            None,
        )
        check(
            w2_read is not None
            and disconnect_ns < int(d2["dispatched_at_ns"]) <= int(w2_read["at_ns"]) <= int(t2_term["terminal_at_ns"]) < reconn_ns,
            "wave_2 read event not inside disconnect window",
        )
        work_ev_path = run_dir / "disconnect-work-evidence.json"
        check(work_ev_path.is_file() and not work_ev_path.is_symlink(), "missing disconnect-work-evidence.json")
        work_ev = read(work_ev_path)
        expected_w2_payload = {
            "task_id": "wave_2",
            "message_id": w2["active_coord_msg_id"],
            "request_id": wave2_rid,
            "worker": w2["active_worker"],
            "message_sha256": hashlib.sha256(messages[w2["active_coord_msg_id"]]["body"].encode("utf-8")).hexdigest(),
            "read_receipt_verified": True,
            "expected_output": "read_verified_ack",
            "test_passed": True,
        }
        expected_w2_sha = hashlib.sha256(encode(expected_w2_payload).encode("utf-8")).hexdigest()
        check(
            all(work_ev.get(k) == v for k, v in expected_w2_payload.items())
            and work_ev.get("test_evidence_sha256") == w2["test_evidence_sha256"] == expected_w2_sha
            and disconnect_ns < int(t2_term["terminal_at_ns"]) <= int(work_ev["written_at_ns"]) <= int(closed["at"]) < reconn_ns,
            "disconnect work/test persistent evidence outside disconnect window",
        )
        svc_stat = read_status(db)
        check(
            svc_stat is not None
            and svc_stat.get("state") == "completed"
            and svc_stat.get("pid") == started["pid"]
            and disconnect_ns < int(svc_stat["updated_ns"]) < reconn_ns,
            "service status not persisted inside disconnect window",
        )
        disconnect_continuation_verified = True
        dispatched_tasks = [w1, w2]
    else:
        check(set(tasks_by_id.keys()) == {"task_1", "task_2"}, "unexpected control_stop tasks")
        check(usage["turns_used"] == 3 and actual_dispatches == 1, "expected 3 turns (2 init + task_1)")
        check(usage["peer_messages_used"] == 0 and actual_sends == 0, "expected zero peer messages sent")
        t1, t2 = tasks_by_id["task_1"], tasks_by_id["task_2"]
        check(
            t1["exec_state"] == "completed" and t1["acceptance_state"] == "approved" and t1["active_worker"] == "antigravity",
            "task_1 must complete on antigravity",
        )
        check(
            t2["exec_state"] == "not_started"
            and t2["active_coord_msg_id"] is None
            and not any(a["task_id"] == "task_2" for a in assignments),
            "task_2 must not be dispatched after stop-from-paused",
        )
        ctrl_evs = _read_control_events(run_dir)
        ev_seq = [
            (e.get("event"), e.get("action"), e.get("finalized"), int(e["at_ns"]))
            for e in ctrl_evs
            if (e.get("event") == "control_action" and e.get("action") in ("pause", "stop"))
            or e.get("event") == "service_paused"
        ]
        p_idx = next((i for i, x in enumerate(ev_seq) if x[0] == "control_action" and x[1] == "pause"), None)
        sp_idx = next((i for i, x in enumerate(ev_seq) if i > (p_idx if p_idx is not None else -1) and x[0] == "service_paused"), None)
        s_idx = next(
            (i for i, x in enumerate(ev_seq) if i > (sp_idx if sp_idx is not None else -1) and x[0] == "control_action" and x[1] == "stop" and x[2] is True),
            None,
        )
        check(
            None not in (p_idx, sp_idx, s_idx) and ev_seq[p_idx][3] <= ev_seq[sp_idx][3] < ev_seq[s_idx][3],
            "missing or out-of-order pause->stop control timeline",
        )
        stop_from_paused_verified = True
        dispatched_tasks = [t1]

    for t in dispatched_tasks:
        spec = json.loads(t["spec_json"])
        req_tools = set(spec.get("required_tools", ()))
        mid = t["active_coord_msg_id"]
        check(mid is not None, f"task {t['task_id']} missing coord message")
        if "get_message" in req_tools:
            check(
                any(e["source_task"] == mid and e["operation"] == "read" and e["actor"] == t["active_worker"] for e in events),
                f"task {t['task_id']} missing read receipt",
            )
        if "send_message" in req_tools:
            check(
                any(e["source_task"] == mid and e["operation"] == "send" and e["actor"] == t["active_worker"] for e in events),
                f"task {t['task_id']} missing required peer send",
            )
        if t["kind"] == "message":
            check(t["comm_state"] == "read_verified", f"peer message {t['task_id']} not read_verified")

    def _max_overlap(wins: list[tuple[str, int, int]]) -> int:
        best = 0
        for i in range(len(wins)):
            for j in range(i + 1, len(wins)):
                if wins[i][0] == wins[j][0]:
                    continue
                ov = min(wins[i][2], wins[j][2]) - max(wins[i][1], wins[j][1])
                if ov > best:
                    best = ov
        return best

    # Host-observed dispatch windows are diagnostic only; NEVER treated as native overlap proof.
    host_windows = []
    for dpath in sorted(run_dir.glob("dispatch-*.json")):
        d = read(dpath)
        tpath = run_dir / f"terminal-{d['request_id']}.json"
        if tpath.is_file():
            t = read(tpath)
            host_windows.append((d["worker"], int(d["dispatched_at_ns"]), int(t["terminal_at_ns"])))
    host_overlap_ns = _max_overlap(host_windows)

    allowed_send_errors: Tuple[str, ...] = ()
    if profile == "control_rebalance":
        allowed_send_errors = ("turn budget exhausted",)
    elif profile in ("control_stop", A09_PEER):
        allowed_send_errors = ("peer message budget exhausted",)
    observed_send_errors: list[str] = []

    native_windows: list[tuple[str, int, int]] = []
    native_windows_by_rid: Dict[str, Tuple[int, int]] = {}
    native_overlap_ns = 0
    native_verified = False
    run_native_checks = (not skip_native_rpc and not os.environ.get("P4_SKIP_NATIVE_RPC")) or (
        codex_thread_reader is not None and ag_calls_reader is not None
    )
    if run_native_checks:
        outputs = {}
        verified_calls_by_rid: Dict[str, List[Any]] = {}
        codex_acc = SessionRef(**read(run_dir / "accepted-codex.json")["session"])
        ag_acc = SessionRef(**read(run_dir / "accepted-antigravity.json")["session"])
        if codex_thread_reader is not None:
            thread = codex_thread_reader(codex_acc.native_id)
        else:
            with StdioRpc([codex_executable(), "app-server"], str(ROOT), experimental_api=True, timeout=20) as rpc:
                thread = rpc("thread/read", {"threadId": codex_acc.native_id, "includeTurns": True})["thread"]
        check(thread["id"] == codex_acc.native_id and thread["ephemeral"] is False, "codex thread scope mismatch")
        turns_by_id = {t["id"]: t for t in thread["turns"]}
        if engineering:
            if is_fallback:
                expected_turns = [
                    attempts[by_msg["build__a1"]["request_id"]]["native_turn_id"],
                    attempts[by_msg[tasks_by_id["build"]["active_coord_msg_id"]]["request_id"]]["native_turn_id"],
                    attempts[by_msg[tasks_by_id["consume"]["active_coord_msg_id"]]["request_id"]]["native_turn_id"],
                ]
            else:
                expected_turns = [attempts[by_msg[tasks_by_id[t]["active_coord_msg_id"]]["request_id"]]["native_turn_id"]
                                  for t in ("build", "consume")]
            if not started["surrogate"]:
                expected_turns.insert(0, read(run_dir / "codex-baseline.json")["turn"])
            check([t["id"] for t in thread["turns"]] == expected_turns, "unexpected engineering turns")
        if profile in ("control_stop", A09_PEER):
            baseline_path = run_dir / "codex-baseline.json"
            if baseline_path.is_file():
                check(
                    thread["turns"] and thread["turns"][-1]["id"] == read(baseline_path)["turn"],
                    f"unexpected codex business turn in {profile}",
                )
            else:
                check(len(thread["turns"]) <= 1, f"unexpected codex business turn in {profile}")
        obs_by_rid = {
            o["request_id"]: json.loads(o["payload"])
            for o in observations
            if o["kind"] == "terminal_candidate"
        }
        for ct in coord_tasks:
            rid = ct["request_id"]
            att = attempts.get(rid)
            check(att is not None and att["state"] == "accepted", f"missing accepted dispatch for {rid}")
            term = obs_by_rid.get(rid)
            check(term is not None and term.get("status") == "completed", f"missing completed terminal for {rid}")
            msg_row = messages[ct["message_id"]]
            msg_obj = Message(**{k: msg_row[k] for k in Message.__dataclass_fields__})
            d_meta = read(run_dir / f"dispatch-{rid}.json")
            if profile in (DELEGATION, eng.PROFILE, eng.FALLBACK_PROFILE):
                check(d_meta["instruction"] == _control_instruction(profile, ct["worker"]),
                      "wrong delegation instruction")
            expected_input = notification(msg_obj, rid, mailbox_instruction=d_meta.get("instruction"))
            expected_peers = json.loads(members[ct["worker"]]["peers"])
            if engineering:
                tid = task_ids[ct["message_id"]]
            if att["harness"] == "codex":
                turn = turns_by_id.get(att["native_turn_id"])
                check(turn is not None, f"missing codex native turn {att['native_turn_id']}")
                calls = codex_calls(turn, expected_input, server=SERVER, allowed_send_errors=allowed_send_errors)
                if profile in (DELEGATION, A09_DELEGATE):
                    outputs["design"] = _codex_delegation_reply(turn)
                if engineering:
                    if is_fallback:
                        calls = eng.audit_fallback_calls(calls, tid, ct, source, sha)
                        if ct["message_id"] == "build__a1":
                            rep = _engineering_reply(turn["items"][-1]["text"])
                            check(rep.get("approach") == "primary" and rep.get("feasible") is False,
                                  "invalid primary infeasible reply")
                        elif tid in replies:
                            outputs[tid] = _engineering_reply(turn["items"][-1]["text"])
                    else:
                        calls = eng.audit_calls(calls, tid, ct, source, sha)
                        if tid in replies:
                            outputs[tid] = _engineering_reply(turn["items"][-1]["text"])
                observed_send_errors.extend(
                    _verify_tool_calls_against_ledger(
                        calls,
                        events,
                        codex_acc,
                        ct,
                        messages,
                        expected_peers=expected_peers,
                        allowed_send_errors=allowed_send_errors,
                    )
                )
                win = _extract_codex_native_window(turn)
                if win is not None:
                    native_windows.append((ct["worker"], win[0], win[1]))
                    native_windows_by_rid[rid] = win
            elif att["harness"] == "antigravity":
                if ag_calls_reader is not None:
                    calls = ag_calls_reader(run_dir, ag_acc, rid, expected_input, term)
                else:
                    calls = ag_calls(
                        run_dir,
                        ag_acc,
                        rid,
                        expected_input,
                        term,
                        server=SERVER,
                        allow_prefix=True,
                        allowed_send_errors=allowed_send_errors,
                    )
                if engineering:
                    if is_fallback:
                        calls = eng.audit_fallback_calls(calls, tid, ct, source, sha)
                    else:
                        calls = eng.audit_calls(calls, tid, ct, source, sha)
                    if tid in replies:
                        outputs[tid] = _engineering_reply(_ag_final_text(run_dir, ag_acc, rid))
                observed_send_errors.extend(
                    _verify_tool_calls_against_ledger(
                        calls,
                        events,
                        ag_acc,
                        ct,
                        messages,
                        expected_peers=expected_peers,
                        allowed_send_errors=allowed_send_errors,
                    )
                )
                win = (
                    ag_window_reader(run_dir, ag_acc, rid, term)
                    if ag_window_reader is not None
                    else _extract_ag_native_window(run_dir, ag_acc, rid, term)
                )
                if win is not None:
                    native_windows.append((ct["worker"], win[0], win[1]))
                    native_windows_by_rid[rid] = win
            if profile in (DELEGATION, A09_DELEGATE):
                check([name for name, _, _ in calls] == ["get_message"], "unexpected delegation tool sequence")
            verified_calls_by_rid[rid] = calls
        native_overlap_ns = _max_overlap(native_windows)
        if profile == DELEGATION:
            outputs["verify"] = _ag_delegation_reply(run_dir, ag_acc, child_ct["request_id"])
            values = outputs["design"]["values"]
            check(messages[parent_ct["message_id"]]["body"] == request["tasks"][0]["approaches"][0]["body"]
                  and messages[child_ct["message_id"]]["body"] == request["tasks"][1]["approaches"][0]["body"] + "\n" + encode(values)
                  and outputs["verify"] == sorted(set(values)), "delegation input or result mismatch")
            for tid, ct in (("design", parent_ct), ("verify", child_ct)):
                check(tasks_by_id[tid]["test_evidence_sha256"] == _delegation_digest(tid, ct["request_id"], outputs[tid]),
                      "delegation evidence mismatch")
        elif profile == HANDOFF_EPOCH:
            check(
                len(coord_tasks) == 2
                and {ct["worker"] for ct in coord_tasks} == {"antigravity", "codex"},
                "handoff_epoch must run 1 turn on each worker",
            )
        elif profile == A09_DELEGATE:
            check(len(coord_tasks) == 1 and coord_tasks[0]["worker"] == "codex", "expected only codex design turn")
        elif profile == A09_CONCURRENCY:
            check(native_overlap_ns <= 0, "serial concurrency window must not overlap")
        elif profile == DETACHED_DISCONNECT:
            check(disconnect_ns is not None and wave2_rid is not None, "missing disconnect wave_2 evidence")
            w2_win = native_windows_by_rid.get(wave2_rid)
            if ag_window_reader is None and not started.get("surrogate") and not skip_native_rpc:
                check(w2_win is not None, "missing native window for wave_2 after disconnect")
            if w2_win is not None:
                check(w2_win[1] > disconnect_ns, "wave_2 native window did not execute after client disconnect")
        elif engineering:
            check(encode(outputs) == encode(replies), "engineering result mismatch")
        elif profile == "default":
            check(native_overlap_ns > 0, "native parallel overlap evidence missing or serial")
        elif profile == "control_rebalance":
            check("turn budget exhausted" in observed_send_errors, "missing turn budget exhausted rejection proof")
        elif profile in ("control_stop", A09_PEER):
            check("peer message budget exhausted" in observed_send_errors, "missing peer message budget exhausted rejection proof")
        if profile in (HANDOFF_EPOCH, A09_PEER, A09_DELEGATE, A09_CONCURRENCY):
            check(
                len(verified_calls_by_rid) == len(coord_tasks) == _native_call_count(run_dir)
                and all(
                    (run_dir / f"dispatch-{ct['request_id']}.json").is_file()
                    and verified_calls_by_rid[ct["request_id"]]
                    for ct in coord_tasks
                ),
                f"dispatch record count mismatch with verified native calls in {profile}",
            )
        native_verified = True

    out = {
        "audit": "PASS" if (native_verified and not started.get("surrogate") and not skip_native_rpc and codex_thread_reader is None
                            and ag_calls_reader is None and ag_window_reader is None) else (
            "PASS_OFFLINE_VERIFIED" if native_verified else "PASS_SURROGATE"
        ),
        "run": run_dir.name,
        "closed_state": closed["state"],
        "tasks": {
            t["task_id"]: {
                "exec": t["exec_state"],
                "acceptance": t["acceptance_state"],
                "worker": t["active_worker"],
                "epoch": t["active_epoch"],
            }
            for t in p4_tasks
        },
        "budget_usage": usage,
        "coord_task_count": actual_dispatches,
        "mailbox_event_count": len(events),
        "assignment_count": len(assignments),
        "adjustment_count": len(adjustments),
        "a09_negatives_passed": True,
        "host_dispatch_overlap_ms": round(host_overlap_ns / 1e6, 3),
        "native_parallel_overlap_ms": round(native_overlap_ns / 1e6, 3),
        "native_parallel_overlap_verified": native_verified and native_overlap_ns > 0,
        "parallel_overlap_verified": native_verified and native_overlap_ns > 0,
        "native_rpc_verified": native_verified,
    }
    if profile in (HANDOFF_EPOCH, A09_CONCURRENCY):
        out["lease_counterexample_mode"] = "legacy_unverified" if is_legacy_w2c else "strict_verified"
        if is_legacy_w2c:
            out["legacy_unverified_lease_counterexample"] = True
    if engineering:
        out.update(profile=profile, engineering_verified=out["audit"] == "PASS")
        if is_fallback:
            out["fallback_substitution_verified"] = fallback_substitution_verified
    elif profile == DELEGATION:
        out.update(profile=profile, delegation_verified=native_verified)
    elif profile == HANDOFF_EPOCH:
        out.update(profile=profile, handoff_stale_epoch_verified=handoff_stale_epoch_verified)
    elif profile in (A09_PEER, A09_DELEGATE, A09_CONCURRENCY):
        out.update(
            profile=profile,
            budget_rejection_verified=observed_send_errors if profile == A09_PEER else [r["error"] for r in a09_rejections],
            zero_delta_rejections=len(a09_rejections),
        )
    elif profile == DETACHED_DISCONNECT:
        out.update(profile=profile, disconnect_continuation_verified=disconnect_continuation_verified)
    elif profile != "default":
        out["profile"] = profile
        out["budget_rejection_verified"] = observed_send_errors
        if profile == "control_rebalance":
            out["rebalance_verified"] = rebalance_verified
            out["pause_resume_verified"] = pause_resume_verified
        else:
            out["stop_from_paused_verified"] = stop_from_paused_verified
    return out


def apply_control_action(
    run_dir: Path,
    action: str,
    *,
    actor: str,
    reason: str = "",
    channel_home: Optional[Path] = None,
) -> Dict[str, Any]:
    """Write service control action and, if stopping while paused, finalize and revoke grants."""
    run_dir = run_dir.resolve()
    db = run_dir / "runtime.sqlite"
    write_control(db, action, actor=actor, reason=reason)
    finalized = False
    if action == "stop" and (run_dir / "paused.json").is_file() and not (run_dir / "closed.json").exists():
        resolved_home = channel_home
        if resolved_home is None and (run_dir / "started.json").is_file():
            raw_home = read(run_dir / "started.json").get("channel_home")
            if isinstance(raw_home, str) and raw_home:
                resolved_home = Path(raw_home)
        if resolved_home is None:
            resolved_home = CHANNEL_HOME
        resolved_home.mkdir(parents=True, mode=0o700, exist_ok=True)
        with HostLock(resolved_home), HostLock(db):
            if (run_dir / "paused.json").is_file() and not (run_dir / "closed.json").exists():
                pointer = resolved_home / "active.json"
                if pointer.exists() and read(pointer).get("run") == run_dir.name:
                    os.replace(pointer, run_dir / "spent.json")
                elif (run_dir / "paused-grant.json").exists():
                    os.replace(run_dir / "paused-grant.json", run_dir / "spent.json")
                (run_dir / "paused.json").unlink(missing_ok=True)
                record(
                    run_dir / "closed.json",
                    {
                        "state": "stopped",
                        "stopped_from": "paused",
                        "actor": actor,
                        "reason": reason,
                        "at": time.time_ns(),
                        "files": _p4_sources(),
                    },
                )
                finalized = True
    _append_control_event(
        run_dir,
        {
            "event": "control_action",
            "action": action,
            "actor": actor,
            "reason": reason,
            "finalized": finalized,
        },
    )
    return {"ok": True, "run": run_dir.name, "action": action, "finalized": finalized}


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="P4 live orchestration runner & audit")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_prep = sub.add_parser("prepare")
    p_prep.add_argument("--goal", required=True)
    p_prep.add_argument("--max-turns", type=int, default=8)
    p_prep.add_argument("--max-peer-messages", type=int, default=4)
    p_prep.add_argument("--max-delegates", type=int, default=1)
    p_prep.add_argument("--max-seconds", type=int, default=300)
    p_prep.add_argument("--parallel", type=int, default=2)
    p_prep.add_argument("--profile", choices=CONTROL_PROFILES, default="default")

    p_run = sub.add_parser("run")
    p_run.add_argument("--id", required=True, type=uuid.UUID)
    p_run.add_argument("--approval", required=True)
    p_run.add_argument("--approve-channel-tools", action="store_true")
    p_run.add_argument("--detached", action="store_true")
    p_run.add_argument("--max-seconds", type=float, default=None)

    p_stat = sub.add_parser("status")
    p_stat.add_argument("--id", required=True, type=uuid.UUID)

    p_reconn = sub.add_parser("reconnect")
    p_reconn.add_argument("--id", required=True, type=uuid.UUID)
    p_reconn.add_argument("--actor", required=True)
    p_reconn.add_argument("--reason", default="operator_reconnected")

    p_ctrl = sub.add_parser("control")
    p_ctrl.add_argument("--id", required=True, type=uuid.UUID)
    p_ctrl.add_argument("--action", required=True, choices=("pause", "stop", "resume"))
    p_ctrl.add_argument("--actor", required=True)
    p_ctrl.add_argument("--reason", default="")

    p_reb = sub.add_parser("rebalance")
    p_reb.add_argument("--id", required=True, type=uuid.UUID)
    p_reb.add_argument("--lead", required=True)
    p_reb.add_argument("--support", required=True)
    p_reb.add_argument("--operator", required=True)
    p_reb.add_argument("--note", default="")

    p_frz = sub.add_parser("freeze")
    p_frz.add_argument("--id", required=True, type=uuid.UUID)

    p_aud = sub.add_parser("audit")
    p_aud.add_argument("--id", required=True, type=uuid.UUID)
    p_aud.add_argument("--skip-native-rpc", action="store_true")

    args = parser.parse_args(list(argv) if argv is not None else None)
    os.umask(0o077)
    if args.cmd == "prepare":
        run_dir, approval, proposal = prepare_run(
            args.goal,
            max_turns=args.max_turns,
            max_peer_messages=args.max_peer_messages,
            max_delegates=args.max_delegates,
            max_seconds=args.max_seconds,
            parallel=args.parallel,
            profile=args.profile,
        )
        print(json.dumps({"run": run_dir.name, "approval": approval, "proposal": proposal}, ensure_ascii=False))
        return 0

    run_dir = P4_RUNS / args.id.hex
    db = run_dir / "runtime.sqlite"
    if args.cmd == "run":
        validate_run_request(
            run_dir,
            args.approval,
            approve_channel_tools=args.approve_channel_tools,
            configured_fn=configured,
            verify_sources=True,
        )
        if args.detached:
            cmd_args = [
                sys.executable,
                "-m",
                "multi_harness.scheduling.p4_live",
                "run",
                "--id",
                run_dir.name,
                "--approval",
                args.approval,
                "--approve-channel-tools",
            ]
            if args.max_seconds is not None:
                cmd_args.extend(["--max-seconds", str(args.max_seconds)])
            out_log = (run_dir / "service.log").open("ab")
            proc = subprocess.Popen(
                cmd_args,
                cwd=str(ROOT),
                stdin=subprocess.DEVNULL,
                stdout=out_log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )
            out_log.close()
            print(json.dumps({"detached": True, "pid": proc.pid, "run": run_dir.name}))
            return 0
        summary = run_p4_session(
            run_dir,
            args.approval,
            approve_channel_tools=args.approve_channel_tools,
            max_seconds=args.max_seconds,
        )
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    if args.cmd == "status":
        svc_status = read_status(db) if db.is_file() else None
        print(json.dumps({"run": run_dir.name, "service_status": svc_status or {"state": "NOT_STARTED"}}, ensure_ascii=False))
        return 0

    if args.cmd == "reconnect":
        raise RuntimeError("local self-filled reconnect forbidden; use observer /reconnect with live client nonce")

    if args.cmd == "control":
        print(json.dumps(apply_control_action(run_dir, args.action, actor=args.actor, reason=args.reason), ensure_ascii=False))
        return 0

    if args.cmd == "rebalance":
        from .resources import ResourceRegistry

        started = read(run_dir / "started.json")
        with ResourceRegistry(db) as reg:
            updated = reg.set_lead_support(
                started["project"],
                lead_workers=[args.lead],
                support_workers=[args.support],
                operator=args.operator,
                note=args.note,
            )
        print(json.dumps({"ok": True, "updated": [m.worker for m in updated]}))
        return 0

    if args.cmd == "freeze":
        with HostLock(CHANNEL_HOME):
            started = read(run_dir / "started.json")
            check(fenced(started), "former operator still active")
            if not (run_dir / "closed.json").exists():
                if db.is_file():
                    with HostLock(db):
                        from ..coordination import Coordination

                        with closing(Coordination(db)) as c:
                            c.restart(started["project"], prior_executor_fenced=True)
                record(run_dir / "closed.json", {"state": "BLOCKED", "at": time.time_ns(), "files": _p4_sources()})
            pointer = CHANNEL_HOME / "active.json"
            if pointer.exists() and read(pointer).get("run") == run_dir.name:
                os.replace(pointer, run_dir / "spent.json")
            elif (run_dir / "paused-grant.json").exists():
                os.replace(run_dir / "paused-grant.json", run_dir / "spent.json")
        print(json.dumps({"frozen": True, "run": run_dir.name}))
        return 0

    if args.cmd == "audit":
        print(json.dumps(audit_run(run_dir, skip_native_rpc=args.skip_native_rpc), ensure_ascii=False))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
