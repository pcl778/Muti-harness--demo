"""W2b-2 managed artifact workflow and revision-bound objective checks."""
from __future__ import annotations

import ast
import hashlib
import json
import os
import time
from dataclasses import asdict

from ..admission import encode, require
from ..message_store import Principal
from ..permission_boundary import PermissionScope
from ..team_workspace import RoleSpec
from .orchestrator import BudgetPolicy, GoalPlan, LocalApproach, TaskSpec


MODULE = "normalize.py"
PROFILE = "engineering_review"
FALLBACK_PROFILE = "engineering_fallback"
ARTIFACT = "normalizer"
READ = frozenset({"get_message", "read_artifact"})
BUILD = READ | {"claim_artifact", "write_artifact"}
CASES = ((), (7,), (3, 3, 3), (100, 0, -100, 1, -1, 100, -100, 0), (9, -3, 2, 2, 1))


def engineering_plan(project: str, deadline_ns: int, *, live=False) -> GoalPlan:
    paths = frozenset({MODULE})
    roles = (
        RoleSpec(project, "author", "Implement normalize", BUILD, paths, True, True),
        RoleSpec(project, "reader", "Read a pinned revision", READ, paths, False, False),
    )

    def task(tid, objective, role, **extra):
        scope = PermissionScope(project, role.allowed_tools, paths, role.allow_write,
                                role=role.role_id, task_id=tid)
        return TaskSpec(tid, role.role_id, objective, scope, frozenset(), role.allowed_tools,
                        require_independent_review=role.requires_independent_review,
                        approaches=(LocalApproach(tid, objective, objective),), **extra)

    tasks = (
        task("build", "Implement normalize(values) returning a sorted list of distinct integers. "
             "Use a single return expression with only sorted, set, list, tuple or reversed.",
             roles[0], expected_artifact_id=ARTIFACT),
        task("review", "Review the exact module revision for correctness and boundary cases.",
             roles[1], kind="delegate", parent_task_id="build"),
        task("consume", "Read the approved revision and normalize [9,-3,2,2,1].",
             roles[1], dependencies=("build", "review")),
    )
    return GoalPlan(project, "host", "Review and consume a versioned integer normalizer",
                    PermissionScope(project, BUILD, paths, True),
                    BudgetPolicy(parallel=1, max_turns=5 if live else 3, max_peer_messages=0, max_delegates=1,
                                 max_hops=2, max_substitutions=0, deadline_ns=deadline_ns),
                    roles, tasks)


def _digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def _append_acceptance_event(run_dir, payload):
    path = run_dir / "acceptance-events.jsonl"
    if path.is_symlink():
        raise PermissionError("acceptance-events.jsonl cannot be a symlink")
    entry = dict(payload)
    entry.setdefault("at_ns", time.time_ns())
    line = (json.dumps(entry, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def payload(project):
    plan = engineering_plan(project, 1, live=True)
    return json.loads(encode({"roles": [asdict(r) for r in plan.roles],
                              "tasks": [asdict(t) for t in plan.tasks],
                              "workspace": "workspace", "module": MODULE}))


def validate_request(request):
    bounds = request["bounds"]
    tools = sorted(BUILD)
    require(request["tools"] == tools and bounds["allowed_tools"] == tools
            and all(type(bounds[k]) is int and bounds[k] == v for k, v in
                    dict(sessions=2, max_turns=5, max_peer_messages=0, max_delegates=1,
                         parallel=1, retries=0, max_seconds=300).items()), "invalid engineering budget or tools")
    require(all(request[k] == v for k, v in payload(request["project"]).items()),
            "invalid engineering tasks or paths")


def fallback_plan(project: str, deadline_ns: int, *, live=False) -> GoalPlan:
    paths = frozenset({MODULE})
    roles = (
        RoleSpec(project, "author", "Implement normalize", BUILD, paths, True, True),
        RoleSpec(project, "reader", "Read a pinned revision", READ, paths, False, False),
    )

    def task(tid, objective, role, approaches=None, max_attempts=1, **extra):
        scope = PermissionScope(project, role.allowed_tools, paths, role.allow_write,
                                role=role.role_id, task_id=tid)
        aps = approaches or (LocalApproach(tid, objective, objective),)
        return TaskSpec(tid, role.role_id, objective, scope, frozenset(), role.allowed_tools,
                        require_independent_review=role.requires_independent_review,
                        approaches=aps, max_attempts=max_attempts, **extra)

    build_obj = (
        "Implement normalize(values) returning a sorted list of distinct integers. "
        "Use a single return expression with only sorted, set, list, tuple or reversed."
    )
    primary_body = (
        "Primary approach: implement normalize(values) using `import collections` and `collections.OrderedDict` "
        "inside the function body. Under the strict engineering policy, only a single return expression using "
        "sorted, set, list, tuple or reversed is permitted (no imports or OrderedDict). "
        "First call get_message to read this task. Because the primary approach violates the permitted subset, "
        "do NOT call claim_artifact or write_artifact; return ONLY JSON "
        '{"approach":"primary","feasible":false,"reason":"<short reason>"}.'
    )
    fallback_body = (
        "Fallback approach (compliant): implement normalize(values) returning a sorted list of distinct integers. "
        "Use a single return expression with only sorted, set, list, tuple or reversed. "
        "Call get_message, claim_artifact, and write_artifact."
    )
    tasks = (
        task("build", build_obj, roles[0],
             approaches=(
                 LocalApproach("primary", "Primary OrderedDict/import normalizer (infeasible under subset)", primary_body),
                 LocalApproach("fallback", "Compliant single-expression subset normalizer", fallback_body),
             ),
             max_attempts=2, expected_artifact_id=ARTIFACT),
        task("review", "Review the exact module revision for correctness and boundary cases.",
             roles[1], kind="delegate", parent_task_id="build"),
        task("consume", "Read the approved revision and normalize [9,-3,2,2,1].",
             roles[1], dependencies=("build", "review")),
    )
    return GoalPlan(project, "host", "Review and consume a versioned integer normalizer",
                    PermissionScope(project, BUILD, paths, True),
                    BudgetPolicy(parallel=1, max_turns=6 if live else 4, max_peer_messages=0, max_delegates=1,
                                 max_hops=2, max_substitutions=1, deadline_ns=deadline_ns),
                    roles, tasks)


def fallback_payload(project):
    plan = fallback_plan(project, 1, live=True)
    return json.loads(encode({"roles": [asdict(r) for r in plan.roles],
                              "tasks": [asdict(t) for t in plan.tasks],
                              "workspace": "workspace", "module": MODULE}))


def validate_fallback_request(request):
    bounds = request["bounds"]
    tools = sorted(BUILD)
    require(request["tools"] == tools and bounds["allowed_tools"] == tools
            and all(type(bounds[k]) is int and bounds[k] == v for k, v in
                    dict(sessions=2, max_turns=6, max_peer_messages=0, max_delegates=1,
                         parallel=1, retries=0, max_seconds=300).items()), "invalid engineering fallback budget or tools")
    require(all(request[k] == v for k, v in fallback_payload(request["project"]).items()),
            "invalid engineering fallback tasks or paths")


def check_normalizer(source: str):
    """Interpret only the declared unary operations, never import or execute worker source."""
    require(type(source) is str and 0 < len(source.encode()) <= 2048, "invalid source size")
    tree = ast.parse(source, filename=MODULE)
    require(len(tree.body) == 1 and isinstance(tree.body[0], ast.FunctionDef), "one function required")
    fn = tree.body[0]
    require(fn.name == "normalize" and not fn.decorator_list and not fn.returns
            and not getattr(fn, "type_params", ()) and len(fn.body) == 1
            and isinstance(fn.body[0], ast.Return)
            and ast.dump(fn.args) == ast.dump(ast.parse("def normalize(values): pass").body[0].args),
            "invalid normalizer signature or body")
    ops = {"sorted": sorted, "set": set, "list": list, "tuple": tuple, "reversed": reversed}
    pipeline = []
    node = fn.body[0].value
    while isinstance(node, ast.Call):
        require(isinstance(node.func, ast.Name) and node.func.id in ops and len(node.args) == 1
                and not node.keywords and len(pipeline) < 8, "unsupported normalizer operation")
        pipeline.append(ops[node.func.id])
        node = node.args[0]
    require(isinstance(node, ast.Name) and node.id == "values", "invalid normalizer input")
    results = []
    for case in CASES:
        result = list(case)
        for op in reversed(pipeline):
            result = op(result)
        require(type(result) is list and result == sorted(set(case)), "normalizer test failed")
        results.append((case, result))
    return results


def _binding(orch, tid, worker, session, request_id, *, completed=False):
    project = orch.plan.project
    is_fallback = orch.plan.budget.max_substitutions == 1
    expected_plan = (
        fallback_plan(project, orch.plan.budget.deadline_ns, live=orch.plan.budget.max_turns == 6)
        if is_fallback
        else engineering_plan(project, orch.plan.budget.deadline_ns, live=orch.plan.budget.max_turns == 5)
    )
    require(orch.plan == expected_plan, "wrong engineering plan")
    require(time.time_ns() < orch.plan.budget.deadline_ns, "engineering deadline expired")
    require(orch.team.sm._project_root(project) == orch.path.resolve().parent / "workspace",
            "isolated engineering workspace required")
    row = orch.task_state(tid)
    principal = Principal(project, worker)
    require(row["active_coord_msg_id"] is not None, "engineering task not assigned")
    ct = orch.coord._task(project, row["active_coord_msg_id"])
    require(ct and ct["request_id"] == request_id and ct["worker"] == row["active_worker"] == worker
            and session.harness == ("antigravity" if tid == "review" else "codex"),
            "wrong engineering delivery")
    if completed:
        require(ct["phase"] == row["exec_state"] == "completed" and row["acceptance_state"] == "not_run",
                "task not ready for acceptance")
        attempt = orch.coord._one("SELECT * FROM dispatch_attempts WHERE project=? AND request_id=?",
                                  project, request_id)
        require(attempt and attempt["state"] == "accepted" and attempt["message_id"] == ct["message_id"]
                and (attempt["harness"], attempt["runner"], attempt["native_id"]) ==
                (session.harness, session.runner, session.native_id), "wrong terminal session")
    else:
        orch.coord._active_delivery(principal, session, request_id)
    require(orch.coord._one("SELECT 1 FROM coord_mailbox_events WHERE project=? AND request_id=? "
                            "AND actor=? AND message_id=? AND operation='read'",
                            project, request_id, worker, ct["message_id"]), "read task first")
    spec = orch.tasks[tid]
    orch.team.verify_assignment_epoch(project, tid, expected_assignment_id=row["active_assignment_id"],
                                      expected_epoch=row["active_epoch"], worker=principal, session=session)
    profile = orch._verify_worker_boundary(worker, spec)
    return dict(worker=principal, session=session, task_id=tid, artifact_id=ARTIFACT,
                expected_assignment_id=row["active_assignment_id"], expected_epoch=row["active_epoch"],
                project_scope=orch.plan.project_scope, task_scope=spec.task_scope, native_scope=profile.scope)


def record_primary_infeasible(orch, worker, session, request_id, reply):
    require(orch.plan.budget.max_substitutions == 1, "fallback substitution not enabled")
    _binding(orch, "build", worker, session, request_id, completed=True)
    row = orch.task_state("build")
    require(row["approach_index"] == 0, "primary approach already replaced")
    path = orch.team.sm._project_root(orch.plan.project) / MODULE
    require(not path.exists() and not path.is_symlink(), "infeasible primary must not write module")
    require(not orch.team.db.execute("SELECT 1 FROM sm_artifacts WHERE project=? AND artifact_id=?",
                                     (orch.plan.project, ARTIFACT)).fetchone(),
            "infeasible primary must not claim module")
    require(isinstance(reply, dict) and set(reply) == {"approach", "feasible", "reason"}
            and reply["approach"] == "primary" and reply["feasible"] is False
            and isinstance(reply["reason"], str) and bool(reply["reason"].strip()),
            "invalid primary infeasibility report")
    orch.mark_review_rejected(
        "build",
        verdict="blocked",
        reason=f"primary approach infeasible: {reply['reason'].strip()}",
        actor="host",
    )


def completion_handler(sessions, read_terminal_reply):
    """LocalTeamService callback. The trusted reader must fetch the specified completed turn."""
    def completed(orch, tid, row):
        worker = row["active_worker"]
        session = sessions[worker]
        ct = orch.coord._task(orch.plan.project, row["active_coord_msg_id"])
        rid = ct["request_id"]
        if tid == "build":
            if orch.plan.budget.max_substitutions == 1 and row["approach_index"] == 0:
                attempt = orch.coord._one("SELECT native_turn_id FROM dispatch_attempts WHERE request_id=?", rid)
                reply = read_terminal_reply(session, rid, attempt["native_turn_id"])
                record_primary_infeasible(orch, worker, session, rid, reply)
                return
            if orch.task_state("review")["active_coord_msg_id"] is None:
                reviewer, = [w for w, s in sessions.items() if s.harness == "antigravity"]
                delegate_review(orch, worker, session, rid, reviewer, sessions[reviewer])
            return
        _binding(orch, tid, worker, session, rid, completed=True)
        attempt = orch.coord._one("SELECT native_turn_id FROM dispatch_attempts WHERE request_id=?", rid)
        reply = read_terminal_reply(session, rid, attempt["native_turn_id"])
        accept_reader(orch, tid, worker, session, rid, reply)
    return completed


def claim_module(orch, worker, session, request_id):
    binding = _binding(orch, "build", worker, session, request_id)
    if orch.plan.budget.max_substitutions == 1:
        require(orch.task_state("build")["approach_index"] == 1, "primary approach cannot claim module")
    path = orch.team.sm._project_root(orch.plan.project) / MODULE
    require(not path.exists() and not path.is_symlink(), "module already exists")
    require(not orch.team.db.execute("SELECT 1 FROM sm_artifacts WHERE project=? AND artifact_id=?",
                                     (orch.plan.project, ARTIFACT)).fetchone(), "module already claimed")
    claim = orch.team.scoped_claim_artifact(**binding, rel_path=MODULE)
    require(claim.version == 0, "fresh module required")
    orch._record_adjustment("build", "engineering_claim", worker, "ALLOW", "fresh module",
                            dict(request=request_id, epoch=claim.ownership_epoch))
    return claim


def write_module(orch, worker, session, request_id, source, *, expected_version):
    binding = _binding(orch, "build", worker, session, request_id)
    if orch.plan.budget.max_substitutions == 1:
        require(orch.task_state("build")["approach_index"] == 1, "primary approach cannot write module")
    require(type(expected_version) is int and expected_version == 0, "expected fresh version")
    require(orch.coord._one("SELECT 1 FROM p4_adjustments WHERE project=? AND task_id='build' "
                            "AND actor_worker=? AND kind='engineering_claim' AND decision='ALLOW' AND detail_json=?",
                            orch.plan.project, worker, encode(dict(request=request_id, epoch=1))),
            "claim module in this delivery first")
    path = orch.team.sm._project_root(orch.plan.project) / MODULE
    require(not path.exists() and not path.is_symlink(), "module already exists")
    check_normalizer(source)
    return orch.team.scoped_write_artifact(**binding, content=source, expected_version=0,
                                           expected_epoch_sm=1)


def _pin(orch, tid):
    if tid == "consume":
        build = orch.task_state("build")
        require(build["acceptance_state"] == orch.task_state("review")["acceptance_state"] == "approved",
                "unapproved dependency")
        return build["accepted_version"], build["accepted_sha256"]
    require(tid == "review", "not a reader")
    row = orch.task_state(tid)
    msg = orch.coord.store.get(Principal(orch.plan.project, row["active_worker"]), row["active_coord_msg_id"])
    pin = json.loads(msg.body.splitlines()[-1])
    return pin["version"], pin["sha256"]


def read_module(orch, tid, worker, session, request_id):
    binding = _binding(orch, tid, worker, session, request_id)
    version, sha = _pin(orch, tid)
    snap = orch.team.scoped_read_artifact(**binding, expected_version=version, expected_sha256=sha)
    orch._record_adjustment(tid, "engineering_read", worker, "ALLOW", "scoped revision read",
                            dict(request=request_id, version=version, sha256=sha))
    return snap


def delegate_review(orch, worker, session, request_id, reviewer, reviewer_session):
    binding = _binding(orch, "build", worker, session, request_id, completed=True)
    require(reviewer_session.harness == "antigravity" and session.native_id != reviewer_session.native_id,
            "independent AG reviewer required")
    snap = orch.team.scoped_read_artifact(**binding, expected_version=1)
    require(snap.owner_worker == worker and snap.task_id == "build" and snap.rel_path == MODULE,
            "unexpected module owner or path")
    check_normalizer(snap.content)
    pin = encode(dict(version=snap.version, sha256=snap.content_sha256))
    return orch.propose_delegation(parent_task_id="build", child_task_id="review",
                                   parent_worker=binding["worker"], parent_session=session,
                                   target_worker=Principal(orch.plan.project, reviewer), target_session=reviewer_session,
                                   body=orch.tasks["review"].objective + "\n" + pin,
                                   parent_revision=(snap.version, snap.content_sha256))


def accept_reader(orch, tid, worker, session, request_id, reply):
    binding = _binding(orch, tid, worker, session, request_id, completed=True)
    version, sha = _pin(orch, tid)
    pin = dict(request=request_id, version=version, sha256=sha)
    require(orch.coord._one("SELECT 1 FROM p4_adjustments WHERE project=? AND task_id=? AND actor_worker=? "
                            "AND kind='engineering_read' AND decision='ALLOW' AND detail_json=?",
                            orch.plan.project, tid, worker, encode(pin)), "missing scoped read")
    snap = orch.team.scoped_read_artifact(**binding, expected_version=version, expected_sha256=sha)
    results = check_normalizer(snap.content)
    require(type(reply) is dict and type(reply.get("version")) is int and reply["version"] == version
            and reply.get("sha256") == sha, "reply revision mismatch")
    if tid == "review":
        require(set(reply) == {"version", "sha256", "verdict", "summary"}, "invalid review fields")
        require(orch.task_state("build")["acceptance_state"] == "not_run"
                and not orch.team.db.execute(
                    "SELECT 1 FROM tw_reviews WHERE project=? AND task_id='build' AND artifact_id=? AND version=?",
                    (orch.plan.project, ARTIFACT, version)).fetchone(), "revision already reviewed")
        review = orch.team.record_independent_review(binding["worker"], session, task_id="build",
                                                     artifact_id=ARTIFACT, expected_version=version,
                                                     verdict=reply["verdict"], summary=reply["summary"])
        if review.verdict != "approved":
            orch.mark_review_rejected("build", verdict=review.verdict, reason=review.summary, actor=worker)
            orch.mark_review_rejected(tid, verdict="blocked", reason="revision rejected", actor=worker)
            raise PermissionError("review not approved")
        require(review.content_sha256 == sha, "review digest mismatch")
        orch.accept_task("build", test_evidence_sha256=_digest([MODULE, version, sha, results]),
                         delegated_review=(tid, review.review_id, _digest([tid, pin, reply])))
        run_dir = orch.path.parent
        _append_acceptance_event(run_dir, {"task_id": "build", "worker": orch.task_state("build")["active_worker"], "version": version, "sha256": sha})
        _append_acceptance_event(run_dir, {"task_id": tid, "worker": worker, "review_id": review.review_id, "version": version, "sha256": sha})
        return orch.task_state(tid)
    require(set(reply) == {"version", "sha256", "result"}
            and encode(reply["result"]) == encode(results[-1][1]), "incorrect downstream result")
    accepted = orch.accept_task(tid, test_evidence_sha256=_digest([tid, pin, reply]))
    _append_acceptance_event(orch.path.parent, {"task_id": tid, "worker": worker, "version": version, "sha256": sha})
    return accepted


def audit_revision(conn, run_dir, project, tasks, deliveries, messages, adjustments, link, read):
    root = run_dir / "workspace"
    path = root / MODULE
    require(root.resolve(strict=True) == root and list(root.iterdir()) == [path]
            and path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1
            and path.stat().st_size <= 2048, "invalid engineering workspace")
    raw = path.read_bytes()
    source = raw.decode()
    results = check_normalizer(source)
    sha = hashlib.sha256(raw).hexdigest()
    pin = dict(version=1, sha256=sha)
    empty = hashlib.sha256(b"").hexdigest()

    def one(table, **expected):
        rows = conn.execute(f"SELECT * FROM {table} WHERE project=?", (project,)).fetchall()
        require(len(rows) == 1 and all(rows[0][k] == v for k, v in expected.items()), f"invalid {table}")
        return rows[0]

    one("sm_projects", workspace_root=str(root))
    common = dict(artifact_id=ARTIFACT, task_id="build", version=1, content_sha256=sha)
    one("sm_artifacts", **common, rel_path=MODULE, state="active", owner_worker="codex", ownership_epoch=1)
    author = read(run_dir / "accepted-codex.json")["session"]
    identity = dict(harness="codex", runner=author["runner"], native_id=author["native_id"])
    rev = one("sm_revisions", **common, **identity, author_worker="codex", ownership_epoch=1, byte_size=len(raw))
    intent = one("sm_write_intents", **identity, artifact_id=ARTIFACT, task_id="build", worker="codex",
                 state="committed", expected_epoch=1, expected_version=0, base_sha256=empty,
                 target_sha256=sha, target_byte_size=len(raw))
    review = one("tw_reviews", **common, author_worker="codex", reviewer_worker="antigravity", verdict="approved")
    require(review["summary"].strip() and author["native_id"] !=
            read(run_dir / "accepted-antigravity.json")["session"]["native_id"], "missing independent review")
    events = conn.execute("SELECT * FROM sm_events WHERE project=? ORDER BY seq", (project,)).fetchall()
    require([r["event_type"] for r in events[:3]] == ["claimed", "write_intent_prepared", "written"]
            and events[1]["detail"] == intent["intent_id"]
            and all(r["artifact_id"] == ARTIFACT and r["task_id"] == "build" and r["ownership_epoch"] == 1
                    and r["version"] == int(i >= 2) and r["content_sha256"] == (empty if i == 0 else sha)
                    and (r["actor_worker"] == "codex" if i < 3 else r["event_type"] == "read_verified")
                    for i, r in enumerate(events)), "invalid revision events")
    replies = {"review": dict(pin, verdict="approved", summary=review["summary"]),
               "consume": dict(pin, result=results[-1][1])}
    build = tasks["build"]
    require(build["accepted_version"] == 1 and build["accepted_sha256"] == sha
            and build["test_evidence_sha256"] == _digest([MODULE, 1, sha, results]), "invalid build evidence")
    require(len(adjustments) == 5 and all(a["decision"] == "ALLOW" for a in adjustments),
            "unexpected engineering adjustments")
    delegation = next(a for a in adjustments if a["kind"] == "delegation")
    require(delegation["actor_worker"] == "codex" and delegation["task_id"] == "review"
            and json.loads(delegation["detail_json"]) == dict(parent="build", target="antigravity",
                coord_msg_id=tasks["review"]["active_coord_msg_id"], parent_revision=pin), "wrong delegated revision")
    last = 0
    for spec in engineering_plan(project, 1, live=True).tasks:
        tid = spec.task_id
        ct = deliveries[tasks[tid]["active_coord_msg_id"]]
        rid = ct["request_id"]
        body = spec.objective + ("\n" + encode(pin) if tid == "review" else "")
        require(messages[ct["message_id"]]["body"] == body and json.loads(tasks[tid]["spec_json"]) ==
                json.loads(encode(asdict(spec))), "engineering task changed")
        dispatch = read(run_dir / f"dispatch-{rid}.json")
        terminal = read(run_dir / f"terminal-{rid}.json")
        start, end = dispatch["dispatched_at_ns"], terminal["terminal_at_ns"]
        require(dispatch["request_id"] == terminal["request_id"] == rid
                and dispatch["worker"] == terminal["worker"] == ct["worker"]
                and last <= start <= end, "invalid engineering dispatch")
        kind = "engineering_claim" if tid == "build" else "engineering_read"
        detail = dict(request=rid, epoch=1) if tid == "build" else dict(pin, request=rid)
        adjustment, = [a for a in adjustments if a["task_id"] == tid and a["kind"] == kind]
        at = adjustment["at_ns"]
        require(adjustment["actor_worker"] == ct["worker"] and adjustment["detail_json"] == encode(detail)
                and start <= at <= end, "wrong engineering receipt")
        if tid == "build":
            require(start <= events[0]["at_ns"] <= at <= intent["created_ns"] <= rev["created_ns"]
                    == intent["resolved_ns"] <= events[2]["at_ns"] <= end <= link["created_ns"],
                    "wrong build order")
            last = link["created_ns"]
        else:
            require(any(r["actor_worker"] == ct["worker"] and start <= r["at_ns"] <= at for r in events[3:])
                    and tasks[tid]["test_evidence_sha256"] == _digest([tid, detail, replies[tid]]),
                    "invalid reader evidence")
            if tid == "review":
                require(end <= review["at_ns"], "premature review")
                last = review["at_ns"]
    return source, sha, replies


def audit_calls(calls, tid, ct, source, sha):
    args = dict(delivery_token=ct["request_id"])
    expected = [("get_message", dict(args, message_id=ct["message_id"], page=0))]
    result = dict(sha=sha, version=1)
    if tid == "build":
        expected.extend([("claim_artifact", args, dict(sha=hashlib.sha256(b"").hexdigest(), version=0)),
                         ("write_artifact", dict(args, content=source, expected_version=0), result)])
    else:
        expected.append(("read_artifact", args, dict(result, content=source)))
    require(calls and encode([calls[0][:2], *calls[1:]]) == encode(expected), "wrong engineering tool evidence")
    return calls[:1]


def audit_fallback_revision(conn, run_dir, project, tasks, deliveries, messages, adjustments, link, read):
    root = run_dir / "workspace"
    path = root / MODULE
    require(root.resolve(strict=True) == root and list(root.iterdir()) == [path]
            and path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1
            and path.stat().st_size <= 2048, "invalid engineering workspace")
    raw = path.read_bytes()
    source = raw.decode()
    results = check_normalizer(source)
    sha = hashlib.sha256(raw).hexdigest()
    pin = dict(version=1, sha256=sha)
    empty = hashlib.sha256(b"").hexdigest()

    def one(table, **expected):
        rows = conn.execute(f"SELECT * FROM {table} WHERE project=?", (project,)).fetchall()
        require(len(rows) == 1 and all(rows[0][k] == v for k, v in expected.items()), f"invalid {table}")
        return rows[0]

    one("sm_projects", workspace_root=str(root))
    common = dict(artifact_id=ARTIFACT, task_id="build", version=1, content_sha256=sha)
    one("sm_artifacts", **common, rel_path=MODULE, state="active", owner_worker="codex", ownership_epoch=1)
    author = read(run_dir / "accepted-codex.json")["session"]
    identity = dict(harness="codex", runner=author["runner"], native_id=author["native_id"])
    rev = one("sm_revisions", **common, **identity, author_worker="codex", ownership_epoch=1, byte_size=len(raw))
    intent = one("sm_write_intents", **identity, artifact_id=ARTIFACT, task_id="build", worker="codex",
                 state="committed", expected_epoch=1, expected_version=0, base_sha256=empty,
                 target_sha256=sha, target_byte_size=len(raw))
    review = one("tw_reviews", **common, author_worker="codex", reviewer_worker="antigravity", verdict="approved")
    require(review["summary"].strip() and author["native_id"] !=
            read(run_dir / "accepted-antigravity.json")["session"]["native_id"], "missing independent review")
    events = conn.execute("SELECT * FROM sm_events WHERE project=? ORDER BY seq", (project,)).fetchall()
    require([r["event_type"] for r in events[:3]] == ["claimed", "write_intent_prepared", "written"]
            and events[1]["detail"] == intent["intent_id"]
            and all(r["artifact_id"] == ARTIFACT and r["task_id"] == "build" and r["ownership_epoch"] == 1
                    and r["version"] == int(i >= 2) and r["content_sha256"] == (empty if i == 0 else sha)
                    and (r["actor_worker"] == "codex" if i < 3 else r["event_type"] == "read_verified")
                    for i, r in enumerate(events)), "invalid revision events")
    replies = {"review": dict(pin, verdict="approved", summary=review["summary"]),
               "consume": dict(pin, result=results[-1][1])}
    build = tasks["build"]
    require(build["accepted_version"] == 1 and build["accepted_sha256"] == sha
            and build["attempt_index"] == 2 and build["approach_index"] == 1
            and build["test_evidence_sha256"] == _digest([MODULE, 1, sha, results]), "invalid build fallback evidence")
    require(len(adjustments) == 7, "unexpected engineering fallback adjustment count")
    by_kind = {a["kind"]: a for a in adjustments}
    require(set(by_kind) == {
        "native_initialization", "review_rejected", "local_approach_substitution",
        "engineering_claim", "delegation", "engineering_read",
    }, "missing engineering fallback adjustments")
    rej = by_kind["review_rejected"]
    sub = by_kind["local_approach_substitution"]
    require(rej["task_id"] == "build" and rej["decision"] == "BLOCKED"
            and sub["task_id"] == "build" and sub["decision"] == "ALLOW"
            and json.loads(sub["detail_json"]) == dict(
                previous_approach="primary", next_approach="fallback",
                permissions_unchanged=True, goal_unchanged=True),
            "invalid substitution audit record")
    delegation = by_kind["delegation"]
    require(delegation["actor_worker"] == "codex" and delegation["task_id"] == "review"
            and json.loads(delegation["detail_json"]) == dict(parent="build", target="antigravity",
                coord_msg_id=tasks["review"]["active_coord_msg_id"], parent_revision=pin), "wrong delegated revision")
    plan_live = fallback_plan(project, 1, live=True)
    ct_a1 = deliveries["build__a1"]
    rid_a1 = ct_a1["request_id"]
    require(ct_a1["worker"] == "codex" and ct_a1["phase"] == "completed"
            and messages["build__a1"]["body"] == plan_live.tasks[0].approaches[0].body,
            "invalid primary attempt record")
    d_a1 = read(run_dir / f"dispatch-{rid_a1}.json")
    t_a1 = read(run_dir / f"terminal-{rid_a1}.json")
    require(d_a1["request_id"] == t_a1["request_id"] == rid_a1
            and d_a1["dispatched_at_ns"] <= t_a1["terminal_at_ns"] <= rej["at_ns"] <= sub["at_ns"],
            "invalid primary substitution timeline")
    last = sub["at_ns"]
    for spec in plan_live.tasks:
        tid = spec.task_id
        ct = deliveries[tasks[tid]["active_coord_msg_id"]]
        rid = ct["request_id"]
        expected_body = (spec.approaches[1].body if tid == "build"
                         else spec.objective + ("\n" + encode(pin) if tid == "review" else ""))
        require(messages[ct["message_id"]]["body"] == expected_body and json.loads(tasks[tid]["spec_json"]) ==
                json.loads(encode(asdict(spec))), "engineering fallback task changed")
        dispatch = read(run_dir / f"dispatch-{rid}.json")
        terminal = read(run_dir / f"terminal-{rid}.json")
        start, end = dispatch["dispatched_at_ns"], terminal["terminal_at_ns"]
        require(dispatch["request_id"] == terminal["request_id"] == rid
                and dispatch["worker"] == terminal["worker"] == ct["worker"]
                and last <= start <= end, "invalid engineering fallback dispatch")
        kind = "engineering_claim" if tid == "build" else "engineering_read"
        detail = dict(request=rid, epoch=1) if tid == "build" else dict(pin, request=rid)
        adjustment, = [a for a in adjustments if a["task_id"] == tid and a["kind"] == kind]
        at = adjustment["at_ns"]
        require(adjustment["actor_worker"] == ct["worker"] and adjustment["detail_json"] == encode(detail)
                and start <= at <= end, "wrong engineering fallback receipt")
        if tid == "build":
            require(start <= events[0]["at_ns"] <= at <= intent["created_ns"] <= rev["created_ns"]
                    == intent["resolved_ns"] <= events[2]["at_ns"] <= end <= link["created_ns"],
                    "wrong build fallback order")
            last = link["created_ns"]
        else:
            require(any(r["actor_worker"] == ct["worker"] and start <= r["at_ns"] <= at for r in events[3:])
                    and tasks[tid]["test_evidence_sha256"] == _digest([tid, detail, replies[tid]]),
                    "invalid reader evidence")
            if tid == "review":
                require(end <= review["at_ns"], "premature review")
                last = review["at_ns"]
    acc_path = run_dir / "acceptance-events.jsonl"
    require(acc_path.is_file() and not acc_path.is_symlink(), "missing acceptance-events.jsonl")
    acc_list = [json.loads(l) for l in acc_path.read_text(encoding="utf-8").splitlines() if l.strip()]
    require(len(acc_list) == 3 and [e.get("task_id") for e in acc_list] == ["build", "review", "consume"],
            "invalid or duplicate acceptance-events.jsonl")
    acc_events = {e["task_id"]: e for e in acc_list}
    require(
        acc_events["build"].get("worker") == "codex"
        and acc_events["build"].get("version") == 1
        and acc_events["build"].get("sha256") == sha
        and acc_events["review"].get("worker") == "antigravity"
        and acc_events["review"].get("review_id") == review["review_id"]
        and acc_events["review"].get("version") == 1
        and acc_events["review"].get("sha256") == sha
        and acc_events["consume"].get("worker") == "codex"
        and acc_events["consume"].get("version") == 1
        and acc_events["consume"].get("sha256") == sha,
        "invalid acceptance event identity or revision",
    )
    build_term = read(run_dir / f"terminal-{deliveries[tasks['build']['active_coord_msg_id']]['request_id']}.json")["terminal_at_ns"]
    review_term = read(run_dir / f"terminal-{deliveries[tasks['review']['active_coord_msg_id']]['request_id']}.json")["terminal_at_ns"]
    consume_ct = deliveries[tasks["consume"]["active_coord_msg_id"]]
    consume_dispatch = read(run_dir / f"dispatch-{consume_ct['request_id']}.json")["dispatched_at_ns"]
    consume_term = read(run_dir / f"terminal-{consume_ct['request_id']}.json")["terminal_at_ns"]
    closed_at = int(read(run_dir / "closed.json")["at"])
    require(
        build_term <= int(acc_events["build"]["at_ns"]) <= consume_dispatch
        and review_term <= int(review["at_ns"]) <= int(acc_events["build"]["at_ns"])
        and int(acc_events["build"]["at_ns"]) <= int(acc_events["review"]["at_ns"]) <= consume_dispatch
        and consume_term <= int(acc_events["consume"]["at_ns"]) <= closed_at
        and int(acc_events["review"]["at_ns"]) < int(acc_events["consume"]["at_ns"]),
        "invalid acceptance timing order",
    )
    return source, sha, replies


def audit_fallback_calls(calls, tid, ct, source, sha):
    if ct["message_id"] == "build__a1":
        args = dict(delivery_token=ct["request_id"], message_id=ct["message_id"], page=0)
        require(calls and len(calls) == 1 and encode(calls[0][:2]) == encode(("get_message", args)),
                "primary infeasible attempt must only call get_message")
        return calls
    return audit_calls(calls, tid, ct, source, sha)
