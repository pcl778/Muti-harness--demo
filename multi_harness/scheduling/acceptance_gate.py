"""P5-1 (A11) deterministic acceptance gate: binds requirements, host trusted receipts, source/config/artifact SHAs, and independent reviewer identity."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Dict, Mapping, Optional, Sequence, Tuple
import uuid

from ..admission import Denied, encode, require, valid_hash
from ..shared_memory import _validate_rel_path


_GATE_SCHEMA = """
CREATE TABLE IF NOT EXISTS p5_gate_requirements (
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 contract_version TEXT NOT NULL,
 expected_source_revision_sha TEXT NOT NULL,
 expected_config_sha256 TEXT NOT NULL,
 test_plan_sha256 TEXT NOT NULL,
 criteria_specs_json TEXT NOT NULL,
 criteria_specs_sha256 TEXT NOT NULL,
 require_independent_review INTEGER NOT NULL,
 frozen_by_host TEXT NOT NULL,
 frozen_at_ns INTEGER NOT NULL,
 PRIMARY KEY(project, task_id)
);
CREATE TABLE IF NOT EXISTS p5_host_trusted_receipts (
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 receipt_kind TEXT NOT NULL CHECK(receipt_kind IN ('test_run', 'criterion_evidence', 'review_report')),
 receipt_key TEXT NOT NULL,
 expected_sha256 TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 recorded_by_host TEXT NOT NULL,
 recorded_at_ns INTEGER NOT NULL,
 PRIMARY KEY(project, task_id, receipt_kind, receipt_key)
);
CREATE TABLE IF NOT EXISTS p5_gate_evaluations (
 gate_id TEXT PRIMARY KEY,
 project TEXT NOT NULL,
 task_id TEXT NOT NULL,
 submission_id TEXT NOT NULL,
 contract_version TEXT NOT NULL,
 source_revision_sha TEXT NOT NULL,
 config_sha256 TEXT NOT NULL,
 criteria_specs_sha256 TEXT NOT NULL,
 artifact_id TEXT,
 artifact_version INTEGER,
 artifact_sha256 TEXT,
 test_plan_sha256 TEXT NOT NULL,
 test_run_id TEXT NOT NULL,
 test_command TEXT NOT NULL,
 test_exit_code INTEGER NOT NULL,
 test_report_sha256 TEXT NOT NULL,
 author_worker TEXT NOT NULL,
 author_harness TEXT NOT NULL,
 author_native_session TEXT NOT NULL,
 reviewer_worker TEXT NOT NULL,
 reviewer_harness TEXT NOT NULL,
 reviewer_native_session TEXT NOT NULL,
 review_id TEXT NOT NULL,
 review_report_sha256 TEXT NOT NULL,
 reviewed_artifact_sha256 TEXT NOT NULL,
 reviewed_source_revision TEXT NOT NULL,
 reviewer_verdict TEXT NOT NULL,
 decision TEXT NOT NULL CHECK(decision IN ('ACCEPTED', 'REJECTED')),
 reason TEXT NOT NULL,
 criteria_json TEXT NOT NULL,
 evidence_refs_json TEXT NOT NULL,
 created_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS p5_gate_criteria (
 gate_id TEXT NOT NULL,
 criterion_id TEXT NOT NULL,
 required INTEGER NOT NULL,
 status TEXT NOT NULL,
 evidence_ref TEXT NOT NULL,
 evidence_sha256 TEXT NOT NULL,
 PRIMARY KEY(gate_id, criterion_id)
);
"""


@dataclass(frozen=True)
class CriterionSpec:
    criterion_id: str
    description: str
    required: bool = True


@dataclass(frozen=True)
class CriterionResult:
    criterion_id: str
    status: str
    evidence_ref: str
    evidence_sha256: str


@dataclass(frozen=True)
class TestEvidenceBundle:
    test_run_id: str
    test_plan_sha256: str
    command: str
    exit_code: int
    report_rel_path: str
    report_sha256: str
    source_revision_sha: str
    config_sha256: str
    passed_count: int
    failed_count: int


@dataclass(frozen=True)
class ReviewAttestation:
    review_id: str
    reviewer_worker: str
    reviewer_harness: str
    reviewer_native_session: str
    review_report_rel_path: str
    review_report_sha256: str
    reviewed_artifact_sha256: str
    reviewed_source_revision: str
    verdict: str


@dataclass(frozen=True)
class GateEvaluationRecord:
    gate_id: str
    project: str
    task_id: str
    submission_id: str
    decision: str
    reason: str
    contract_version: str
    source_revision_sha: str
    config_sha256: str
    artifact_id: Optional[str]
    artifact_version: Optional[int]
    artifact_sha256: Optional[str]
    test_run_id: str
    test_report_sha256: str
    review_id: str
    review_report_sha256: str
    created_ns: int


def ensure_gate_schema(conn: sqlite3.Connection) -> None:
    for stmt in _GATE_SCHEMA.split(";"):
        if stmt.strip():
            conn.execute(stmt)


def _nonempty_str(value: Any) -> bool:
    return type(value) is str and bool(value.strip())


def _safe_str(value: Any) -> str:
    return value if type(value) is str else ""


def _read_verified_project_file(project_root: Path, rel_path: str, expected_sha256: str, *, label: str) -> bytes:
    require(_nonempty_str(rel_path), f"missing {label} path")
    require(valid_hash(expected_sha256), f"invalid {label} sha256 format")
    try:
        _, target = _validate_rel_path(project_root, rel_path)
    except Exception as exc:
        raise Denied(f"unsafe {label} path: {exc}") from exc
    require(target.is_file() and not target.is_symlink(), f"missing or symlinked {label} file")
    raw = target.read_bytes()
    require(len(raw) > 0, f"empty {label} file")
    actual_sha = hashlib.sha256(raw).hexdigest()
    require(actual_sha == expected_sha256, f"{label} sha256 mismatch")
    return raw


def _parse_json_object(raw: bytes, *, label: str) -> Dict[str, Any]:
    try:
        doc = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        raise Denied(f"unparseable {label} json: {exc}") from exc
    require(isinstance(doc, dict), f"{label} must be a JSON object")
    return doc


def freeze_task_requirements(
    conn: sqlite3.Connection,
    *,
    project: str,
    task_id: str,
    contract_version: str,
    expected_source_revision_sha: str,
    expected_config_sha256: str,
    test_plan_sha256: str,
    criteria_specs: Sequence[CriterionSpec],
    require_independent_review: bool = True,
    frozen_by_host: str = "host",
    expected_host_worker: Optional[str] = None,
) -> None:
    """Host-only persistence of immutable A11 gate requirements for a task."""
    ensure_gate_schema(conn)
    require(_nonempty_str(project) and _nonempty_str(task_id), "project and task_id required")
    require(_nonempty_str(contract_version), "contract_version required")
    require(valid_hash(expected_source_revision_sha), "invalid expected_source_revision_sha")
    require(valid_hash(expected_config_sha256), "invalid expected_config_sha256")
    require(valid_hash(test_plan_sha256), "invalid test_plan_sha256")
    require(_nonempty_str(frozen_by_host), "frozen_by_host required")
    if expected_host_worker is not None:
        require(frozen_by_host.strip() == expected_host_worker, "only real host_worker may freeze gate requirements")
    require(require_independent_review is True, "A11 requires independent review")
    require(bool(criteria_specs), "criteria_specs must be non-empty")

    seen_ids: set[str] = set()
    serialized_specs = []
    for spec in criteria_specs:
        require(isinstance(spec, CriterionSpec), "invalid CriterionSpec")
        require(_nonempty_str(spec.criterion_id) and _nonempty_str(spec.description), "criterion_id and description required")
        require(spec.criterion_id not in seen_ids, f"duplicate criterion_id: {spec.criterion_id}")
        seen_ids.add(spec.criterion_id)
        serialized_specs.append(asdict(spec))

    specs_json = encode(serialized_specs)
    specs_sha = hashlib.sha256(specs_json.encode("utf-8")).hexdigest()
    existing = conn.execute(
        "SELECT contract_version, expected_source_revision_sha, expected_config_sha256, "
        "test_plan_sha256, criteria_specs_sha256, require_independent_review "
        "FROM p5_gate_requirements WHERE project=? AND task_id=?",
        (project, task_id),
    ).fetchone()
    if existing is not None:
        same = (
            existing["contract_version"] == contract_version.strip()
            and existing["expected_source_revision_sha"] == expected_source_revision_sha
            and existing["expected_config_sha256"] == expected_config_sha256
            and existing["test_plan_sha256"] == test_plan_sha256
            and existing["criteria_specs_sha256"] == specs_sha
            and int(existing["require_independent_review"]) == int(bool(require_independent_review))
        )
        require(same, "frozen gate requirements are immutable; cannot modify or downgrade")
        return

    now = time.time_ns()
    conn.execute(
        "INSERT INTO p5_gate_requirements("
        "project, task_id, contract_version, expected_source_revision_sha, expected_config_sha256, "
        "test_plan_sha256, criteria_specs_json, criteria_specs_sha256, require_independent_review, "
        "frozen_by_host, frozen_at_ns"
        ") VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (
            project,
            task_id,
            contract_version.strip(),
            expected_source_revision_sha,
            expected_config_sha256,
            test_plan_sha256,
            specs_json,
            specs_sha,
            int(bool(require_independent_review)),
            frozen_by_host.strip(),
            now,
        ),
    )


def record_trusted_receipt(
    conn: sqlite3.Connection,
    *,
    project: str,
    task_id: str,
    receipt_kind: str,
    receipt_key: str,
    expected_sha256: str,
    detail: Mapping[str, Any],
    recorded_by_host: str = "host",
    expected_host_worker: Optional[str] = None,
) -> None:
    """Host-only append-once persistence of trusted receipts bound to the current frozen requirements."""
    ensure_gate_schema(conn)
    require(_nonempty_str(project) and _nonempty_str(task_id), "project and task_id required")
    require(receipt_kind in ("test_run", "criterion_evidence", "review_report"), "invalid receipt_kind")
    require(_nonempty_str(receipt_key), "receipt_key required")
    require(valid_hash(expected_sha256), "invalid expected_sha256")
    require(isinstance(detail, Mapping), "detail must be mapping")
    require(_nonempty_str(recorded_by_host), "recorded_by_host required")
    if expected_host_worker is not None:
        require(recorded_by_host.strip() == expected_host_worker, "only real host_worker may record trusted receipts")

    existing = conn.execute(
        "SELECT 1 FROM p5_host_trusted_receipts WHERE project=? AND task_id=? AND receipt_kind=? AND receipt_key=?",
        (project, task_id, receipt_kind, receipt_key.strip()),
    ).fetchone()
    require(existing is None, f"duplicate trusted receipt ({receipt_kind}, {receipt_key}); overwrite forbidden")

    conn.execute(
        "INSERT INTO p5_host_trusted_receipts("
        "project, task_id, receipt_kind, receipt_key, expected_sha256, detail_json, recorded_by_host, recorded_at_ns"
        ") VALUES (?,?,?,?,?,?,?,?)",
        (
            project,
            task_id,
            receipt_kind,
            receipt_key.strip(),
            expected_sha256,
            encode(dict(detail)),
            recorded_by_host.strip(),
            time.time_ns(),
        ),
    )


def has_frozen_requirements(conn: sqlite3.Connection, project: str, task_id: str) -> bool:
    ensure_gate_schema(conn)
    row = conn.execute(
        "SELECT 1 FROM p5_gate_requirements WHERE project=? AND task_id=?",
        (project, task_id),
    ).fetchone()
    return row is not None


class AcceptanceGate:
    """Deterministic A11 acceptance gate backed by SQLite ledger, host receipts, and real workspace files."""

    @staticmethod
    def _record_decision(
        conn: sqlite3.Connection,
        *,
        gate_id: str,
        project: str,
        task_id: str,
        submission_id: Any,
        contract_version: Any,
        source_revision_sha: Any,
        config_sha256: Any,
        criteria_specs_sha256: Any,
        artifact_id: Optional[str],
        artifact_version: Optional[int],
        artifact_sha256: Optional[str],
        test_bundle: Any,
        author_worker: Any,
        author_harness: Any,
        author_native_session: Any,
        review_attestation: Any,
        decision: str,
        reason: str,
        criteria_specs_by_id: Mapping[str, CriterionSpec],
        criteria_results: Sequence[Any],
        evidence_refs: Sequence[str],
        created_ns: int,
    ) -> GateEvaluationRecord:
        ensure_gate_schema(conn)
        tb = test_bundle if isinstance(test_bundle, TestEvidenceBundle) else None
        safe_test_plan_sha = _safe_str(tb.test_plan_sha256) if tb else ""
        safe_test_run_id = _safe_str(tb.test_run_id) if tb else ""
        safe_test_cmd = _safe_str(tb.command) if tb else ""
        safe_test_exit = int(tb.exit_code) if tb and type(tb.exit_code) is int else -1
        safe_test_rep_sha = _safe_str(tb.report_sha256) if tb else ""

        rev = review_attestation if isinstance(review_attestation, ReviewAttestation) else None
        safe_rev_worker = _safe_str(rev.reviewer_worker) if rev else ""
        safe_rev_harness = _safe_str(rev.reviewer_harness) if rev else ""
        safe_rev_sess = _safe_str(rev.reviewer_native_session) if rev else ""
        safe_rev_id = _safe_str(rev.review_id) if rev else ""
        safe_rev_rep_sha = _safe_str(rev.review_report_sha256) if rev else ""
        safe_rev_art_sha = _safe_str(rev.reviewed_artifact_sha256) if rev else ""
        safe_rev_src = _safe_str(rev.reviewed_source_revision) if rev else ""
        safe_rev_verdict = _safe_str(rev.verdict) if rev else ""

        safe_sub = _safe_str(submission_id)
        safe_cv = _safe_str(contract_version)
        safe_src = _safe_str(source_revision_sha)
        safe_cfg = _safe_str(config_sha256)
        safe_cs_sha = _safe_str(criteria_specs_sha256)
        safe_aw = _safe_str(author_worker)
        safe_ah = _safe_str(author_harness)
        safe_as = _safe_str(author_native_session)

        safe_criteria = [asdict(c) if isinstance(c, CriterionResult) else {"raw": repr(c)} for c in (criteria_results or ())]
        conn.execute(
            "INSERT INTO p5_gate_evaluations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                gate_id,
                project,
                task_id,
                safe_sub,
                safe_cv,
                safe_src,
                safe_cfg,
                safe_cs_sha,
                artifact_id,
                artifact_version,
                artifact_sha256,
                safe_test_plan_sha,
                safe_test_run_id,
                safe_test_cmd,
                safe_test_exit,
                safe_test_rep_sha,
                safe_aw,
                safe_ah,
                safe_as,
                safe_rev_worker,
                safe_rev_harness,
                safe_rev_sess,
                safe_rev_id,
                safe_rev_rep_sha,
                safe_rev_art_sha,
                safe_rev_src,
                safe_rev_verdict,
                decision,
                _safe_str(reason) or "rejected",
                encode(safe_criteria),
                encode(list(evidence_refs or ())),
                created_ns,
            ),
        )
        for c in (criteria_results or ()):
            if not isinstance(c, CriterionResult) or not _nonempty_str(c.criterion_id):
                continue
            spec = criteria_specs_by_id.get(c.criterion_id)
            conn.execute(
                "INSERT OR REPLACE INTO p5_gate_criteria VALUES (?,?,?,?,?,?)",
                (
                    gate_id,
                    c.criterion_id,
                    int(spec.required) if spec is not None else 1,
                    _safe_str(c.status),
                    _safe_str(c.evidence_ref),
                    _safe_str(c.evidence_sha256),
                ),
            )
        return GateEvaluationRecord(
            gate_id=gate_id,
            project=project,
            task_id=task_id,
            submission_id=safe_sub,
            decision=decision,
            reason=_safe_str(reason),
            contract_version=safe_cv,
            source_revision_sha=safe_src,
            config_sha256=safe_cfg,
            artifact_id=artifact_id,
            artifact_version=artifact_version,
            artifact_sha256=artifact_sha256,
            test_run_id=safe_test_run_id,
            test_report_sha256=safe_test_rep_sha,
            review_id=safe_rev_id,
            review_report_sha256=safe_rev_rep_sha,
            created_ns=created_ns,
        )

    @classmethod
    def _verify_receipt_binding(
        cls,
        detail: Mapping[str, Any],
        *,
        req_row: sqlite3.Row,
        submission_id: str,
        art_id: Optional[str],
        art_ver: Optional[int],
        art_sha: Optional[str],
        label: str,
    ) -> None:
        require(
            detail.get("criteria_specs_sha256") == req_row["criteria_specs_sha256"]
            and detail.get("contract_version") == req_row["contract_version"]
            and bool(detail.get("require_independent_review")) is bool(req_row["require_independent_review"])
            and detail.get("submission_id") == submission_id
            and detail.get("artifact_id") == art_id
            and detail.get("artifact_version") == art_ver
            and detail.get("artifact_sha256") == art_sha,
            f"{label} receipt does not match frozen requirements or artifact revision",
        )

    @classmethod
    def evaluate_and_record(
        cls,
        orch: Any,
        *,
        task_id: str,
        submission_id: str,
        contract_version: str,
        source_revision_sha: str,
        config_sha256: str,
        criteria_results: Sequence[CriterionResult],
        test_bundle: TestEvidenceBundle,
        review_attestation: Optional[ReviewAttestation],
        artifact_id: Optional[str] = None,
        delegated_review: Optional[Tuple[str, str, str]] = None,
        evidence_refs: Sequence[str] = (),
        commit_in_tx: Optional[Callable[[], None]] = None,
    ) -> GateEvaluationRecord:
        """Verify all A11 deterministic invariants; only commits ACCEPTED atomically with verified task approval."""
        conn = orch.coord.db
        ensure_gate_schema(conn)
        project = orch.plan.project
        gate_id = f"gate-{uuid.uuid4().hex}"
        now = time.time_ns()

        req_row = conn.execute(
            "SELECT * FROM p5_gate_requirements WHERE project=? AND task_id=?",
            (project, task_id),
        ).fetchone()

        author_worker = ""
        author_harness = ""
        author_native = ""
        art_id: Optional[str] = None
        art_ver: Optional[int] = None
        art_sha: Optional[str] = None
        specs_by_id: Dict[str, CriterionSpec] = {}
        criteria_specs_sha = ""

        try:
            require(req_row is not None, "missing frozen host gate requirements for task")
            criteria_specs_sha = req_row["criteria_specs_sha256"]
            require(_nonempty_str(submission_id), "submission_id required")
            require(_nonempty_str(contract_version) and contract_version == req_row["contract_version"],
                    "contract_version mismatch with frozen requirements")
            require(valid_hash(source_revision_sha) and source_revision_sha == req_row["expected_source_revision_sha"],
                    "source_revision_sha mismatch or drift from frozen baseline")
            require(valid_hash(config_sha256) and config_sha256 == req_row["expected_config_sha256"],
                    "config_sha256 mismatch or drift from frozen configuration")

            raw_specs = json.loads(req_row["criteria_specs_json"])
            require(isinstance(raw_specs, list) and len(raw_specs) > 0, "frozen criteria_specs empty")
            specs_by_id = {s["criterion_id"]: CriterionSpec(**s) for s in raw_specs}

            orch._sync_from_coord()
            t_spec = orch._task_spec(task_id)
            t_row = orch.task_state(task_id)
            require(t_row["exec_state"] == "completed", "task execution not completed")

            author_worker = t_row["active_worker"] or ""
            require(_nonempty_str(author_worker), "missing active author worker")
            author_member = conn.execute(
                "SELECT harness, native_id FROM coord_members WHERE project=? AND worker=?",
                (project, author_worker),
            ).fetchone()
            require(author_member is not None, "author worker not registered in coord_members")
            author_harness = author_member["harness"]
            author_native = author_member["native_id"]

            project_root = orch.team.sm._project_root(project)

            # 1. Verify managed artifact & disk hash first so all receipts bind to the exact artifact revision.
            if artifact_id is not None:
                require(artifact_id == t_spec.expected_artifact_id, "artifact_id mismatch with task expected_artifact_id")
            art_id = t_spec.expected_artifact_id
            if art_id is not None:
                snap = orch.team.sm._row_to_snapshot(orch.team.sm._artifact_row(project, art_id))
                require(orch.team.sm._active_intent(project, art_id) is None, "artifact has unresolved write intent")
                _read_verified_project_file(project_root, snap.rel_path, snap.content_sha256, label="managed artifact")
                revs = conn.execute(
                    "SELECT author_worker, harness, native_id, content_sha256 FROM sm_revisions "
                    "WHERE project=? AND artifact_id=? AND version=? ORDER BY seq DESC LIMIT 1",
                    (project, art_id, snap.version),
                ).fetchone()
                require(
                    revs is not None
                    and revs["author_worker"] == author_worker
                    and revs["harness"] == author_harness
                    and revs["native_id"] == author_native
                    and revs["content_sha256"] == snap.content_sha256,
                    "artifact revision author/session mismatch",
                )
                art_ver = snap.version
                art_sha = snap.content_sha256

            # 2. Verify test report against independent host trusted receipt + real file SHA/content.
            require(isinstance(test_bundle, TestEvidenceBundle), "TestEvidenceBundle required")
            require(_nonempty_str(test_bundle.test_run_id) and _nonempty_str(test_bundle.command),
                    "missing test_run_id or command")
            require(valid_hash(test_bundle.test_plan_sha256) and test_bundle.test_plan_sha256 == req_row["test_plan_sha256"],
                    "test_plan_sha256 mismatch")
            require(test_bundle.source_revision_sha == req_row["expected_source_revision_sha"],
                    "test evidence built against stale source revision")
            require(test_bundle.config_sha256 == req_row["expected_config_sha256"],
                    "test evidence built against drifted configuration")

            trusted_test = conn.execute(
                "SELECT expected_sha256, detail_json, recorded_by_host FROM p5_host_trusted_receipts "
                "WHERE project=? AND task_id=? AND receipt_kind='test_run' AND receipt_key=?",
                (project, task_id, test_bundle.test_run_id),
            ).fetchone()
            require(trusted_test is not None, "missing host trusted receipt for test_run")
            require(trusted_test["recorded_by_host"] == orch.plan.host_worker, "untrusted test receipt recorder")
            tt_detail = json.loads(trusted_test["detail_json"])
            cls._verify_receipt_binding(
                tt_detail,
                req_row=req_row,
                submission_id=submission_id,
                art_id=art_id,
                art_ver=art_ver,
                art_sha=art_sha,
                label="test_run",
            )
            require(
                test_bundle.report_sha256 == trusted_test["expected_sha256"]
                and test_bundle.report_rel_path == tt_detail.get("report_rel_path")
                and test_bundle.command == tt_detail.get("command")
                and test_bundle.test_plan_sha256 == tt_detail.get("test_plan_sha256")
                and test_bundle.source_revision_sha == tt_detail.get("source_revision_sha")
                and test_bundle.config_sha256 == tt_detail.get("config_sha256"),
                "test bundle diverges from host trusted test receipt",
            )

            test_raw = _read_verified_project_file(
                project_root, test_bundle.report_rel_path, test_bundle.report_sha256, label="test report"
            )
            test_doc = _parse_json_object(test_raw, label="test report")
            require(
                test_doc.get("test_run_id") == test_bundle.test_run_id
                and test_doc.get("test_plan_sha256") == test_bundle.test_plan_sha256
                and test_doc.get("command") == tt_detail.get("command")
                and type(test_doc.get("exit_code")) is int and test_doc.get("exit_code") == test_bundle.exit_code == 0
                and type(test_doc.get("passed_count")) is int and test_doc.get("passed_count") == test_bundle.passed_count > 0
                and type(test_doc.get("failed_count")) is int and test_doc.get("failed_count") == test_bundle.failed_count == 0
                and test_doc.get("source_revision_sha") == req_row["expected_source_revision_sha"]
                and test_doc.get("config_sha256") == req_row["expected_config_sha256"],
                "objective test failure or test report content mismatch",
            )

            # 3. Verify criteria completeness and per-criterion host trusted evidence receipts.
            seen_crit: set[str] = set()
            for res in criteria_results:
                require(isinstance(res, CriterionResult), "invalid CriterionResult")
                require(res.criterion_id in specs_by_id, f"unexpected criterion_id: {res.criterion_id}")
                require(res.criterion_id not in seen_crit, f"duplicate criterion_id result: {res.criterion_id}")
                seen_crit.add(res.criterion_id)
                require(res.status == "passed", f"criterion {res.criterion_id} not passed: {res.status}")

                trusted_crit = conn.execute(
                    "SELECT expected_sha256, detail_json, recorded_by_host FROM p5_host_trusted_receipts "
                    "WHERE project=? AND task_id=? AND receipt_kind='criterion_evidence' AND receipt_key=?",
                    (project, task_id, res.criterion_id),
                ).fetchone()
                require(trusted_crit is not None, f"missing host trusted receipt for criterion {res.criterion_id}")
                require(trusted_crit["recorded_by_host"] == orch.plan.host_worker, "untrusted criterion receipt recorder")
                tc_detail = json.loads(trusted_crit["detail_json"])
                cls._verify_receipt_binding(
                    tc_detail,
                    req_row=req_row,
                    submission_id=submission_id,
                    art_id=art_id,
                    art_ver=art_ver,
                    art_sha=art_sha,
                    label=f"criterion {res.criterion_id}",
                )
                require(
                    res.evidence_ref == tc_detail.get("evidence_ref")
                    and res.evidence_sha256 == trusted_crit["expected_sha256"],
                    f"criterion {res.criterion_id} evidence diverges from host trusted receipt",
                )
                _read_verified_project_file(
                    project_root, res.evidence_ref, res.evidence_sha256, label=f"criterion {res.criterion_id} evidence"
                )
            missing_crit = set(specs_by_id) - seen_crit
            require(not missing_crit, f"missing required criteria results: {sorted(missing_crit)}")

            # 4. Verify independent review attestation, host receipt, report file, and ledger identity isolation.
            need_review = bool(req_row["require_independent_review"]) or t_spec.require_independent_review
            if need_review:
                require(isinstance(review_attestation, ReviewAttestation), "missing independent ReviewAttestation")
                require(_nonempty_str(review_attestation.review_id), "missing review_id")
                require(review_attestation.verdict == "approved",
                        f"reviewer verdict not approved: {review_attestation.verdict}")
                require(review_attestation.reviewed_source_revision == req_row["expected_source_revision_sha"],
                        "review attestation targets wrong source revision")
                if art_sha is not None:
                    require(review_attestation.reviewed_artifact_sha256 == art_sha,
                            "reviewer report targets wrong artifact SHA")

                trusted_rev = conn.execute(
                    "SELECT expected_sha256, detail_json, recorded_by_host FROM p5_host_trusted_receipts "
                    "WHERE project=? AND task_id=? AND receipt_kind='review_report' AND receipt_key=?",
                    (project, task_id, review_attestation.review_id),
                ).fetchone()
                require(trusted_rev is not None, "missing host trusted receipt for review_report")
                require(trusted_rev["recorded_by_host"] == orch.plan.host_worker, "untrusted review receipt recorder")
                tr_detail = json.loads(trusted_rev["detail_json"])
                cls._verify_receipt_binding(
                    tr_detail,
                    req_row=req_row,
                    submission_id=submission_id,
                    art_id=art_id,
                    art_ver=art_ver,
                    art_sha=art_sha,
                    label="review_report",
                )
                require(
                    review_attestation.review_report_sha256 == trusted_rev["expected_sha256"]
                    and review_attestation.review_report_rel_path == tr_detail.get("report_rel_path")
                    and review_attestation.reviewed_source_revision == tr_detail.get("reviewed_source_revision")
                    and (art_sha is None or tr_detail.get("reviewed_artifact_sha256") == art_sha),
                    "review attestation diverges from host trusted review receipt",
                )

                rev_member = conn.execute(
                    "SELECT harness, native_id FROM coord_members WHERE project=? AND worker=?",
                    (project, review_attestation.reviewer_worker),
                ).fetchone()
                require(rev_member is not None, "reviewer worker not registered in coord_members")
                require(
                    review_attestation.reviewer_harness == rev_member["harness"]
                    and review_attestation.reviewer_native_session == rev_member["native_id"],
                    "reviewer identity/session does not match registered member",
                )
                require(
                    review_attestation.reviewer_worker != author_worker
                    and review_attestation.reviewer_harness != author_harness
                    and review_attestation.reviewer_native_session != author_native,
                    "independent review requires distinct worker, harness, and native session",
                )

                rev_raw = _read_verified_project_file(
                    project_root,
                    review_attestation.review_report_rel_path,
                    review_attestation.review_report_sha256,
                    label="review report",
                )
                rev_doc = _parse_json_object(rev_raw, label="review report")
                require(
                    rev_doc.get("review_id") == review_attestation.review_id
                    and rev_doc.get("verdict") == "approved"
                    and rev_doc.get("reviewer_worker") == review_attestation.reviewer_worker
                    and rev_doc.get("reviewer_harness") == review_attestation.reviewer_harness
                    and rev_doc.get("reviewer_native_session") == review_attestation.reviewer_native_session
                    and rev_doc.get("reviewed_source_revision") == req_row["expected_source_revision_sha"]
                    and (art_id is None or rev_doc.get("artifact_id") == art_id)
                    and (art_ver is None or rev_doc.get("artifact_version") == art_ver)
                    and (art_sha is None or rev_doc.get("reviewed_artifact_sha256") == art_sha),
                    "review report content mismatch",
                )

                tw_row = conn.execute(
                    "SELECT * FROM tw_reviews WHERE project=? AND task_id=? AND review_id=?",
                    (project, task_id, review_attestation.review_id),
                ).fetchone()
                require(
                    tw_row is not None
                    and tw_row["verdict"] == "approved"
                    and tw_row["author_worker"] == author_worker
                    and tw_row["reviewer_worker"] == review_attestation.reviewer_worker
                    and (art_id is None or (
                        tw_row["artifact_id"] == art_id
                        and tw_row["version"] == art_ver
                        and tw_row["content_sha256"] == art_sha
                    )),
                    "independent review missing or mismatched in tw_reviews ledger",
                )

                if delegated_review is not None:
                    rev_tid, d_rev_id, _ = delegated_review
                    require(d_rev_id == review_attestation.review_id, "delegated review_id mismatch")
                    d_state = orch.task_state(rev_tid)
                    require(d_state["active_worker"] == review_attestation.reviewer_worker,
                            "delegated reviewer worker mismatch")
        except Denied as exc:
            with orch._tx():
                cls._record_decision(
                    conn,
                    gate_id=gate_id,
                    project=project,
                    task_id=task_id,
                    submission_id=submission_id,
                    contract_version=contract_version,
                    source_revision_sha=source_revision_sha,
                    config_sha256=config_sha256,
                    criteria_specs_sha256=criteria_specs_sha,
                    artifact_id=art_id,
                    artifact_version=art_ver,
                    artifact_sha256=art_sha,
                    test_bundle=test_bundle,
                    author_worker=author_worker,
                    author_harness=author_harness,
                    author_native_session=author_native,
                    review_attestation=review_attestation,
                    decision="REJECTED",
                    reason=str(exc),
                    criteria_specs_by_id=specs_by_id,
                    criteria_results=criteria_results,
                    evidence_refs=evidence_refs,
                    created_ns=now,
                )
            raise

        if commit_in_tx is None:
            return GateEvaluationRecord(
                gate_id=gate_id,
                project=project,
                task_id=task_id,
                submission_id=submission_id,
                decision="ACCEPTED",
                reason="verified (not committed; use accept_task_with_gate to commit)",
                contract_version=contract_version,
                source_revision_sha=source_revision_sha,
                config_sha256=config_sha256,
                artifact_id=art_id,
                artifact_version=art_ver,
                artifact_sha256=art_sha,
                test_run_id=test_bundle.test_run_id,
                test_report_sha256=test_bundle.report_sha256,
                review_id=review_attestation.review_id if review_attestation else "",
                review_report_sha256=review_attestation.review_report_sha256 if review_attestation else "",
                created_ns=now,
            )

        with orch._tx():
            commit_in_tx()
            approved_row = conn.execute(
                "SELECT acceptance_state, accepted_version, accepted_sha256, test_evidence_sha256 "
                "FROM p4_tasks WHERE project=? AND task_id=?",
                (project, task_id),
            ).fetchone()
            require(
                approved_row is not None
                and approved_row["acceptance_state"] == "approved"
                and approved_row["test_evidence_sha256"] == test_bundle.report_sha256
                and (art_id is None or (
                    approved_row["accepted_version"] == art_ver
                    and approved_row["accepted_sha256"] == art_sha
                )),
                "commit_in_tx did not approve task with matching revision and test digest",
            )
            return cls._record_decision(
                conn,
                gate_id=gate_id,
                project=project,
                task_id=task_id,
                submission_id=submission_id,
                contract_version=contract_version,
                source_revision_sha=source_revision_sha,
                config_sha256=config_sha256,
                criteria_specs_sha256=criteria_specs_sha,
                artifact_id=art_id,
                artifact_version=art_ver,
                artifact_sha256=art_sha,
                test_bundle=test_bundle,
                author_worker=author_worker,
                author_harness=author_harness,
                author_native_session=author_native,
                review_attestation=review_attestation,
                decision="ACCEPTED",
                reason="all frozen criteria, objective tests, host receipts, and independent review verified",
                criteria_specs_by_id=specs_by_id,
                criteria_results=criteria_results,
                evidence_refs=evidence_refs,
                created_ns=now,
            )

    @staticmethod
    def is_dependency_gate_valid(
        conn: sqlite3.Connection,
        *,
        project: str,
        task_id: str,
        accepted_version: Optional[int],
        accepted_sha256: Optional[str],
    ) -> bool:
        """Verify an A11-governed dependency still matches its frozen requirements and latest ACCEPTED gate."""
        ensure_gate_schema(conn)
        req = conn.execute(
            "SELECT contract_version, expected_source_revision_sha, expected_config_sha256, "
            "test_plan_sha256, criteria_specs_sha256 "
            "FROM p5_gate_requirements WHERE project=? AND task_id=?",
            (project, task_id),
        ).fetchone()
        if req is None:
            return True
        gate = conn.execute(
            "SELECT * FROM p5_gate_evaluations WHERE project=? AND task_id=? ORDER BY created_ns DESC, rowid DESC LIMIT 1",
            (project, task_id),
        ).fetchone()
        if gate is None or gate["decision"] != "ACCEPTED":
            return False
        if (
            gate["contract_version"] != req["contract_version"]
            or gate["source_revision_sha"] != req["expected_source_revision_sha"]
            or gate["config_sha256"] != req["expected_config_sha256"]
            or gate["test_plan_sha256"] != req["test_plan_sha256"]
            or gate["criteria_specs_sha256"] != req["criteria_specs_sha256"]
        ):
            return False
        if accepted_sha256 is not None and gate["artifact_sha256"] != accepted_sha256:
            return False
        if accepted_version is not None and gate["artifact_version"] != accepted_version:
            return False
        return True
