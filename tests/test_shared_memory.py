"""Tests for project-scoped shared memory, file ownership, and handoff fencing."""
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

from multi_harness.adapter import SessionRef
from multi_harness.message_store import Principal
from multi_harness.shared_memory import SharedMemoryStore


class SharedMemoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.other_ws = self.root / "other_workspace"
        self.other_ws.mkdir()
        self.db = self.root / "shared_memory.sqlite"
        self.store = SharedMemoryStore(self.db)

        self.project = "Multi-Harness"
        self.other_project = "Other-Project"
        self.codex = Principal(self.project, "codex")
        self.ag = Principal(self.project, "antigravity")
        self.outsider = Principal(self.other_project, "outsider")

        self.codex_session = SessionRef("codex", "local", self.project, str(uuid.uuid4()))
        self.ag_session = SessionRef("antigravity", "local", self.project, str(uuid.uuid4()))
        self.outsider_session = SessionRef("codex", "local", self.other_project, str(uuid.uuid4()))

        self.store.register_project(self.project, self.ws)
        self.store.register_project(self.other_project, self.other_ws)
        self.store.register_member(self.codex, self.codex_session)
        self.store.register_member(self.ag, self.ag_session)
        self.store.register_member(self.outsider, self.outsider_session)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_two_member_write_read_handoff_and_conflict_rejection(self):
        claimed = self.store.claim_artifact(
            self.codex,
            self.codex_session,
            "design-note",
            "notes/design.md",
            task_id="task-1",
            summary="initial claim",
        )
        self.assertEqual(claimed.version, 0)
        self.assertEqual(claimed.ownership_epoch, 1)

        v1 = self.store.write_artifact(
            self.codex,
            self.codex_session,
            "design-note",
            "# Design\nv1 content\n",
            expected_version=0,
            expected_epoch=1,
            task_id="task-1",
            summary="codex wrote v1",
        )
        self.assertEqual(v1.version, 1)
        self.assertEqual((self.ws / "notes/design.md").read_text(encoding="utf-8"), "# Design\nv1 content\n")

        # Antigravity reads the exact same version and SHA-256.
        read_by_ag = self.store.read_artifact(
            self.ag,
            self.ag_session,
            "design-note",
            expected_version=1,
            expected_sha256=v1.content_sha256,
        )
        self.assertEqual(read_by_ag.content, "# Design\nv1 content\n")

        # Non-owner write is rejected and durably audited.
        with self.assertRaises(PermissionError):
            self.store.write_artifact(
                self.ag,
                self.ag_session,
                "design-note",
                "hijack",
                expected_version=1,
                expected_epoch=1,
            )

        # Handoff without verified prior exit is rejected.
        with self.assertRaises(RuntimeError):
            self.store.initiate_handoff(
                self.codex,
                self.codex_session,
                "design-note",
                "antigravity",
                expected_version=1,
                expected_epoch=1,
                prior_exited_verified=False,
                prior_exit_evidence="",
            )

        handoff = self.store.initiate_handoff(
            self.codex,
            self.codex_session,
            "design-note",
            "antigravity",
            expected_version=1,
            expected_epoch=1,
            task_id="task-2",
            note="handoff to ag",
            prior_exited_verified=True,
            prior_exit_evidence="codex turn completed and idle",
        )
        self.assertEqual(handoff.state, "pending")

        # While handoff is pending, original owner cannot write.
        with self.assertRaises(RuntimeError):
            self.store.write_artifact(
                self.codex,
                self.codex_session,
                "design-note",
                "write during handoff",
                expected_version=1,
                expected_epoch=1,
            )

        accepted = self.store.accept_handoff(
            self.ag,
            self.ag_session,
            handoff.handoff_id,
            expected_sha256=v1.content_sha256,
        )
        self.assertEqual(accepted.owner_worker, "antigravity")
        self.assertEqual(accepted.ownership_epoch, 2)
        self.assertEqual(accepted.state, "active")

        # Stale owner write with old epoch is rejected and audited.
        with self.assertRaises(PermissionError):
            self.store.write_artifact(
                self.codex,
                self.codex_session,
                "design-note",
                "stale owner write",
                expected_version=1,
                expected_epoch=1,
            )

        v2 = self.store.write_artifact(
            self.ag,
            self.ag_session,
            "design-note",
            "# Design\nv2 by antigravity\n",
            expected_version=1,
            expected_epoch=2,
            task_id="task-2",
            summary="ag wrote v2",
        )
        self.assertEqual(v2.version, 2)

        events = self.store.events(self.codex, self.codex_session, artifact_id="design-note")
        event_types = [e["event_type"] for e in events]
        self.assertIn("write_conflict_rejected", event_types)
        self.assertEqual(event_types.count("write_conflict_rejected"), 3)
        revs = self.store.revisions(self.codex, self.codex_session, "design-note")
        self.assertEqual([r["version"] for r in revs], [1, 2])
        self.assertEqual([r["author_worker"] for r in revs], ["codex", "antigravity"])

    def test_expired_handoff_rejected_and_auditable(self):
        self.store.claim_artifact(self.codex, self.codex_session, "spec", "spec.md")
        v1 = self.store.write_artifact(
            self.codex,
            self.codex_session,
            "spec",
            "v1",
            expected_version=0,
            expected_epoch=1,
        )
        now = time.time_ns()
        handoff = self.store.initiate_handoff(
            self.codex,
            self.codex_session,
            "spec",
            "antigravity",
            expected_version=1,
            expected_epoch=1,
            prior_exited_verified=True,
            prior_exit_evidence="turn ended",
            ttl_seconds=10,
            now_ns=now,
        )
        with self.assertRaisesRegex(RuntimeError, "expired"):
            self.store.accept_handoff(
                self.ag,
                self.ag_session,
                handoff.handoff_id,
                expected_sha256=v1.content_sha256,
                now_ns=now + 11 * 10**9,
            )
        events = self.store.events(self.codex, self.codex_session, artifact_id="spec")
        self.assertEqual(events[-1]["event_type"], "handoff_rejected")
        self.assertIn("expired", events[-1]["detail"])
        # Original owner remains active after expired handoff is rolled back to active.
        idx = self.store.index(self.codex, self.codex_session)
        self.assertEqual(idx[0].owner_worker, "codex")
        self.assertEqual(idx[0].state, "active")

    def test_cross_project_and_path_traversal_rejected(self):
        self.store.claim_artifact(self.codex, self.codex_session, "doc", "docs/a.md")
        self.store.write_artifact(
            self.codex,
            self.codex_session,
            "doc",
            "secret project content",
            expected_version=0,
            expected_epoch=1,
        )
        with self.assertRaises(KeyError):
            self.store.read_artifact(self.outsider, self.outsider_session, "doc")
        with self.assertRaises(PermissionError):
            self.store.read_artifact(
                self.outsider,
                SessionRef("codex", "local", self.project, self.outsider_session.native_id),
                "doc",
            )
        with self.assertRaises(PermissionError):
            self.store.initiate_handoff(
                self.codex,
                self.codex_session,
                "doc",
                "outsider",
                expected_version=1,
                expected_epoch=1,
                prior_exited_verified=True,
                prior_exit_evidence="idle",
            )

        outside_file = self.root / "outside.txt"
        outside_file.write_text("nope", encoding="utf-8")
        symlink_path = self.ws / "escape.txt"
        symlink_path.symlink_to(outside_file)

        for bad_path in (
            "../outside.txt",
            "/etc/passwd",
            ".git/config",
            ".local/secret.json",
            "escape.txt",
            "sub/../a.md",
        ):
            with self.assertRaises(PermissionError):
                self.store.claim_artifact(
                    self.codex,
                    self.codex_session,
                    f"bad-{abs(hash(bad_path))}",
                    bad_path,
                )

    def test_disk_drift_detected_and_restart_preserves_cursors(self):
        self.store.claim_artifact(self.codex, self.codex_session, "art", "art.txt")
        self.store.write_artifact(
            self.codex,
            self.codex_session,
            "art",
            "clean",
            expected_version=0,
            expected_epoch=1,
        )
        seq1, batch1 = self.store.read_incremental(
            self.ag, self.ag_session, advance_cursor=True
        )
        self.assertGreater(seq1, 0)
        self.assertEqual([e["event_type"] for e in batch1], ["claimed", "write_intent_prepared", "written"])

        # Simulate restart by closing and reopening the SQLite store.
        self.store.close()
        self.store = SharedMemoryStore(self.db)
        self.assertEqual(self.store.get_cursor(self.ag, self.ag_session), seq1)

        seq2, batch2 = self.store.read_incremental(
            self.ag, self.ag_session, advance_cursor=True
        )
        self.assertEqual(seq2, seq1)
        self.assertEqual(batch2, ())

        # Tamper on disk outside SharedMemoryStore -> fail-closed on read and write.
        (self.ws / "art.txt").write_text("tampered", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "drift"):
            self.store.read_artifact(self.ag, self.ag_session, "art")
        with self.assertRaisesRegex(RuntimeError, "drift"):
            self.store.write_artifact(
                self.codex,
                self.codex_session,
                "art",
                "overwrite",
                expected_version=1,
                expected_epoch=1,
            )

    def test_sql_trigger_failure_after_os_replace_recovers_consistently_and_preserves_blob(self):
        self.store.claim_artifact(self.codex, self.codex_session, "doc", "docs/spec.md")
        v1 = self.store.write_artifact(
            self.codex,
            self.codex_session,
            "doc",
            "v1-baseline",
            expected_version=0,
            expected_epoch=1,
        )
        # Reproduce controller-injected SQL failure after os.replace and before ledger commit.
        self.store.db.execute(
            "CREATE TRIGGER fail_version_update BEFORE UPDATE OF version ON sm_artifacts "
            "BEGIN SELECT RAISE(ABORT, 'injected sql commit failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.write_artifact(
                self.codex,
                self.codex_session,
                "doc",
                "v2-failed-commit",
                expected_version=1,
                expected_epoch=1,
            )

        # File on disk has v2 while ledger still shows version=1 and frozen state.
        self.assertEqual((self.ws / "docs/spec.md").read_text(encoding="utf-8"), "v2-failed-commit")
        self.assertEqual(self.store.index(self.codex, self.codex_session)[0].version, 1)
        self.assertEqual(self.store.index(self.codex, self.codex_session)[0].state, "frozen")
        self.assertEqual(len(self.store.pending_intents(self.codex, self.codex_session)), 1)

        # Normal reads and writes fail-closed until explicit fenced recovery.
        with self.assertRaisesRegex(RuntimeError, "reconcile_artifact"):
            self.store.read_artifact(self.ag, self.ag_session, "doc")
        with self.assertRaisesRegex(RuntimeError, "frozen|reconcile_artifact"):
            self.store.write_artifact(
                self.codex,
                self.codex_session,
                "doc",
                "v3",
                expected_version=1,
                expected_epoch=1,
            )
        with self.assertRaises(ValueError):
            self.store.reconcile_artifact(
                self.codex,
                self.codex_session,
                "doc",
                policy="rollback",
                evidence="missing fence",
                prior_writer_fenced=False,
            )

        # Non-owner (antigravity) cannot roll_forward or rollback codex's artifact without trusted_host_override.
        with self.assertRaises(PermissionError):
            self.store.reconcile_artifact(
                self.ag,
                self.ag_session,
                "doc",
                policy="roll_forward",
                evidence="hijack attempt",
                prior_writer_fenced=True,
            )

        inspected = self.store.reconcile_artifact(
            self.codex,
            self.codex_session,
            "doc",
            policy="inspect_only",
            evidence="check drift",
            prior_writer_fenced=True,
        )
        self.assertEqual(inspected.status, "inspect_only")
        self.assertEqual(inspected.disk_matches, "target")
        v2_sha = inspected.preserved_target_sha256

        recovered = self.store.reconcile_artifact(
            self.codex,
            self.codex_session,
            "doc",
            policy="rollback",
            evidence="fenced sql failure rollback",
            prior_writer_fenced=True,
        )
        self.assertEqual(recovered.status, "rolled_back")
        self.assertEqual(recovered.version, 1)
        self.assertEqual((self.ws / "docs/spec.md").read_text(encoding="utf-8"), "v1-baseline")
        self.assertEqual(
            self.store.read_artifact(self.ag, self.ag_session, "doc").content,
            "v1-baseline",
        )
        # Failed v2 target remains preserved in immutable object store for forensics.
        self.assertEqual(self.store.read_blob(self.codex, self.codex_session, v2_sha), "v2-failed-commit")
        # Cross-project member cannot read another project's blob by SHA-256.
        with self.assertRaises(PermissionError):
            self.store.read_blob(self.outsider, self.outsider_session, v2_sha)

        # Repeated recovery is idempotent.
        again = self.store.reconcile_artifact(
            self.codex,
            self.codex_session,
            "doc",
            policy="rollback",
            evidence="idempotent check",
            prior_writer_fenced=True,
        )
        self.assertEqual(again.status, "already_consistent")
        self.assertEqual(again.content_sha256, v1.content_sha256)

    def test_real_subprocess_crash_recovery_roll_forward_and_pre_replace_abort(self):
        self.store.claim_artifact(self.codex, self.codex_session, "doc", "docs/crash.md")
        self.store.write_artifact(
            self.codex,
            self.codex_session,
            "doc",
            "v1",
            expected_version=0,
            expected_epoch=1,
        )
        # Simulate real process crash right after os.replace and before Tx2 commit.
        script = """
import os, sys, uuid
from pathlib import Path
from multi_harness.adapter import SessionRef
from multi_harness.message_store import Principal
import multi_harness.shared_memory as sm_mod

orig_replace = sm_mod.os.replace
def crash_after_replace(src, dst):
    orig_replace(src, dst)
    os._exit(74)
sm_mod.os.replace = crash_after_replace

store = sm_mod.SharedMemoryStore(Path(sys.argv[1]))
p = Principal(sys.argv[2], "codex")
s = SessionRef("codex", "local", sys.argv[2], sys.argv[3])
store.write_artifact(p, s, "doc", "v2-crashed", expected_version=1, expected_epoch=1, summary="crashed v2")
"""
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                script,
                str(self.db),
                self.project,
                self.codex_session.native_id,
            ],
            cwd=Path(__file__).resolve().parents[1],
            timeout=15,
        )
        self.assertEqual(proc.returncode, 74)
        self.assertEqual((self.ws / "docs/crash.md").read_text(encoding="utf-8"), "v2-crashed")

        with self.assertRaisesRegex(RuntimeError, "reconcile_artifact"):
            self.store.read_artifact(self.ag, self.ag_session, "doc")

        fwd = self.store.reconcile_artifact(
            self.codex,
            self.codex_session,
            "doc",
            policy="roll_forward",
            evidence="process 74 exited; target intact",
            prior_writer_fenced=True,
        )
        self.assertEqual(fwd.status, "rolled_forward")
        self.assertEqual(fwd.version, 2)
        self.assertEqual(self.store.read_artifact(self.ag, self.ag_session, "doc").content, "v2-crashed")

        # Simulate crash before os.replace (prepared intent in DB, base content still on disk).
        self.store.db.execute(
            "INSERT INTO sm_write_intents VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'prepared',?,NULL)",
            (
                uuid.uuid4().hex,
                self.project,
                "doc",
                "codex",
                "codex",
                "local",
                self.codex_session.native_id,
                None,
                2,
                1,
                fwd.content_sha256,
                "a" * 64,
                2,
                "pre-replace crash",
                time.time_ns(),
            ),
        )
        aborted = self.store.reconcile_artifact(
            self.codex,
            self.codex_session,
            "doc",
            policy="rollback",
            evidence="crash before replace",
            prior_writer_fenced=True,
        )
        self.assertEqual(aborted.status, "aborted")
        self.assertEqual(aborted.disk_matches, "base")
        self.assertEqual(self.store.read_artifact(self.ag, self.ag_session, "doc").content, "v2-crashed")

    def test_uncontrolled_external_modification_is_quarantined_without_overwrite(self):
        self.store.claim_artifact(self.codex, self.codex_session, "doc", "docs/ext.md")
        self.store.write_artifact(
            self.codex,
            self.codex_session,
            "doc",
            "v1",
            expected_version=0,
            expected_epoch=1,
        )
        # Non-cooperating OS process alters disk file outside SharedMemoryStore.
        (self.ws / "docs/ext.md").write_text("uncontrolled-external-write", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "manual quarantine"):
            self.store.reconcile_artifact(
                self.codex,
                self.codex_session,
                "doc",
                policy="rollback",
                evidence="check external",
                prior_writer_fenced=True,
            )
        # Must NOT blindly overwrite the external file.
        self.assertEqual(
            (self.ws / "docs/ext.md").read_text(encoding="utf-8"),
            "uncontrolled-external-write",
        )
        events = self.store.events(self.codex, self.codex_session, artifact_id="doc")
        self.assertEqual(events[-1]["event_type"], "external_drift_quarantined")

    def test_v1_schema_migrates_cleanly_to_v2(self):
        v1_db = self.root / "v1_legacy.sqlite"
        with SharedMemoryStore(v1_db) as s1:
            s1.register_project(self.project, self.ws)
            s1.register_member(self.codex, self.codex_session)
            s1.db.execute("UPDATE sm_meta SET value='1' WHERE key='schema_version'")
        with SharedMemoryStore(v1_db) as s2:
            ver = s2.db.execute("SELECT value FROM sm_meta WHERE key='schema_version'").fetchone()[0]
            self.assertEqual(ver, "2")

    def test_scope_enforcement_rejects_without_side_effects_and_audits(self):
        from multi_harness.permission_boundary import PermissionScope

        ro_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"read_artifact"}),
            allowed_rel_paths=frozenset({"notes/allowed.md"}),
            allow_write=False,
        )
        rw_scope = PermissionScope(
            project=self.project,
            allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact"}),
            allowed_rel_paths=frozenset({"notes/allowed.md"}),
            allow_write=True,
        )
        other_proj_scope = PermissionScope(
            project=self.other_project,
            allowed_tools=frozenset({"write_artifact"}),
            allowed_rel_paths=frozenset({"notes/allowed.md"}),
            allow_write=True,
        )

        # allow_write=False rejects claim_artifact before creating DB row or file.
        with self.assertRaises(PermissionError):
            self.store.claim_artifact(
                self.codex,
                self.codex_session,
                "a1",
                "notes/allowed.md",
                scope=ro_scope,
                required_tool="claim_artifact",
            )
        self.assertEqual(self.store.index(self.codex, self.codex_session), ())

        # Out-of-scope relative path rejected even with allow_write=True.
        with self.assertRaises(PermissionError):
            self.store.claim_artifact(
                self.codex,
                self.codex_session,
                "a1",
                "notes/outside.md",
                scope=rw_scope,
                required_tool="claim_artifact",
            )

        # Authorized claim + write succeeds, then read-only/cross-project write is rejected with 0 disk/version change.
        self.store.claim_artifact(
            self.codex,
            self.codex_session,
            "a1",
            "notes/allowed.md",
            scope=rw_scope,
            required_tool="claim_artifact",
        )
        v1 = self.store.write_artifact(
            self.codex,
            self.codex_session,
            "a1",
            "v1-clean",
            expected_version=0,
            expected_epoch=1,
            scope=rw_scope,
            required_tool="write_artifact",
        )
        for bad_scope in (ro_scope, other_proj_scope):
            with self.assertRaises(PermissionError):
                self.store.write_artifact(
                    self.codex,
                    self.codex_session,
                    "a1",
                    "corrupted",
                    expected_version=1,
                    expected_epoch=1,
                    scope=bad_scope,
                    required_tool="write_artifact",
                )
        self.assertEqual((self.ws / "notes/allowed.md").read_text(encoding="utf-8"), "v1-clean")
        self.assertEqual(
            self.store.read_artifact(
                self.ag,
                self.ag_session,
                "a1",
                scope=ro_scope,
                required_tool="read_artifact",
            ).content,
            "v1-clean",
        )
        # Forged session triggers auth_rejected audit.
        forged = SessionRef("codex", "local", self.project, str(uuid.uuid4()))
        with self.assertRaises(PermissionError):
            self.store.read_artifact(self.codex, forged, "a1")

        ev_types = [e["event_type"] for e in self.store.events(self.codex, self.codex_session)]
        self.assertIn("permission_rejected", ev_types)
        self.assertIn("auth_rejected", ev_types)
        self.assertEqual(v1.version, 1)

    def test_strict_require_scope_rejects_omitted_scope_or_tool(self):
        from multi_harness.permission_boundary import PermissionScope

        strict_db = self.root / "strict_sm.sqlite"
        with SharedMemoryStore(strict_db, require_scope=True) as strict:
            strict.register_project(self.project, self.ws)
            strict.register_member(self.codex, self.codex_session)
            rw_scope = PermissionScope(
                project=self.project,
                allowed_tools=frozenset({"claim_artifact", "write_artifact", "read_artifact", "reconcile_artifact"}),
                allowed_rel_paths=frozenset({"notes/strict.md"}),
                allow_write=True,
            )

            # Omitting scope or required_tool must fail closed without creating DB row or file.
            with self.assertRaises(PermissionError):
                strict.claim_artifact(
                    self.codex,
                    self.codex_session,
                    "s1",
                    "notes/strict.md",
                    required_tool="claim_artifact",
                )
            with self.assertRaises(PermissionError):
                strict.claim_artifact(
                    self.codex,
                    self.codex_session,
                    "s1",
                    "notes/strict.md",
                    scope=rw_scope,
                )
            self.assertEqual(strict.index(self.codex, self.codex_session), ())

            # Valid explicit scope + required_tool succeeds, then omitted tool on write/read/reconcile rejects.
            strict.claim_artifact(
                self.codex,
                self.codex_session,
                "s1",
                "notes/strict.md",
                scope=rw_scope,
                required_tool="claim_artifact",
            )
            strict.write_artifact(
                self.codex,
                self.codex_session,
                "s1",
                "clean",
                expected_version=0,
                expected_epoch=1,
                scope=rw_scope,
                required_tool="write_artifact",
            )
            with self.assertRaises(PermissionError):
                strict.write_artifact(
                    self.codex,
                    self.codex_session,
                    "s1",
                    "dirty",
                    expected_version=1,
                    expected_epoch=1,
                    scope=rw_scope,
                )
            with self.assertRaises(PermissionError):
                strict.read_artifact(
                    self.codex,
                    self.codex_session,
                    "s1",
                    scope=rw_scope,
                )
            with self.assertRaises(PermissionError):
                strict.reconcile_artifact(
                    self.codex,
                    self.codex_session,
                    "s1",
                    policy="inspect_only",
                    evidence="check",
                    prior_writer_fenced=True,
                    scope=rw_scope,
                )
            self.assertEqual((self.ws / "notes/strict.md").read_text(encoding="utf-8"), "clean")
            rejected = [
                e for e in strict.events(self.codex, self.codex_session)
                if e["event_type"] == "permission_rejected"
            ]
            self.assertEqual(len(rejected), 5)


if __name__ == "__main__":
    unittest.main()
