from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from eglass_size_sync.binder_norm.contracts import NormRuleSpec, NormalizedMatVector
from eglass_size_sync.chopper_sum.service import ChopperSumService
from eglass_size_sync.oven_filter.contracts import FilteredMatVector
from eglass_size_sync.roving_store.contracts import (
    IdempotencyConflictError,
    OptimisticLockError,
)
from eglass_size_sync.roving_store.service import RovingStoreService


def _shard_stats(
    sum_svc: ChopperSumService,
    shard_id: str,
    start_seq: int,
    count: int = 5,
    rule_version: str = "sizing-v2.4",
):
    items: list[FilteredMatVector] = []
    for i in range(start_seq, start_seq + count):
        z0 = ((i % 4) - 1.5) * 0.5
        z1 = (((i + 1) % 3) - 1.0) * 0.4
        z2 = (((i + 2) % 5) - 2.0) * 0.3
        z3 = ((i % 2) - 0.5) * 0.25
        y = 4.2 + 0.45 * z0 - 0.2 * z1 + 0.28 * z2 - 0.1 * z3
        vec = NormalizedMatVector(
            canonical_key=f"RL-ST|{shard_id}|OV-Z1|{i:06d}|{2000 + i}",
            shard_id=shard_id,
            rule_version=rule_version,
            features=(z0, z1, z2, z3),
            missing_flags=(0, 0, 0, 0),
            raw_values=(6.4, 24.0, 260.0, 188.0),
            target_binder=y,
            target_valid=True,
            basis_gsm=300.0,
            grade_code="standard_csm",
            effective_weight=1.0,
            is_valid=True,
            scale_tags=(),
        )
        items.append(
            FilteredMatVector(
                vector=vec,
                adjudicated_weight=1.0,
                status="accepted",
                anomaly_flags=(),
            )
        )
    return sum_svc.aggregate_filtered(items, rule_version=rule_version, shard_id=shard_id)


class TestRovingStore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "roving_test.sqlite3"
        self.store = RovingStoreService(db_path=self.db_path)
        self.sum_svc = ChopperSumService()
        self.rule = NormRuleSpec(
            rule_version="sizing-v2.4",
            feature_means=(6.4, 24.0, 260.0, 188.0),
            feature_stds=(0.85, 3.2, 24.0, 9.5),
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_enables_sqlite_wal_mode_on_file_db(self) -> None:
        self.assertEqual(self.store.journal_mode().lower(), "wal")

    def test_rule_upsert_and_optimistic_lock_enforcement(self) -> None:
        r1 = self.store.upsert_rule(self.rule, expected_revision=0)
        self.assertEqual(r1.revision, 1)

        with self.assertRaises(OptimisticLockError):
            self.store.upsert_rule(self.rule, expected_revision=0)

        r2 = self.store.upsert_rule(self.rule, expected_revision=1)
        self.assertEqual(r2.revision, 2)
        fetched = self.store.get_rule("sizing-v2.4")
        self.assertIsNotNone(fetched)
        self.assertEqual(fetched.revision, 2)

    def test_idempotent_batch_replay_returns_cached_snapshot_without_double_count(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=6)
        snap1, rec1 = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-1",
            batch_id="B-001",
            payload_digest="digest-abc",
            rule=self.rule,
            shard_stats_list=[sh1],
            expected_revision=0,
        )
        self.assertFalse(rec1.was_duplicate)
        self.assertEqual(snap1.valid_samples, 6)
        self.assertEqual(snap1.revision, 1)

        snap2, rec2 = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-1",
            batch_id="B-001",
            payload_digest="digest-abc",
            rule=self.rule,
            shard_stats_list=[sh1],
        )
        self.assertTrue(rec2.was_duplicate)
        self.assertEqual(snap2.valid_samples, 6)
        self.assertEqual(snap2.revision, 1)

    def test_idempotency_conflict_raises_when_digest_differs(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=4)
        self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-1",
            batch_id="B-002",
            payload_digest="digest-111",
            rule=self.rule,
            shard_stats_list=[sh1],
        )
        with self.assertRaises(IdempotencyConflictError):
            self.store.commit_batch_checkpoint(
                checkpoint_id="CKPT-1",
                batch_id="B-002",
                payload_digest="digest-222",
                rule=self.rule,
                shard_stats_list=[sh1],
            )

    def test_checkpoint_optimistic_lock_rejects_stale_revision(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=4)
        sh2 = _shard_stats(self.sum_svc, "SH-A2", 10, count=4)
        self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-LOCK",
            batch_id="B-101",
            payload_digest="d1",
            rule=self.rule,
            shard_stats_list=[sh1],
            expected_revision=0,
        )
        with self.assertRaises(OptimisticLockError):
            self.store.commit_batch_checkpoint(
                checkpoint_id="CKPT-LOCK",
                batch_id="B-102",
                payload_digest="d2",
                rule=self.rule,
                shard_stats_list=[sh2],
                expected_revision=0,
            )

    def test_late_shard_retraction_rolls_back_to_exact_remaining_state(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=6)
        sh2 = _shard_stats(self.sum_svc, "SH-B2", 20, count=5)
        sh3 = _shard_stats(self.sum_svc, "SH-C3", 40, count=4)

        snap_all, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-RET",
            batch_id="B-ALL",
            payload_digest="dall",
            rule=self.rule,
            shard_stats_list=[sh1, sh2, sh3],
        )
        self.assertEqual(snap_all.valid_samples, 15)
        self.assertEqual(snap_all.active_shards, 3)

        ret = self.store.retract_shard(
            checkpoint_id="CKPT-RET",
            shard_id="SH-B2",
            rule=self.rule,
            expected_revision=snap_all.revision,
            reason="late_nozzle_fault",
        )
        self.assertEqual(ret.retracted_entries, 1)
        self.assertEqual(ret.new_revision, 2)
        self.assertEqual(ret.snapshot.active_shards, 2)
        self.assertEqual(ret.snapshot.retracted_shards, 1)
        self.assertEqual(ret.snapshot.valid_samples, 10)

        # 与仅含 SH-A1 和 SH-C3 的独立检查点严格位级一致
        snap_ref, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-REF",
            batch_id="B-REF",
            payload_digest="dref",
            rule=self.rule,
            shard_stats_list=[sh1, sh3],
        )
        self.assertEqual(ret.snapshot.canonical_xor_hex, snap_ref.canonical_xor_hex)
        self.assertEqual(ret.snapshot.merged_stats.xtx_q, snap_ref.merged_stats.xtx_q)
        self.assertEqual(ret.snapshot.merged_stats.xty_q, snap_ref.merged_stats.xty_q)
        self.assertEqual(ret.snapshot.coefficients.weights, snap_ref.coefficients.weights)
        self.assertEqual(ret.snapshot.coefficients.bias, snap_ref.coefficients.bias)

    def test_retraction_of_missing_or_already_retracted_shard_raises(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-ONLY", 1, count=3)
        snap, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-ONE",
            batch_id="B-ONE",
            payload_digest="done",
            rule=self.rule,
            shard_stats_list=[sh1],
        )
        ret = self.store.retract_shard("CKPT-ONE", "SH-ONLY", self.rule, expected_revision=snap.revision)
        self.assertEqual(ret.snapshot.valid_samples, 0)
        with self.assertRaises(KeyError):
            self.store.retract_shard("CKPT-ONE", "SH-ONLY", self.rule)
        entries = self.store.list_shard_entries("CKPT-ONE")
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].status, "retracted")

    def test_isolate_shard_excludes_head_from_reconciliation_and_coefficients(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=6)
        sh2 = _shard_stats(self.sum_svc, "SH-B2", 20, count=5)
        snap_all, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-ISO",
            batch_id="B-ALL",
            payload_digest="dall",
            rule=self.rule,
            shard_stats_list=[sh1, sh2],
        )
        self.assertEqual(snap_all.active_shards, 2)

        iso = self.store.isolate_shard(
            "CKPT-ISO", "SH-B2", self.rule,
            expected_revision=snap_all.revision, reason="chopper_head_fault_majority",
        )
        self.assertTrue(iso.durable)
        self.assertEqual(iso.snapshot.active_shards, 1)
        self.assertEqual(iso.snapshot.valid_samples, 6)
        entries = self.store.list_shard_entries("CKPT-ISO")
        b2 = [e for e in entries if e.shard_id == "SH-B2"]
        self.assertTrue(all(e.status == "isolated" for e in b2))
        self.assertIn("SH-B2", self.store.list_isolated_shards("CKPT-ISO"))

        # 已确认隔离的机头再次上报（中断恢复后）仍不入账，修订号不变
        rev_before = iso.snapshot.revision
        snap_again, receipt = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-ISO",
            batch_id="B-RESEND",
            payload_digest="dresend",
            rule=self.rule,
            shard_stats_list=[sh2],
        )
        self.assertFalse(receipt.was_duplicate)
        self.assertEqual(snap_again.active_shards, 1)
        self.assertEqual(snap_again.valid_samples, 6)
        self.assertEqual(snap_again.revision, rev_before)

    def test_isolation_survives_store_reopen(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=4)
        sh2 = _shard_stats(self.sum_svc, "SH-B2", 20, count=4)
        snap, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-DUR", batch_id="B-1", payload_digest="d1",
            rule=self.rule, shard_stats_list=[sh1, sh2],
        )
        self.store.isolate_shard("CKPT-DUR", "SH-B2", self.rule, expected_revision=snap.revision)
        self.store.close()

        reopened = RovingStoreService(db_path=self.db_path)
        try:
            self.assertIn("SH-B2", reopened.list_isolated_shards("CKPT-DUR"))
            snap2, _ = reopened.commit_batch_checkpoint(
                checkpoint_id="CKPT-DUR", batch_id="B-2", payload_digest="d2",
                rule=self.rule, shard_stats_list=[sh2],
            )
            self.assertEqual(snap2.active_shards, 1)
            self.assertEqual(snap2.valid_samples, 4)
        finally:
            reopened.close()

    def test_isolated_shard_is_excluded_even_if_previously_retracted(self) -> None:
        sh1 = _shard_stats(self.sum_svc, "SH-A1", 1, count=4)
        sh2 = _shard_stats(self.sum_svc, "SH-B2", 20, count=4)
        snap, _ = self.store.commit_batch_checkpoint(
            checkpoint_id="CKPT-RI", batch_id="B-1", payload_digest="d1",
            rule=self.rule, shard_stats_list=[sh1, sh2],
        )
        ret = self.store.retract_shard("CKPT-RI", "SH-B2", self.rule, expected_revision=snap.revision)
        iso = self.store.isolate_shard("CKPT-RI", "SH-B2", self.rule, expected_revision=ret.new_revision)
        self.assertEqual(iso.isolated_entries, 1)
        entries = self.store.list_shard_entries("CKPT-RI")
        self.assertEqual([e.status for e in entries if e.shard_id == "SH-B2"], ["isolated"])


if __name__ == "__main__":
    unittest.main()
