from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from eglass_size_sync.mat_sampling.contracts import RawMatSample
from eglass_size_sync.pipeline import EglassSizeSyncPipeline


def _sample(roll: str, head: str, shard: str, slot: int, *, atomizer: float = 260.0) -> RawMatSample:
    return RawMatSample(
        roll_id=roll,
        chopper_head=head,
        oven_zone="OV-Z1",
        slot_seq=slot,
        sample_ts_s=100.0 + slot,
        silane_solids_pct=6.4,
        belt_speed_mpm=24.0,
        atomizer_kpa=atomizer,
        oven_air_c=188.0,
        binder_wt_pct=4.3,
        basis_gsm=300.0,
        belt_occupied=True,
        is_pad=False,
        sample_weight=1.0,
        grade_code="standard_csm",
        shard_id=shard,
    )


class TestHeadIsolationPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmpdir.name) / "isolation_pipeline.sqlite3")
        self.pipe = EglassSizeSyncPipeline(db_path=self.db_path)

    def tearDown(self) -> None:
        self.pipe.close()
        self.tmpdir.cleanup()

    def test_fault_majority_head_is_auto_isolated_and_excluded_from_coefficients(self) -> None:
        samples = [
            _sample("RL-1", "CH-A1", "SH-CH-A1", 1),
            _sample("RL-1", "CH-A1", "SH-CH-A1", 2),
            _sample("RL-2", "CH-B1", "SH-CH-B1", 1),
            _sample("RL-2", "CH-B1", "SH-CH-B1", 2),
            _sample("RL-3", "CH-C1", "SH-CH-C1", 1),
            _sample("RL-3", "CH-C1", "SH-CH-C1", 2),
            _sample("RL-4", "CH-B2", "SH-CH-B2", 1, atomizer=540.0),
            _sample("RL-4", "CH-B2", "SH-CH-B2", 2, atomizer=545.0),
            _sample("RL-4", "CH-B2", "SH-CH-B2", 3, atomizer=560.0),
            _sample("RL-4", "CH-B2", "SH-CH-B2", 4),
        ]
        resp = self.pipe.align_batch("CKPT-ISO", "B-1", samples, "sizing-v2.4")
        payload = resp.to_dict()
        self.assertIn("SH-CH-B2", payload["auto_isolated_shards"])
        # 故障过半后整机头停用：B2 唯一一条正常卷也不允许影响系数
        self.assertEqual(resp.snapshot.active_shards, 3)
        self.assertEqual(resp.snapshot.valid_samples, 6)
        self.assertEqual(
            [e.status for e in self.pipe.store.list_shard_entries("CKPT-ISO") if e.shard_id == "SH-CH-B2"],
            ["isolated"],
        )

    def test_isolated_head_stays_excluded_after_reopen(self) -> None:
        samples = [
            _sample("RL-1", "CH-A1", "SH-CH-A1", 1),
            _sample("RL-1", "CH-A1", "SH-CH-A1", 2),
            _sample("RL-2", "CH-B2", "SH-CH-B2", 1, atomizer=540.0),
            _sample("RL-2", "CH-B2", "SH-CH-B2", 2, atomizer=545.0),
        ]
        first = self.pipe.align_batch("CKPT-DUR", "B-1", samples, "sizing-v2.4")
        self.assertIn("SH-CH-B2", first.to_dict()["auto_isolated_shards"])
        valid_after_isolation = first.snapshot.valid_samples
        self.pipe.close()

        reopened = EglassSizeSyncPipeline(db_path=self.db_path)
        try:
            self.assertIn("SH-CH-B2", reopened.store.list_isolated_shards("CKPT-DUR"))
            resend = [s for s in samples if s.shard_id == "SH-CH-B2"]
            resp = reopened.align_batch("CKPT-DUR", "B-2", resend, "sizing-v2.4")
            payload = resp.to_dict()
            self.assertIn("SH-CH-B2", payload["durable_excluded_shards"])
            self.assertEqual(resp.snapshot.valid_samples, valid_after_isolation)
            self.assertTrue(all(
                e.status == "isolated"
                for e in reopened.store.list_shard_entries("CKPT-DUR")
                if e.shard_id == "SH-CH-B2"
            ))
        finally:
            reopened.close()

    def test_explicit_isolate_api_and_late_fault_record_flow(self) -> None:
        samples = [
            _sample("RL-1", "CH-A1", "SH-CH-A1", 1),
            _sample("RL-1", "CH-A1", "SH-CH-A1", 2),
            _sample("RL-2", "CH-A2", "SH-CH-A2", 1),
            _sample("RL-2", "CH-A2", "SH-CH-A2", 2),
        ]
        resp = self.pipe.align_batch("CKPT-LATE", "B-1", samples, "sizing-v2.4")
        iso = self.pipe.isolate_shard(
            "CKPT-LATE", "SH-CH-A2", expected_revision=resp.snapshot.revision, reason="late_fault_record"
        )
        self.assertEqual(iso.snapshot.active_shards, 1)
        self.assertEqual(iso.isolated_shard_id, "SH-CH-A2")

    def test_sharded_and_whole_batch_remain_equivalent_with_new_adjudication(self) -> None:
        samples = self.pipe.audit.generate_synthetic_rolls(rolls=14, slots_per_roll=4, seed=202)
        whole = self.pipe.align_batch("CKPT-EQ", "B-WHOLE", samples, "sizing-v2.4", slice_size=1024)

        split_pipe = EglassSizeSyncPipeline(db_path=":memory:")
        try:
            by_shard: dict[str, list[RawMatSample]] = {}
            for item in samples:
                by_shard.setdefault(item.shard_id, []).append(item)
            expected_rev = 0
            last = None
            for idx, sid in enumerate(sorted(by_shard)):
                last = split_pipe.align_batch(
                    "CKPT-EQ", f"B-S{idx}", by_shard[sid], "sizing-v2.4",
                    slice_size=3, expected_revision=expected_rev,
                )
                expected_rev = last.snapshot.revision
            assert last is not None
            self.assertEqual(last.snapshot.canonical_xor_hex, whole.snapshot.canonical_xor_hex)
            self.assertEqual(last.snapshot.coefficients.weights, whole.snapshot.coefficients.weights)
            self.assertEqual(last.snapshot.coefficients.bias, whole.snapshot.coefficients.bias)
            self.assertEqual(last.snapshot.valid_samples, whole.snapshot.valid_samples)
        finally:
            split_pipe.close()

    def test_idempotent_replay_does_not_retrigger_isolation_or_revision_bump(self) -> None:
        samples = [
            _sample("RL-1", "CH-A1", "SH-CH-A1", 1),
            _sample("RL-1", "CH-A1", "SH-CH-A1", 2),
            _sample("RL-2", "CH-B2", "SH-CH-B2", 1, atomizer=540.0),
            _sample("RL-2", "CH-B2", "SH-CH-B2", 2, atomizer=545.0),
        ]
        first = self.pipe.align_batch("CKPT-IDEM", "B-1", samples, "sizing-v2.4")
        rev = first.snapshot.revision
        again = self.pipe.align_batch("CKPT-IDEM", "B-1", samples, "sizing-v2.4")
        self.assertTrue(again.receipt.was_duplicate)
        self.assertEqual(again.snapshot.revision, rev)
        self.assertEqual(again.to_dict()["auto_isolated_shards"], [])


if __name__ == "__main__":
    unittest.main()
