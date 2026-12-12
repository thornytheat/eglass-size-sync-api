from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any, Sequence

from eglass_size_sync.adhesion_audit.contracts import BenchmarkReport, ResidualReconciliation
from eglass_size_sync.adhesion_audit.service import AdhesionAuditService
from eglass_size_sync.binder_norm.contracts import NormRuleSpec, NormalizationReport
from eglass_size_sync.binder_norm.service import BinderNormService
from eglass_size_sync.chopper_sum.service import ChopperSumService
from eglass_size_sync.coat_accum.contracts import VersionLockError
from eglass_size_sync.coat_accum.service import CoatAccumService
from eglass_size_sync.mat_sampling.contracts import DryingWindow, RawMatSample, SamplingSummary
from eglass_size_sync.mat_sampling.service import MatSamplingService
from eglass_size_sync.oven_filter.contracts import OvenFilterReport
from eglass_size_sync.oven_filter.service import OvenFilterService
from eglass_size_sync.roving_store.contracts import (
    BatchReceipt, CheckpointSnapshot, IdempotencyConflictError,
    IsolationResult, OptimisticLockError, RetractionResult, RuleRecord,
)
from eglass_size_sync.roving_store.service import RovingStoreService


def _default_config_dir() -> Path:
    here = Path(__file__).resolve()
    for parent in (here.parents[2], Path.cwd()):
        cfg = parent / "config"
        if (cfg / "sizing_profile.json").is_file() and (cfg / "dryer_bounds.json").is_file():
            return cfg
    return here.parents[2] / "config"


@dataclass
class AlignmentBatchResponse:
    """单次短切毡批次对齐与检查点持久化汇总结果。"""

    snapshot: CheckpointSnapshot
    receipt: BatchReceipt
    sampling: SamplingSummary
    normalization: NormalizationReport
    filtering: OvenFilterReport
    reconciliation: ResidualReconciliation
    auto_isolated_shards: tuple[str, ...] = ()
    durable_excluded_shards: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "checkpoint": self.snapshot.to_summary_dict(),
            "receipt": {
                "batch_id": self.receipt.batch_id,
                "payload_digest": self.receipt.payload_digest,
                "was_duplicate": self.receipt.was_duplicate,
                "created_at": self.receipt.created_at,
            },
            "sampling": {
                "total_slots": self.sampling.total_slots,
                "valid_slots": self.sampling.valid_slots,
                "empty_belt_slots": self.sampling.empty_belt_slots,
                "pad_slots": self.sampling.pad_slots,
                "out_of_window_slots": self.sampling.out_of_window_slots,
                "slice_count": self.sampling.slice_count,
            },
            "normalization": {
                "rule_version": self.normalization.rule_version,
                "valid_records": self.normalization.valid_records,
                "sentinel_hits": self.normalization.sentinel_hits,
                "extreme_scale_hits": self.normalization.extreme_scale_hits,
                "zero_var_features": list(self.normalization.zero_var_features),
            },
            "filtering": {
                "accepted_count": self.filtering.accepted_count,
                "marine_preserved_count": self.filtering.marine_preserved_count,
                "downweighted_count": self.filtering.downweighted_count,
                "isolated_count": self.filtering.isolated_count,
                "insufficient_evidence_count": self.filtering.insufficient_evidence_count,
                "flagged_shards": list(self.filtering.flagged_shards),
                "auto_isolated_shards": list(self.filtering.auto_isolated_shards),
            },
            "auto_isolated_shards": list(self.auto_isolated_shards),
            "durable_excluded_shards": list(self.durable_excluded_shards),
            "reconciliation": self.reconciliation.to_dict(),
        }


class EglassSizeSyncPipeline:
    """无碱玻纤短切毡浸润剂固着量微批分片聚合与持久化端到端编排器。"""

    def __init__(self, db_path: str | Path = ":memory:", config_dir: str | Path | None = None) -> None:
        cfg_root = Path(config_dir) if config_dir else _default_config_dir()
        profile_path, bounds_path = cfg_root / "sizing_profile.json", cfg_root / "dryer_bounds.json"
        self.sampling = MatSamplingService.from_bounds_file(bounds_path) if bounds_path.is_file() else MatSamplingService()
        self.norm = BinderNormService.from_profile_file(profile_path) if profile_path.is_file() else BinderNormService()
        self.oven_filter = OvenFilterService.from_bounds_file(bounds_path) if bounds_path.is_file() else OvenFilterService()
        self.chopper_sum = ChopperSumService()
        self.coat_accum = CoatAccumService()
        self.store = RovingStoreService(db_path=db_path)
        self.audit = AdhesionAuditService(self.sampling, self.norm, self.oven_filter, self.chopper_sum, self.coat_accum)
        self._sync_initial_rules()

    def _sync_initial_rules(self) -> None:
        for ver in self.norm.list_rule_versions():
            if self.store.get_rule(ver) is None:
                self.store.upsert_rule(self.norm.get_rule(ver))
        for rec in self.store.list_rules():
            self.norm.register_rule(rec.spec)

    def close(self) -> None:
        self.store.close()

    def register_rule(self, rule: NormRuleSpec, expected_revision: int | None = None) -> RuleRecord:
        saved = self.store.upsert_rule(rule, expected_revision=expected_revision)
        self.norm.register_rule(rule)
        return saved

    @staticmethod
    def compute_payload_digest(checkpoint_id: str, rule_version: str, samples: Sequence[RawMatSample]) -> str:
        canonical = sorted((s.sort_tuple(), s.to_dict()) for s in samples)
        body = json.dumps({"checkpoint_id": checkpoint_id, "rule_version": rule_version, "samples": [c[1] for c in canonical]}, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(body.encode("utf-8")).hexdigest()[:32]

    def align_batch(
        self,
        checkpoint_id: str,
        batch_id: str,
        samples: Sequence[RawMatSample],
        rule_version: str | None = None,
        slice_size: int = 16,
        expected_revision: int | None = None,
        window: DryingWindow | None = None,
    ) -> AlignmentBatchResponse:
        rule = self.norm.get_rule(rule_version)
        payload_digest = self.compute_payload_digest(checkpoint_id, rule.rule_version, samples)
        masked, s_sum = self.sampling.ingest_and_mask(samples, window=window, canonicalize=True)
        sharded_slices = self.sampling.split_by_shard(masked, max(1, slice_size), rule.rule_version)
        slice_total = sum(len(v) for v in sharded_slices.values())
        s_sum = SamplingSummary(s_sum.total_slots, s_sum.valid_slots, s_sum.empty_belt_slots, s_sum.pad_slots, s_sum.out_of_window_slots, s_sum.zero_weight_slots, slice_total)

        vectors, norm_report = self.norm.transform_records(masked, rule.rule_version)
        filtered, filter_report = self.oven_filter.filter_batch(vectors)
        by_shard: dict[str, list] = {}
        for item in filtered:
            by_shard.setdefault(item.vector.shard_id, []).append(item)

        # 已确认隔离的机头（故障过半，持久化状态）：其卷不参与对账与系数，且换版中断恢复后仍不入账
        durable_isolated = set(self.store.list_isolated_shards(checkpoint_id))
        admitted_shards = sorted(k for k in by_shard if k not in durable_isolated)
        shard_stats = [self.chopper_sum.aggregate_filtered(by_shard[k], rule.rule_version, k) for k in admitted_shards]

        # 幂等重放走缓存快照，不重复触发隔离裁定或修订号递增
        prior_receipt = self.store.get_batch_receipt(batch_id)
        if prior_receipt is not None:
            if str(prior_receipt["payload_digest"]) != payload_digest:
                raise IdempotencyConflictError(
                    f"Batch {batch_id} digest conflict: {prior_receipt['payload_digest']} != {payload_digest}"
                )
            cached = self.store.get_checkpoint(str(prior_receipt["checkpoint_id"]))
            assert cached is not None
            receipt = BatchReceipt(
                batch_id, payload_digest, cached.checkpoint_id, rule.rule_version, True, str(prior_receipt["created_at"])
            )
            recon = self.audit.reconcile_residuals(
                [item for item in filtered if item.vector.shard_id not in durable_isolated],
                rule, cached.coefficients,
            )
            resp = AlignmentBatchResponse(cached, receipt, s_sum, norm_report, filter_report, recon)
            resp.durable_excluded_shards = tuple(sorted(durable_isolated))
            return resp

        snapshot, receipt = self.store.commit_batch_checkpoint(checkpoint_id, batch_id, payload_digest, rule, shard_stats, expected_revision)

        # 系统裁定：本批故障占比过半的机头立即持久化隔离，重算检查点使对账与系数停用其卷
        auto_isolations: list[IsolationResult] = []
        for sid in filter_report.auto_isolated_shards:
            if sid in durable_isolated:
                continue
            result = self.store.mark_shard_isolated_if_absent(checkpoint_id, sid, rule)
            if result is not None:
                auto_isolations.append(result)
        if auto_isolations:
            snapshot = auto_isolations[-1].snapshot

        excluded = durable_isolated | {iso.isolated_shard_id for iso in auto_isolations}
        recon = self.audit.reconcile_residuals(
            [item for item in filtered if item.vector.shard_id not in excluded],
            rule, snapshot.coefficients,
        )
        resp = AlignmentBatchResponse(snapshot, receipt, s_sum, norm_report, filter_report, recon)
        resp.auto_isolated_shards = tuple(iso.isolated_shard_id for iso in auto_isolations)
        resp.durable_excluded_shards = tuple(sorted(durable_isolated))
        return resp

    def isolate_shard(
        self, checkpoint_id: str, shard_id: str, expected_revision: int | None = None,
        reason: str = "chopper_head_fault_majority",
    ) -> IsolationResult:
        ckpt = self.store.get_checkpoint(checkpoint_id)
        if ckpt is None:
            raise KeyError(f"Checkpoint not found: {checkpoint_id}")
        return self.store.isolate_shard(
            checkpoint_id, shard_id, self.norm.get_rule(ckpt.rule_version), expected_revision, reason
        )

    def retract_shard(
        self, checkpoint_id: str, shard_id: str, expected_revision: int | None = None, reason: str = "late_chopper_retraction"
    ) -> RetractionResult:
        ckpt = self.store.get_checkpoint(checkpoint_id)
        if ckpt is None:
            raise KeyError(f"Checkpoint not found: {checkpoint_id}")
        return self.store.retract_shard(checkpoint_id, shard_id, self.norm.get_rule(ckpt.rule_version), expected_revision, reason)

    def run_demo(self) -> dict[str, Any]:
        samples = self.audit.generate_synthetic_rolls(rolls=24, slots_per_roll=5, seed=1411)
        res = self.align_batch("CKPT-LINE-A", "BATCH-DEMO-001", samples, self.norm.default_version, slice_size=12)
        eq = self.audit.verify_five_state_equivalence(samples, self.norm.default_version, slice_size=11)
        retracted = self.retract_shard("CKPT-LINE-A", "SH-CH-B2", res.snapshot.revision, "demo_late_chopper_head_retract")
        return {
            "alignment": res.to_dict(),
            "five_state_equivalence": {
                "passed": eq.passed,
                "digest_identical": eq.digest_identical,
                "max_moment_diff": eq.max_moment_diff,
                "max_coeff_diff": eq.max_coeff_diff,
                "max_step_diff": eq.max_step_diff,
            },
            "retraction": retracted.to_dict(),
        }

    def run_bench(self, rolls: int = 400, slice_size: int = 32, rule_version: str | None = None) -> BenchmarkReport:
        return self.audit.run_benchmark(rolls=rolls, slice_size=slice_size, rule_version=rule_version)

    def run_fault_replay(self) -> dict[str, Any]:
        base = self.audit.generate_synthetic_rolls(rolls=16, slots_per_roll=4, seed=2026)
        padded = self.sampling.append_belt_padding(base, pad_count=10, pad_value=-77.0)
        eq_base = self.audit.verify_five_state_equivalence(base, slice_size=5)
        eq_pad = self.audit.verify_five_state_equivalence(padded, slice_size=5)
        pad_ok = eq_base.outcomes[0].canonical_xor_hex == eq_pad.outcomes[0].canonical_xor_hex and eq_base.outcomes[0].closed_weights == eq_pad.outcomes[0].closed_weights

        # 使用 1e9 + delta 检验锚点平移二阶矩与精确去偏置序列的方差一致性
        shifted = [1e9 + i * 1e-4 for i in range(1, 21)]
        exact_offsets = [v - 1e9 for v in shifted]
        offset_var_err = abs(self.chopper_sum.reduce_scalar_series(shifted).variance() - self.chopper_sum.reduce_scalar_series(exact_offsets).variance())

        first = self.align_batch("CKPT-FAULT", "BATCH-FLT-01", base, expected_revision=0)
        dup = self.align_batch("CKPT-FAULT", "BATCH-FLT-01", base)
        conflict_ok = lock_ok = ver_ok = False
        try:
            self.align_batch("CKPT-FAULT", "BATCH-FLT-01", base[:8])
        except IdempotencyConflictError:
            conflict_ok = True
        try:
            self.align_batch("CKPT-FAULT", "BATCH-FLT-02", base[:4], expected_revision=0)
        except OptimisticLockError:
            lock_ok = True
        try:
            self.coat_accum.accumulate_shard(self.coat_accum.init_state(self.norm.get_rule("sizing-v2.4")), self.chopper_sum.empty_stats("sizing-v3.0", "SH-V30"))
        except VersionLockError:
            ver_ok = True

        ret = self.retract_shard("CKPT-FAULT", "SH-CH-A2", first.snapshot.revision, "fault_replay_nozzle_retract")
        rem_eq = self.audit.verify_five_state_equivalence([s for s in base if s.shard_id != "SH-CH-A2"], slice_size=7)
        rollback_ok = ret.snapshot.canonical_xor_hex == rem_eq.outcomes[0].canonical_xor_hex and abs(ret.snapshot.coefficients.bias - rem_eq.outcomes[0].closed_bias) <= 1e-12

        # 船用重毡误判堵头保护：越过堵头压力阈值的船用毡仍按长尾工况保留
        marine_probe = RawMatSample(
            roll_id="RL-MAR-PROBE", chopper_head="CH-M1", oven_zone="OV-Z1", slot_seq=1, sample_ts_s=120.0,
            silane_solids_pct=10.5, belt_speed_mpm=9.6, atomizer_kpa=545.0, oven_air_c=193.0,
            binder_wt_pct=9.4, basis_gsm=720.0, belt_occupied=True, is_pad=False, sample_weight=1.0,
            grade_code="high_gsm_marine", shard_id="SH-MARINE",
        )
        m_masked, _ = self.sampling.ingest_and_mask([marine_probe])
        m_vecs, _ = self.norm.transform_records(m_masked, self.norm.default_version)
        m_res = self.oven_filter.evaluate_vector(m_vecs[0])
        marine_ok = m_res.status == "marine_longtail_preserved" and "nozzle_clog_spike" not in m_res.anomaly_flags

        # 多路缺测证据未齐的卷被系统裁定隔离，单路缺测仍可入账
        mm_probe = RawMatSample(
            roll_id="RL-MM", chopper_head="CH-M2", oven_zone="OV-Z1", slot_seq=1, sample_ts_s=121.0,
            silane_solids_pct=-999.0, belt_speed_mpm=-999.0, atomizer_kpa=267.0, oven_air_c=188.0,
            binder_wt_pct=4.3, basis_gsm=300.0, belt_occupied=True, is_pad=False, sample_weight=1.0,
            grade_code="standard_csm", shard_id="SH-EVINC",
        )
        sm_probe = RawMatSample(
            roll_id="RL-SM", chopper_head="CH-M2", oven_zone="OV-Z1", slot_seq=2, sample_ts_s=122.0,
            silane_solids_pct=-999.0, belt_speed_mpm=24.0, atomizer_kpa=267.0, oven_air_c=188.0,
            binder_wt_pct=4.3, basis_gsm=300.0, belt_occupied=True, is_pad=False, sample_weight=1.0,
            grade_code="standard_csm", shard_id="SH-EVINC",
        )
        e_masked, _ = self.sampling.ingest_and_mask([mm_probe, sm_probe])
        e_vecs, _ = self.norm.transform_records(e_masked, self.norm.default_version)
        e_flt, e_rep = self.oven_filter.filter_batch(e_vecs)
        evidence_ok = (not e_flt[0].is_included) and e_flt[1].is_included and e_rep.insufficient_evidence_count == 1

        # 故障过半机头持久化隔离：隔离后再次上报不入账，修订号不递增
        faulty = [
            RawMatSample(
                roll_id=f"RL-ISO-{i}", chopper_head="CH-Z9", oven_zone="OV-Z1", slot_seq=i + 1, sample_ts_s=130.0 + i,
                silane_solids_pct=6.4, belt_speed_mpm=24.0, atomizer_kpa=540.0 + i, oven_air_c=188.0,
                binder_wt_pct=4.3, basis_gsm=300.0, belt_occupied=True, is_pad=False, sample_weight=1.0,
                grade_code="standard_csm", shard_id="SH-ISO-9",
            )
            for i in range(4)
        ]
        iso_resp = self.align_batch("CKPT-ISO-FAULT", "B-ISO-1", faulty, self.norm.default_version)
        iso_rev = iso_resp.snapshot.revision
        isolation_ok = "SH-ISO-9" in iso_resp.to_dict()["auto_isolated_shards"]
        resend = self.align_batch("CKPT-ISO-FAULT", "B-ISO-2", faulty, self.norm.default_version)
        durable_ok = (
            "SH-ISO-9" in resend.to_dict()["durable_excluded_shards"]
            and resend.snapshot.revision == iso_rev
            and resend.snapshot.valid_samples == 0
        )

        checks = [eq_base.passed, eq_pad.passed, pad_ok, offset_var_err <= 1e-18, dup.receipt.was_duplicate,
                  conflict_ok, lock_ok, ver_ok, rollback_ok, marine_ok, evidence_ok, isolation_ok, durable_ok]
        return {
            "five_state_passed": eq_base.passed and eq_pad.passed,
            "padding_mask_invariant": pad_ok,
            "large_offset_variance_error": offset_var_err,
            "idempotent_replay_marked": dup.receipt.was_duplicate,
            "idempotency_conflict_blocked": conflict_ok,
            "optimistic_lock_blocked": lock_ok,
            "version_lock_blocked": ver_ok,
            "late_shard_rollback_exact": rollback_ok,
            "marine_mat_not_misclassified_as_clog": marine_ok,
            "multi_missing_evidence_excluded": evidence_ok,
            "fault_majority_head_auto_isolated": isolation_ok,
            "isolated_head_durably_excluded": durable_ok,
            "all_passed": all(checks),
        }
