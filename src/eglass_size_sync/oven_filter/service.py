from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Sequence

from eglass_size_sync.binder_norm.contracts import NormalizedMatVector

from .contracts import DryerBoundsPolicy, FilteredMatVector, OvenFilterReport


class OvenFilterService:
    """喷嘴堵头、烘道热电偶温漂离群隔离降权与高克重船用毡长尾工况保留服务。"""

    def __init__(self, policy: DryerBoundsPolicy | None = None) -> None:
        self._policy = policy or DryerBoundsPolicy()

    @classmethod
    def from_bounds_file(cls, bounds_path: str | Path) -> OvenFilterService:
        return cls(policy=DryerBoundsPolicy.from_dict(json.loads(Path(bounds_path).read_text(encoding="utf-8"))))

    @property
    def policy(self) -> DryerBoundsPolicy:
        return self._policy

    def is_marine_heavy_regime(self, vec: NormalizedMatVector) -> bool:
        if not vec.is_valid:
            return False
        if vec.basis_gsm < self._policy.marine_min_basis_gsm and vec.grade_code != "high_gsm_marine":
            return False
        belt_speed = vec.raw_values[1]
        speed_ok = vec.missing_flags[1] == 1 or (self._policy.belt_speed_bounds[0] <= belt_speed <= self._policy.marine_max_belt_speed_mpm)
        binder_ok = self._policy.binder_wt_bounds[0] <= vec.target_binder <= self._policy.marine_max_binder_wt_pct
        return speed_ok and binder_ok

    def _check_physical_bounds(self, vec: NormalizedMatVector) -> list[str]:
        breaches: list[str] = []
        bounds_list = (
            ("silane_solids_pct", self._policy.silane_solids_bounds),
            ("belt_speed_mpm", self._policy.belt_speed_bounds),
            ("atomizer_kpa", self._policy.atomizer_kpa_bounds),
            ("oven_air_c", self._policy.oven_air_c_bounds),
        )
        for idx, (fname, (low, high)) in enumerate(bounds_list):
            if vec.missing_flags[idx] == 0:
                val = vec.raw_values[idx]
                if not math.isfinite(val) or not (low <= val <= high):
                    breaches.append(f"bounds:{fname}")
        b_low, b_high = self._policy.binder_wt_bounds
        if not math.isfinite(vec.target_binder) or not (b_low <= vec.target_binder <= b_high):
            breaches.append("bounds:binder_wt_pct")
        return breaches

    def _detect_equipment_faults(self, vec: NormalizedMatVector, marine_regime: bool) -> list[str]:
        faults: list[str] = []
        # 高克重船用毡属于正常长尾工况：高雾化压力/高烘温是其工艺包络的一部分，
        # 不能按堵头/温漂处理，仅对非船用毡样本执行设备故障阈值裁决。
        if not marine_regime:
            if vec.missing_flags[2] == 0 and vec.raw_values[2] >= self._policy.clog_pressure_jump_kpa:
                faults.append("nozzle_clog_spike")
            if vec.missing_flags[3] == 0 and vec.raw_values[3] >= self._policy.thermocouple_drift_c:
                faults.append("oven_thermocouple_drift")
        if any("extreme" in tag for tag in vec.scale_tags):
            faults.append("extreme_telemetry_scale")
        return faults

    def _is_evidence_insufficient(self, vec: NormalizedMatVector) -> bool:
        # 多路缺测（缺测通道数超过策略允许上限）的卷证据未齐，不能进入校准入账
        return sum(vec.missing_flags) > self._policy.multi_missing_channel_limit

    def evaluate_vector(self, vec: NormalizedMatVector) -> FilteredMatVector:
        if not vec.is_valid or vec.effective_weight <= 0.0:
            return FilteredMatVector(vec, 0.0, "masked", ("masked_input",))
        breaches = self._check_physical_bounds(vec)
        if breaches:
            return FilteredMatVector(vec, 0.0, "isolated_bounds_breach", tuple(breaches))
        if self._is_evidence_insufficient(vec):
            return FilteredMatVector(vec, 0.0, "isolated_insufficient_evidence", ("evidence_incomplete_multi_missing",))
        marine_regime = self.is_marine_heavy_regime(vec)
        faults = self._detect_equipment_faults(vec, marine_regime)
        if faults:
            return FilteredMatVector(vec, round(vec.effective_weight * self._policy.downweight_factor, 9), "downweighted_anomaly", tuple(faults))

        max_abs_z = max(abs(z) for z in vec.features)
        if max_abs_z > self._policy.outlier_z_threshold:
            if marine_regime:
                w = round(vec.effective_weight * max(self._policy.marine_min_weight_preserve, 0.95), 9)
                return FilteredMatVector(vec, w, "marine_longtail_preserved", ("marine_heavy_mat_preserved",))
            return FilteredMatVector(vec, round(vec.effective_weight * self._policy.downweight_factor, 9), "downweighted_anomaly", ("statistical_outlier_z",))
        if marine_regime:
            return FilteredMatVector(vec, vec.effective_weight, "marine_longtail_preserved", ("marine_heavy_mat_nominal",))
        return FilteredMatVector(vec, vec.effective_weight, "accepted", ())

    def filter_batch(
        self,
        vectors: Sequence[NormalizedMatVector],
        shard_flag_ratio: float = 0.5,
    ) -> tuple[list[FilteredMatVector], OvenFilterReport]:
        filtered: list[FilteredMatVector] = []
        counts = {
            "accepted": 0, "marine_longtail_preserved": 0, "downweighted_anomaly": 0,
            "isolated_bounds_breach": 0, "masked": 0, "isolated_insufficient_evidence": 0,
        }
        shard_totals: dict[str, int] = {}
        shard_faults: dict[str, int] = {}

        for vec in vectors:
            item = self.evaluate_vector(vec)
            filtered.append(item)
            counts[item.status] += 1
            if item.status != "masked":
                sid = vec.shard_id
                shard_totals[sid] = shard_totals.get(sid, 0) + 1
                if item.status in ("downweighted_anomaly", "isolated_bounds_breach", "isolated_insufficient_evidence"):
                    shard_faults[sid] = shard_faults.get(sid, 0) + 1

        flagged = tuple(sorted(sid for sid, tot in shard_totals.items() if tot > 0 and (shard_faults.get(sid, 0) / tot) >= shard_flag_ratio))
        report = OvenFilterReport(
            len(filtered),
            counts["accepted"],
            counts["marine_longtail_preserved"],
            counts["downweighted_anomaly"],
            counts["isolated_bounds_breach"],
            counts["masked"],
            flagged,
            insufficient_evidence_count=counts["isolated_insufficient_evidence"],
            auto_isolated_shards=flagged,
        )
        return filtered, report
