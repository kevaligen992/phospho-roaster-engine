"""Contracts for fluidized-bed dust-surge attenuation and outlier quarantine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class OutlierFencePolicy:
    """Revision-tagged thresholds governing dust-surge attenuation and bed quarantine."""

    rule_epoch: int
    revision_token: str
    dust_warn_mg_nm3: float = 350.0
    dust_quarantine_mg_nm3: float = 950.0
    temp_excursion_c: float = 45.0
    conversion_drop_limit: float = 0.12
    min_attenuation: float = 0.15
    score_temperature: float = 1.0


@dataclass(frozen=True)
class BedFenceDecision:
    """Per-bed attenuation or quarantine decision emitted by the outlier arbiter."""

    bed_id: str
    rule_epoch: int
    revision_token: str
    raw_anomaly_score: float
    normalized_risk_prob: float
    attenuation: float
    quarantined: bool
    severity: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "bed_id": self.bed_id,
            "rule_epoch": self.rule_epoch,
            "revision_token": self.revision_token,
            "raw_anomaly_score": round(self.raw_anomaly_score, 6),
            "normalized_risk_prob": round(self.normalized_risk_prob, 9),
            "attenuation": round(self.attenuation, 6),
            "quarantined": self.quarantined,
            "severity": self.severity,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class FenceEvaluationReport:
    """Complete outlier arbitration result across all beds in a calcination batch."""

    rule_epoch: int
    revision_token: str
    decisions: dict[str, BedFenceDecision]
    attenuation_map: dict[str, float]
    quarantined_beds: tuple[str, ...]
    log_partition_value: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_epoch": self.rule_epoch,
            "revision_token": self.revision_token,
            "quarantined_beds": list(self.quarantined_beds),
            "attenuation_map": {k: round(v, 6) for k, v in sorted(self.attenuation_map.items())},
            "log_partition_value": round(self.log_partition_value, 9),
            "decisions": {k: v.to_dict() for k, v in sorted(self.decisions.items())},
        }
