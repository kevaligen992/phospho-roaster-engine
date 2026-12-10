"""Offset-safe centered feature standardization and spike-safe weighting."""

from .contracts import (
    AlignedFeatureRow,
    FeatureMomentStats,
    ScalingSummary,
    SpikeWeightReport,
)
from .service import SulfurScaleAlignService

__all__ = [
    "AlignedFeatureRow",
    "FeatureMomentStats",
    "ScalingSummary",
    "SpikeWeightReport",
    "SulfurScaleAlignService",
]
