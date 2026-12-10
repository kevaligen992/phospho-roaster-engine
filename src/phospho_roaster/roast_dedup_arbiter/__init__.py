"""Cross-batch measurement-point dedup adjudication and audit-slip (核查单) emission."""

from .contracts import (
    AUDIT_SCHEMA_VERSION,
    POINT_DUPLICATE_EXACT,
    POINT_NOVEL,
    POINT_VALUE_CONFLICT,
    STRATEGY_BATCH_KEY_ONLY,
    STRATEGY_FULL_HISTORY,
    VALID_STRATEGIES,
    VERDICT_CONTENT_CONFLICT,
    VERDICT_FRESH_COMMIT,
    VERDICT_IDEMPOTENT_REPLAY,
    BatchFingerprint,
    DedupAuditReport,
    DedupPlan,
    PointDisposition,
)
from .service import RoastDedupArbiterService

__all__ = [
    "AUDIT_SCHEMA_VERSION",
    "BatchFingerprint",
    "DedupAuditReport",
    "DedupPlan",
    "POINT_DUPLICATE_EXACT",
    "POINT_NOVEL",
    "POINT_VALUE_CONFLICT",
    "PointDisposition",
    "RoastDedupArbiterService",
    "STRATEGY_BATCH_KEY_ONLY",
    "STRATEGY_FULL_HISTORY",
    "VALID_STRATEGIES",
    "VERDICT_CONTENT_CONFLICT",
    "VERDICT_FRESH_COMMIT",
    "VERDICT_IDEMPOTENT_REPLAY",
]
