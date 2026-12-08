"""Idempotent scheduling-recommendation receipts for the metrology dispatch interface.

The package issues one immutable, version-pinned 排期推荐回执 per work order,
deduplicates concurrent submits and retries against the hash-chained 分流台账,
validates trial schedules against the live breaker/registry state, and applies
the acceptance-deadline vs. still-available-trial collision matrix.
"""

from __future__ import annotations

from lab_calib_ab.dispatch_receipt.contracts import (
    DESTINATION_CONTROL,
    DESTINATION_RESCHEDULE,
    DESTINATION_TRIAL,
    OUTCOME_CONTROL_FALLBACK,
    OUTCOME_RESCHEDULED,
    OUTCOME_TRIAL_ISSUED,
    RECEIPT_EVENT_TYPE,
    RECEIPT_STATUS_ISSUED,
    AcceptanceDeadline,
    DispatchReceipt,
    ReceiptPolicy,
    SchedulePlan,
    outcome_to_destination,
    plan_kind_for_outcome,
)
from lab_calib_ab.dispatch_receipt.service import (
    IssuanceResult,
    ScheduleReceiptIssuer,
    ScheduleSlotPlanner,
    coerce_epoch,
    epoch_to_utc_iso,
    load_receipt_policy,
)

#: Descriptive aliases for callers that prefer the feature-domain naming.
DispatchReceiptIssuer = ScheduleReceiptIssuer
ReceiptService = ScheduleReceiptIssuer
ScheduleRecommendationReceipt = DispatchReceipt
ReceiptIssuer = ScheduleReceiptIssuer

__all__ = [
    "DESTINATION_CONTROL",
    "DESTINATION_RESCHEDULE",
    "DESTINATION_TRIAL",
    "OUTCOME_CONTROL_FALLBACK",
    "OUTCOME_RESCHEDULED",
    "OUTCOME_TRIAL_ISSUED",
    "RECEIPT_EVENT_TYPE",
    "RECEIPT_STATUS_ISSUED",
    "AcceptanceDeadline",
    "DispatchReceipt",
    "DispatchReceiptIssuer",
    "IssuanceResult",
    "ReceiptIssuer",
    "ReceiptPolicy",
    "ReceiptService",
    "SchedulePlan",
    "ScheduleRecommendationReceipt",
    "ScheduleReceiptIssuer",
    "ScheduleSlotPlanner",
    "coerce_epoch",
    "epoch_to_utc_iso",
    "load_receipt_policy",
    "outcome_to_destination",
    "plan_kind_for_outcome",
]
