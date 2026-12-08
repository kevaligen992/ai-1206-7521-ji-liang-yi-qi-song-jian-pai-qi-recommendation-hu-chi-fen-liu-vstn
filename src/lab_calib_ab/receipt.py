"""Convenience alias module for the dispatch scheduling-receipt subsystem.

The canonical implementation lives in :mod:`lab_calib_ab.dispatch_receipt`;
this module re-exports its public surface so callers can import either name.
"""

from __future__ import annotations

from lab_calib_ab.dispatch_receipt import (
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
    DispatchReceiptIssuer,
    IssuanceResult,
    ReceiptIssuer,
    ReceiptPolicy,
    ReceiptService,
    SchedulePlan,
    ScheduleRecommendationReceipt,
    ScheduleReceiptIssuer,
    ScheduleSlotPlanner,
    coerce_epoch,
    epoch_to_utc_iso,
    load_receipt_policy,
    outcome_to_destination,
    plan_kind_for_outcome,
)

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
