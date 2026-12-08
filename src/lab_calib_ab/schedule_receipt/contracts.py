"""Alias module for :mod:`lab_calib_ab.dispatch_receipt.contracts`."""

from __future__ import annotations

from lab_calib_ab.dispatch_receipt.contracts import (  # noqa: F401
    DESTINATION_CONTROL,
    DESTINATION_RESCHEDULE,
    DESTINATION_TRIAL,
    OUTCOME_CONTROL_FALLBACK,
    OUTCOME_RESCHEDULED,
    OUTCOME_TRIAL_ISSUED,
    PLAN_KIND_REGULAR,
    PLAN_KIND_RESCHEDULE,
    PLAN_KIND_TRIAL,
    RECEIPT_EVENT_TYPE,
    RECEIPT_STATUS_ISSUED,
    URGENT_TIERS,
    URGENCY_TIERS,
    AcceptanceDeadline,
    DispatchReceipt,
    ReceiptPolicy,
    SchedulePlan,
    outcome_to_destination,
    plan_kind_for_outcome,
)
