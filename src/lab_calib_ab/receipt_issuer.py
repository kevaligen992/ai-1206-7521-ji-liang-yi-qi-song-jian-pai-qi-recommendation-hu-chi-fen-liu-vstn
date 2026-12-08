"""Top-level alias module for the receipt issuer service."""

from __future__ import annotations

from lab_calib_ab.dispatch_receipt import (  # noqa: F401
    DispatchReceipt,
    DispatchReceiptIssuer,
    IssuanceResult,
    ReceiptIssuer,
    ReceiptPolicy,
    ReceiptService,
    SchedulePlan,
    ScheduleReceiptIssuer,
    ScheduleSlotPlanner,
    load_receipt_policy,
)

DispatchReceiptService = ScheduleReceiptIssuer

__all__ = [
    "DispatchReceipt",
    "DispatchReceiptIssuer",
    "DispatchReceiptService",
    "IssuanceResult",
    "ReceiptIssuer",
    "ReceiptPolicy",
    "ReceiptService",
    "SchedulePlan",
    "ScheduleReceiptIssuer",
    "ScheduleSlotPlanner",
    "load_receipt_policy",
]
