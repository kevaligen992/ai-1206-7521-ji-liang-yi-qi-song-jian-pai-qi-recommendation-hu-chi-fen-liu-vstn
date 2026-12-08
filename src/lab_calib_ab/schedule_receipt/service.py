"""Alias module for :mod:`lab_calib_ab.dispatch_receipt.service`."""

from __future__ import annotations

from lab_calib_ab.dispatch_receipt.service import (
    IssuanceResult,
    ScheduleReceiptIssuer,
    ScheduleSlotPlanner,
    coerce_epoch,
    default_receipt_policy_path,
    epoch_to_utc_iso,
    load_receipt_policy,
)

DispatchReceiptService = ScheduleReceiptIssuer
ReceiptIssuerService = ScheduleReceiptIssuer

__all__ = [
    "IssuanceResult",
    "ScheduleReceiptIssuer",
    "ScheduleSlotPlanner",
    "DispatchReceiptService",
    "ReceiptIssuerService",
    "coerce_epoch",
    "default_receipt_policy_path",
    "epoch_to_utc_iso",
    "load_receipt_policy",
]
