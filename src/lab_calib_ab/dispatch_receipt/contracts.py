"""Contracts for the idempotent scheduling-recommendation receipt issued at dispatch.

The receipt is an immutable, version-pinned commitment: once issued it carries the
exact experiment version / config_hash / schedule plan that the order was routed
under, and later experiment switches never rewrite it or its ledger attribution.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

RECEIPT_EVENT_TYPE = "DISPATCH_RECEIPT"

RECEIPT_STATUS_ISSUED = "ISSUED"

#: The order is admitted to a still-valid trial experiment schedule.
OUTCOME_TRIAL_ISSUED = "TRIAL_ISSUED"
#: No usable trial schedule remains (breaker trip / rule invalidation / window / bucket);
#: the order is routed to the control (regular) arm at the current version.
OUTCOME_CONTROL_FALLBACK = "CONTROL_FALLBACK"
#: An urgent order passed its acceptance deadline; it is moved to a later regular slot.
OUTCOME_RESCHEDULED = "RESCHEDULED"

#: Destination vocabulary mirrored on the persisted receipt row.
DESTINATION_TRIAL = "TRIAL_EXPERIMENT"
DESTINATION_CONTROL = "CONTROL_BASELINE"
DESTINATION_RESCHEDULE = "RESCHEDULED_REGULAR"

PLAN_KIND_TRIAL = "TRIAL"
PLAN_KIND_REGULAR = "REGULAR"
PLAN_KIND_RESCHEDULE = "RESCHEDULE"

URGENCY_TIERS: tuple[str, ...] = ("NORMAL", "EXPEDITED", "EMERGENCY")
URGENT_TIERS: tuple[str, ...] = ("EXPEDITED", "EMERGENCY")

#: Default acceptance-time limits (接单时限) measured from requested_at, in seconds.
DEFAULT_ACCEPTANCE_SLA_SECONDS: dict[str, int] = {
    "NORMAL": 48 * 3600,
    "EXPEDITED": 3600,
    "EMERGENCY": 900,
}


def outcome_to_destination(outcome: str) -> str:
    return {
        OUTCOME_TRIAL_ISSUED: DESTINATION_TRIAL,
        OUTCOME_CONTROL_FALLBACK: DESTINATION_CONTROL,
        OUTCOME_RESCHEDULED: DESTINATION_RESCHEDULE,
    }.get(outcome, DESTINATION_CONTROL)


def plan_kind_for_outcome(outcome: str) -> str:
    return {
        OUTCOME_TRIAL_ISSUED: PLAN_KIND_TRIAL,
        OUTCOME_CONTROL_FALLBACK: PLAN_KIND_REGULAR,
        OUTCOME_RESCHEDULED: PLAN_KIND_RESCHEDULE,
    }.get(outcome, PLAN_KIND_REGULAR)


@dataclass(frozen=True, slots=True)
class ReceiptPolicy:
    """Deadline SLA and slot-grid policy for receipt issuance collision decisions."""

    acceptance_sla_seconds: dict[str, int] = field(
        default_factory=lambda: dict(DEFAULT_ACCEPTANCE_SLA_SECONDS)
    )
    reschedule_lead_seconds: int = 3600
    regular_slot_lead_seconds: int = 900
    slot_duration_seconds: int = 1800
    slot_grid_seconds: int = 1800
    regular_arm: str = "control_baseline"
    baseline_exp_code: str = "BASELINE_ONLY"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ReceiptPolicy":
        if not isinstance(raw, dict):
            raise ValueError("receipt policy must be a JSON object")
        sla = dict(DEFAULT_ACCEPTANCE_SLA_SECONDS)
        raw_sla = raw.get("acceptance_sla_seconds")
        if isinstance(raw_sla, dict):
            for tier, seconds in raw_sla.items():
                sla[str(tier).upper()] = int(seconds)
        for tier, seconds in sla.items():
            if seconds < 0:
                raise ValueError(f"acceptance SLA for {tier} must be >= 0")
        grid = int(raw.get("slot_grid_seconds", 1800))
        duration = int(raw.get("slot_duration_seconds", 1800))
        if grid <= 0 or duration <= 0:
            raise ValueError("slot grid and duration must be positive")
        return cls(
            acceptance_sla_seconds=sla,
            reschedule_lead_seconds=int(raw.get("reschedule_lead_seconds", 3600)),
            regular_slot_lead_seconds=int(raw.get("regular_slot_lead_seconds", 900)),
            slot_duration_seconds=duration,
            slot_grid_seconds=grid,
            regular_arm=str(raw.get("regular_arm", "control_baseline")),
            baseline_exp_code=str(raw.get("baseline_exp_code", "BASELINE_ONLY")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "acceptance_sla_seconds": dict(self.acceptance_sla_seconds),
            "reschedule_lead_seconds": self.reschedule_lead_seconds,
            "regular_slot_lead_seconds": self.regular_slot_lead_seconds,
            "slot_duration_seconds": self.slot_duration_seconds,
            "slot_grid_seconds": self.slot_grid_seconds,
            "regular_arm": self.regular_arm,
            "baseline_exp_code": self.baseline_exp_code,
        }


@dataclass(frozen=True, slots=True)
class AcceptanceDeadline:
    """Resolved acceptance deadline for one order and whether dispatch is past it."""

    deadline_epoch: int | None
    source: str
    sla_seconds: int | None
    expired: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "accept_deadline_epoch": self.deadline_epoch,
            "accept_deadline_at": _epoch_iso(self.deadline_epoch) if self.deadline_epoch is not None else None,
            "source": self.source,
            "sla_seconds": self.sla_seconds,
            "deadline_expired": self.expired,
        }


def _epoch_iso(epoch: int) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True, slots=True)
class SchedulePlan:
    """Immutable recommended schedule embedded in a receipt (the pinned fulfillment plan)."""

    plan_kind: str
    recommended_slot_utc: str
    recommended_slot_epoch: int
    slot_duration_seconds: int
    treatment_arm: str
    exp_code: str | None = None
    experiment_version: int | None = None
    config_hash: str | None = None
    mutex_domain: str | None = None
    layer_id: str | None = None
    flight_window_start_utc: str | None = None
    flight_window_end_utc: str | None = None
    bucket: int | None = None
    bucket_range: tuple[int, int] | None = None
    reason_codes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_kind": self.plan_kind,
            "recommended_slot_utc": self.recommended_slot_utc,
            "recommended_slot_epoch": self.recommended_slot_epoch,
            "slot_duration_seconds": self.slot_duration_seconds,
            "treatment_arm": self.treatment_arm,
            "exp_code": self.exp_code,
            "experiment_version": self.experiment_version,
            "config_hash": self.config_hash,
            "mutex_domain": self.mutex_domain,
            "layer_id": self.layer_id,
            "flight_window_start_utc": self.flight_window_start_utc,
            "flight_window_end_utc": self.flight_window_end_utc,
            "bucket": self.bucket,
            "bucket_range": list(self.bucket_range) if self.bucket_range is not None else None,
            "reason_codes": list(self.reason_codes),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SchedulePlan":
        raw_range = data.get("bucket_range")
        bucket_range = tuple(int(v) for v in raw_range) if isinstance(raw_range, (list, tuple)) else None
        return cls(
            plan_kind=str(data["plan_kind"]),
            recommended_slot_utc=str(data["recommended_slot_utc"]),
            recommended_slot_epoch=int(data["recommended_slot_epoch"]),
            slot_duration_seconds=int(data.get("slot_duration_seconds", 1800)),
            treatment_arm=str(data["treatment_arm"]),
            exp_code=None if data.get("exp_code") is None else str(data["exp_code"]),
            experiment_version=None if data.get("experiment_version") is None else int(data["experiment_version"]),
            config_hash=None if data.get("config_hash") is None else str(data["config_hash"]),
            mutex_domain=None if data.get("mutex_domain") is None else str(data["mutex_domain"]),
            layer_id=None if data.get("layer_id") is None else str(data["layer_id"]),
            flight_window_start_utc=(
                None if data.get("flight_window_start_utc") is None else str(data["flight_window_start_utc"])
            ),
            flight_window_end_utc=(
                None if data.get("flight_window_end_utc") is None else str(data["flight_window_end_utc"])
            ),
            bucket=None if data.get("bucket") is None else int(data["bucket"]),
            bucket_range=bucket_range,
            reason_codes=tuple(str(code) for code in data.get("reason_codes", ())),
        )


@dataclass(frozen=True, slots=True)
class DispatchReceipt:
    """The persisted, immutable scheduling recommendation receipt for one work order."""

    receipt_id: str
    order_id: str
    idempotency_key: str | None
    receipt_status: str
    outcome: str
    destination: str
    exp_code: str
    assigned_arm: str
    experiment_version: int | None
    config_hash: str
    plan: SchedulePlan
    decision: dict[str, Any]
    ledger_seq_id: int
    ledger_digest: str
    request_epoch: int
    dispatch_epoch: int
    accept_deadline_epoch: int | None
    deadline_expired: bool
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "receipt_status": self.receipt_status,
            "outcome": self.outcome,
            "destination": self.destination,
            "exp_code": self.exp_code,
            "assigned_arm": self.assigned_arm,
            "experiment_version": self.experiment_version,
            "config_hash": self.config_hash,
            "plan": self.plan.to_dict(),
            "decision": self.decision,
            "ledger_seq_id": self.ledger_seq_id,
            "ledger_digest": self.ledger_digest,
            "request_epoch": self.request_epoch,
            "dispatch_epoch": self.dispatch_epoch,
            "dispatch_at": _epoch_iso(self.dispatch_epoch),
            "accept_deadline_epoch": self.accept_deadline_epoch,
            "deadline_expired": self.deadline_expired,
            "created_at": self.created_at,
        }

    @classmethod
    def from_row(cls, row: Any) -> "DispatchReceipt":
        return cls(
            receipt_id=str(row["receipt_id"]),
            order_id=str(row["order_id"]),
            idempotency_key=None if row["idempotency_key"] is None else str(row["idempotency_key"]),
            receipt_status=str(row["receipt_status"]),
            outcome=str(row["outcome"]),
            destination=str(row["destination"]),
            exp_code=str(row["exp_code"]),
            assigned_arm=str(row["assigned_arm"]),
            experiment_version=None if row["experiment_version"] is None else int(row["experiment_version"]),
            config_hash=str(row["config_hash"]),
            plan=SchedulePlan.from_dict(json.loads(row["plan_json"])),
            decision=json.loads(row["decision_json"]),
            ledger_seq_id=int(row["ledger_seq_id"]),
            ledger_digest=str(row["ledger_digest"]),
            request_epoch=int(row["request_epoch"]),
            dispatch_epoch=int(row["dispatch_epoch"]),
            accept_deadline_epoch=(
                None if row["accept_deadline_epoch"] is None else int(row["accept_deadline_epoch"])
            ),
            deadline_expired=bool(int(row["deadline_expired"])),
            created_at=str(row["created_at"]),
        )
