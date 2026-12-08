"""Idempotent scheduling-recommendation receipt issuer.

Decision model (换版撞上派单 / version-switch collision at dispatch):

1. Resolve the business dispatch clock and the order's acceptance deadline
   (explicit ``accept_deadline_at`` payload/argument, otherwise
   ``requested_at + urgency SLA``).
2. Inside one ``BEGIN IMMEDIATE`` SQLite transaction, re-read the CURRENT
   registry and re-run scope routing, mutex arbitration and the breaker gate at
   the dispatch instant. Only experiments that are ``ACTIVE``, inside their
   half-open flight window and bucket-matching count as *still-available trial
   schedules*.
3. Choose the destination by combining the deadline with trial availability:

   - deadline already passed for the urgent order  -> ``RESCHEDULED`` (改约 to a
     future regular slot; the acceptance SLA is a hard commitment);
   - deadline respected and a usable trial exists -> ``TRIAL_ISSUED`` (pin that
     exact experiment version/config_hash/plan, preserving experiment sample);
   - no usable trial (breaker trip / rule update invalidation / window or bucket
     drift) -> ``CONTROL_FALLBACK`` (regular control arm; the stale trial is
     never issued).

The receipt row and its SHA-256 ledger chain entry commit in the same
transaction, and ``calib_dispatch_receipts.order_id`` is UNIQUE, so concurrent
submissions and disconnected retries collapse to the original receipt and a
single 分流台账 record. Already-issued receipts are never mutated: later
registry switches leave the pinned plan and the original config_hash attribution
intact.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from lab_calib_ab.calib_exp_registry.contracts import (
    ExperimentRecord,
    RegistrySnapshot,
    TransitionRequest,
    TransitionReceipt,
)
from lab_calib_ab.calib_exp_registry.service import CalibrationExperimentRegistry
from lab_calib_ab.calib_wal_db import LabWalStorage, VersionConflictError
from lab_calib_ab.cert_mutex_matrix.contracts import ArbitrationMatrixResult
from lab_calib_ab.cert_mutex_matrix.service import CertMutexMatrixArbitrator
from lab_calib_ab.metro_ab_ledger.contracts import LedgerRecord
from lab_calib_ab.metro_ab_ledger.service import MetrologyAbLedger
from lab_calib_ab.metro_req_router.contracts import IntakeOrder, normalize_utc_epoch
from lab_calib_ab.metro_req_router.service import MetrologyRequestRouter
from lab_calib_ab.retest_breaker_gate.contracts import BreakerVerdict, BreakerSignalInput
from lab_calib_ab.retest_breaker_gate.service import RetestBreakerGate

from .contracts import (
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
    AcceptanceDeadline,
    DispatchReceipt,
    ReceiptPolicy,
    SchedulePlan,
    outcome_to_destination,
    plan_kind_for_outcome,
)

_ISO_EPOCH_KEYS = ("now_epoch", "now", "dispatch_at", "dispatched_at", "issued_at")
_DEADLINE_KEYS = (
    "accept_deadline_epoch",
    "accept_deadline_at",
    "deadline_epoch",
    "deadline_at",
    "accept_deadline",
    "deadline",
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_to_utc_iso(epoch: int) -> str:
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def coerce_epoch(value: Any) -> int:
    """Coerce an epoch-seconds int/float or ISO-8601 string to integer UTC seconds."""
    if isinstance(value, bool):
        raise ValueError("timestamp must be an integer epoch or ISO-8601 string")
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        raise ValueError("empty timestamp value")
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    return normalize_utc_epoch(text)


def default_receipt_policy_path() -> Path:
    # service.py lives at <repo>/src/lab_calib_ab/dispatch_receipt/service.py
    return Path(__file__).resolve().parents[3] / "configs" / "dispatch_receipt_policy.json"


def load_receipt_policy(path: str | Path | None = None) -> ReceiptPolicy:
    """Load receipt deadline/slot policy from JSON, falling back to built-in defaults."""
    target = Path(path) if path is not None else default_receipt_policy_path()
    if target.is_file():
        return ReceiptPolicy.from_dict(json.loads(target.read_text(encoding="utf-8")))
    return ReceiptPolicy()


class ScheduleSlotPlanner:
    """Deterministically place the recommended calibration slot on a time grid."""

    def __init__(self, policy: ReceiptPolicy) -> None:
        self.policy = policy

    @staticmethod
    def _ceil_grid(epoch: int, grid: int) -> int:
        grid = max(1, int(grid))
        return ((int(epoch) + grid - 1) // grid) * grid

    def trial_plan(
        self,
        record: ExperimentRecord,
        dispatch_epoch: int,
        bucket: int,
        config_hash: str,
        reasons: Sequence[str] = (),
    ) -> SchedulePlan:
        start_ep = normalize_utc_epoch(record.start_utc)
        end_ep = normalize_utc_epoch(record.end_utc)
        grid = max(1, self.policy.slot_grid_seconds)
        duration = max(1, self.policy.slot_duration_seconds)
        first = self._ceil_grid(max(dispatch_epoch, start_ep), grid)
        last_slot_start = end_ep - duration
        if first <= last_slot_start:
            grid_slots = (last_slot_start - first) // grid + 1
            slot_epoch = first + (int(bucket) % max(1, grid_slots)) * grid
        else:
            # Flight window too tight around dispatch; anchor at its start grid.
            slot_epoch = self._ceil_grid(start_ep, grid)
        return SchedulePlan(
            plan_kind=PLAN_KIND_TRIAL,
            recommended_slot_utc=epoch_to_utc_iso(slot_epoch),
            recommended_slot_epoch=slot_epoch,
            slot_duration_seconds=duration,
            treatment_arm=record.treatment_arm,
            exp_code=record.exp_code,
            experiment_version=record.version,
            config_hash=config_hash,
            mutex_domain=record.mutex_domain,
            layer_id=record.layer_id,
            flight_window_start_utc=record.start_utc,
            flight_window_end_utc=record.end_utc,
            bucket=int(bucket),
            bucket_range=(record.bucket_low, record.bucket_high),
            reason_codes=tuple(reasons),
        )

    def regular_plan(
        self,
        dispatch_epoch: int,
        config_hash: str,
        reasons: Sequence[str] = (),
        *,
        lead_seconds: int | None = None,
    ) -> SchedulePlan:
        lead = self.policy.regular_slot_lead_seconds if lead_seconds is None else int(lead_seconds)
        slot_epoch = self._ceil_grid(dispatch_epoch + max(0, lead), self.policy.slot_grid_seconds)
        return SchedulePlan(
            plan_kind=PLAN_KIND_REGULAR,
            recommended_slot_utc=epoch_to_utc_iso(slot_epoch),
            recommended_slot_epoch=slot_epoch,
            slot_duration_seconds=max(1, self.policy.slot_duration_seconds),
            treatment_arm=self.policy.regular_arm,
            config_hash=config_hash,
            reason_codes=tuple(reasons),
        )

    def reschedule_plan(
        self,
        dispatch_epoch: int,
        config_hash: str,
        reasons: Sequence[str] = (),
    ) -> SchedulePlan:
        slot_epoch = self._ceil_grid(
            dispatch_epoch + max(0, self.policy.reschedule_lead_seconds),
            self.policy.slot_grid_seconds,
        )
        return SchedulePlan(
            plan_kind=PLAN_KIND_RESCHEDULE,
            recommended_slot_utc=epoch_to_utc_iso(slot_epoch),
            recommended_slot_epoch=slot_epoch,
            slot_duration_seconds=max(1, self.policy.slot_duration_seconds),
            treatment_arm=self.policy.regular_arm,
            config_hash=config_hash,
            reason_codes=tuple(reasons),
        )


@dataclass(slots=True)
class IssuanceResult:
    """Outcome of an idempotent receipt issuance (fresh or replayed)."""

    receipt: DispatchReceipt
    replayed: bool
    ledger_record: LedgerRecord | None = None
    routing: Any = None
    arbitration: ArbitrationMatrixResult | None = None
    breaker: BreakerVerdict | None = None
    registry_trip_receipt: TransitionReceipt | None = None

    def to_dict(self) -> dict[str, Any]:
        receipt_dict = self.receipt.to_dict()
        decision = self.receipt.decision if isinstance(self.receipt.decision, dict) else {}
        routing = self.routing.to_dict() if self.routing is not None else decision.get("routing")
        arbitration = (
            self.arbitration.to_dict() if self.arbitration is not None else decision.get("arbitration")
        )
        breaker = self.breaker.to_dict() if self.breaker is not None else decision.get("breaker")
        return {
            "order_id": self.receipt.order_id,
            "receipt_id": self.receipt.receipt_id,
            "replayed": self.replayed,
            "receipt_status": self.receipt.receipt_status,
            "outcome": self.receipt.outcome,
            "destination": self.receipt.destination,
            "active_arm": self.receipt.assigned_arm,
            "config_hash": self.receipt.config_hash,
            "receipt": receipt_dict,
            "routing": routing,
            "arbitration": arbitration,
            "breaker": breaker,
            "ledger_entry": (
                self.ledger_record.to_dict() if self.ledger_record is not None else None
            ),
            "registry_trip_receipt": (
                self.registry_trip_receipt.to_dict()
                if self.registry_trip_receipt is not None
                else None
            ),
        }


class ScheduleReceiptIssuer:
    """Issues one immutable scheduling recommendation receipt per work order exactly once."""

    def __init__(
        self,
        storage: LabWalStorage,
        router: MetrologyRequestRouter | None = None,
        arbitrator: CertMutexMatrixArbitrator | None = None,
        breaker: RetestBreakerGate | None = None,
        ledger: MetrologyAbLedger | None = None,
        registry: CalibrationExperimentRegistry | None = None,
        policy: ReceiptPolicy | dict[str, Any] | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.storage = storage
        if policy is None:
            self.policy = ReceiptPolicy()
        elif isinstance(policy, ReceiptPolicy):
            self.policy = policy
        else:
            self.policy = ReceiptPolicy.from_dict(policy)
        self.router = router or MetrologyRequestRouter()
        self.arbitrator = arbitrator or CertMutexMatrixArbitrator()
        self.breaker = breaker or RetestBreakerGate()
        self.ledger = ledger or MetrologyAbLedger(storage=storage)
        self.registry = registry or CalibrationExperimentRegistry(
            storage=storage,
            mutex_arbitrator=self.arbitrator,
            breaker_gate=self.breaker,
            ledger=self.ledger,
        )
        self.planner = ScheduleSlotPlanner(self.policy)
        self._clock = clock

    # ------------------------------------------------------------------ time/key

    def receipt_id_for(self, order_id: str) -> str:
        digest = hashlib.sha256(f"dispatch-receipt|{order_id}".encode("utf-8")).hexdigest()[:20]
        return f"RCP-{digest}"

    def _resolve_dispatch_epoch(self, now: Any, now_epoch: int | None, payload: dict[str, Any]) -> int:
        if now_epoch is not None:
            return coerce_epoch(now_epoch)
        if now is not None:
            return coerce_epoch(now)
        for key in _ISO_EPOCH_KEYS:
            if key in payload and payload[key] is not None:
                return coerce_epoch(payload[key])
        if self._clock is not None:
            return int(self._clock())
        return int(time.time())

    def _resolve_deadline(
        self,
        order: IntakeOrder,
        accept_deadline_at: Any,
        payload: dict[str, Any],
        dispatch_epoch: int,
    ) -> AcceptanceDeadline:
        explicit = accept_deadline_at
        source_key = "argument"
        if explicit is None:
            for key in _DEADLINE_KEYS:
                if key in payload and payload[key] is not None:
                    explicit = payload[key]
                    source_key = key
                    break
        if explicit is not None:
            deadline_epoch = coerce_epoch(explicit)
            return AcceptanceDeadline(
                deadline_epoch=deadline_epoch,
                source=f"explicit:{source_key}",
                sla_seconds=None,
                expired=dispatch_epoch > deadline_epoch,
            )
        sla = self.policy.acceptance_sla_seconds.get(order.urgency_tier)
        if sla is not None:
            requested_epoch = normalize_utc_epoch(order.requested_at)
            deadline_epoch = requested_epoch + int(sla)
            return AcceptanceDeadline(
                deadline_epoch=deadline_epoch,
                source=f"sla:{order.urgency_tier}",
                sla_seconds=int(sla),
                expired=dispatch_epoch > deadline_epoch,
            )
        return AcceptanceDeadline(None, "none", None, False)

    # ------------------------------------------------------------- persistence

    def _snapshot_from_conn(self, conn: sqlite3.Connection) -> RegistrySnapshot:
        meta = conn.execute(
            "SELECT meta_val, version FROM calib_registry_meta WHERE meta_key = 'config_hash';"
        ).fetchone()
        config_hash = str(meta["meta_val"]) if meta is not None else "bootstrap-v1"
        meta_version = int(meta["version"]) if meta is not None else 0
        rows = conn.execute("SELECT * FROM calib_experiments ORDER BY exp_code ASC;").fetchall()
        records = tuple(
            ExperimentRecord(
                exp_code=str(row["exp_code"]),
                layer_id=str(row["layer_id"]),
                mutex_domain=str(row["mutex_domain"]),
                priority_rank=int(row["priority_rank"]),
                traffic_weight=float(row["traffic_weight"]),
                treatment_arm=str(row["treatment_arm"]),
                start_utc=str(row["start_utc"]),
                end_utc=str(row["end_utc"]),
                bucket_low=int(row["bucket_low"]),
                bucket_high=int(row["bucket_high"]),
                status=str(row["status"]),
                version=int(row["version"]),
                updated_at=str(row["updated_at"]),
            )
            for row in rows
        )
        return RegistrySnapshot(config_hash=config_hash, meta_version=meta_version, experiments=records)

    @staticmethod
    def _find_receipt_row(conn: sqlite3.Connection, order_id: str, idempotency_key: str | None) -> Any:
        if idempotency_key:
            return conn.execute(
                """
                SELECT * FROM calib_dispatch_receipts
                WHERE order_id = ? OR idempotency_key = ?
                LIMIT 1;
                """,
                (order_id, idempotency_key),
            ).fetchone()
        return conn.execute(
            "SELECT * FROM calib_dispatch_receipts WHERE order_id = ? LIMIT 1;",
            (order_id,),
        ).fetchone()

    def get_receipt(self, order_id: str) -> DispatchReceipt | None:
        with self.storage.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM calib_dispatch_receipts WHERE order_id = ?;",
                (str(order_id),),
            ).fetchone()
        return DispatchReceipt.from_row(row) if row is not None else None

    def get_receipt_by_key(self, idempotency_key: str) -> DispatchReceipt | None:
        with self.storage.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM calib_dispatch_receipts WHERE idempotency_key = ?;",
                (str(idempotency_key),),
            ).fetchone()
        return DispatchReceipt.from_row(row) if row is not None else None

    def list_receipts(self, limit: int = 100, offset: int = 0) -> list[DispatchReceipt]:
        if limit <= 0 or offset < 0:
            raise ValueError("limit must be > 0 and offset must be >= 0")
        with self.storage.read_session() as conn:
            rows = conn.execute(
                "SELECT * FROM calib_dispatch_receipts ORDER BY created_at ASC, receipt_id ASC LIMIT ? OFFSET ?;",
                (int(limit), int(offset)),
            ).fetchall()
        return [DispatchReceipt.from_row(row) for row in rows]

    def attribution_report(self) -> dict[str, Any]:
        """Group issued receipts by pinned config_hash/outcome (original experiment attribution)."""
        with self.storage.read_session() as conn:
            rows = conn.execute(
                """
                SELECT config_hash, outcome, exp_code, COUNT(*) AS cnt
                FROM calib_dispatch_receipts
                GROUP BY config_hash, outcome, exp_code
                ORDER BY config_hash ASC, outcome ASC, exp_code ASC;
                """
            ).fetchall()
        groups = [
            {
                "config_hash": str(r["config_hash"]),
                "outcome": str(r["outcome"]),
                "exp_code": str(r["exp_code"]),
                "receipt_count": int(r["cnt"]),
            }
            for r in rows
        ]
        return {"total_receipts": sum(g["receipt_count"] for g in groups), "groups": groups}

    def fulfill_receipt(self, order_id: str) -> dict[str, Any]:
        """Return the pinned original plan for an issued receipt, regardless of later switches."""
        receipt = self.get_receipt(order_id)
        if receipt is None:
            raise KeyError(f"dispatch receipt not found for order_id: {order_id}")
        current = self.registry.snapshot()
        ledger_record = self.ledger.get_record(receipt.ledger_seq_id)
        attribution_pinned = (
            ledger_record is not None
            and ledger_record.entry_digest == receipt.ledger_digest
            and ledger_record.config_hash == receipt.config_hash
            and ledger_record.order_id == receipt.order_id
        )
        return {
            "order_id": receipt.order_id,
            "receipt_id": receipt.receipt_id,
            "honored_under_original_plan": True,
            "plan": receipt.plan.to_dict(),
            "pinned_config_hash": receipt.config_hash,
            "pinned_experiment_version": receipt.experiment_version,
            "pinned_exp_code": receipt.exp_code,
            "current_config_hash": current.config_hash,
            "experiment_switch_detected": current.config_hash != receipt.config_hash,
            "ledger_attribution_pinned": bool(attribution_pinned),
            "ledger_entry": ledger_record.to_dict() if ledger_record is not None else None,
        }

    # ------------------------------------------------------------- decision

    def _build_decision(
        self,
        order: IntakeOrder,
        snap: RegistrySnapshot,
        dispatch_epoch: int,
        deadline: AcceptanceDeadline,
        *,
        observed_retest_rate: float,
        logits: Sequence[float],
        feature_z_values: Sequence[float] | None,
        temperature: float,
    ) -> dict[str, Any]:
        specs = [record.to_window_spec() for record in snap.experiments]
        dispatch_order = replace(order, requested_at=epoch_to_utc_iso(dispatch_epoch))
        routing = self.router.route_order(dispatch_order, specs)
        arbitration = self.arbitrator.arbitrate_windows(
            routing.eligible_experiments, config_hash=snap.config_hash
        )

        winners = [verdict.winner for verdict in arbitration.domain_verdicts]
        winner_candidate = min(winners, key=lambda candidate: candidate.sort_tuple()) if winners else None
        winner_record = (
            next((record for record in snap.experiments if record.exp_code == winner_candidate.exp_code), None)
            if winner_candidate is not None
            else None
        )

        candidate_reports: list[dict[str, Any]] = []
        available_count = 0
        for record in sorted(snap.experiments, key=lambda item: item.exp_code):
            disqualify: list[str] = []
            if record.status != "ACTIVE":
                disqualify.append(f"status_{record.status.lower()}")
            spec = record.to_window_spec()
            try:
                in_window = spec.contains_epoch(dispatch_epoch)
            except ValueError:
                in_window = False
                disqualify.append("invalid_window")
            if not in_window:
                disqualify.append("outside_flight_window")
            bucket = self.router.compute_bucket(routing.routing_key, record.layer_id)
            bucket_match = record.bucket_low <= bucket < record.bucket_high
            if not bucket_match:
                disqualify.append("bucket_mismatch")
            eligible = not disqualify
            available_count += int(eligible)
            candidate_reports.append(
                {
                    "exp_code": record.exp_code,
                    "layer_id": record.layer_id,
                    "mutex_domain": record.mutex_domain,
                    "status": record.status,
                    "version": record.version,
                    "priority_rank": record.priority_rank,
                    "treatment_arm": record.treatment_arm,
                    "bucket": bucket,
                    "bucket_range": [record.bucket_low, record.bucket_high],
                    "in_window": in_window,
                    "bucket_match": bucket_match,
                    "eligible": eligible,
                    "disqualify_reasons": disqualify,
                    "start_utc": record.start_utc,
                    "end_utc": record.end_utc,
                }
            )

        # The breaker always runs (as in the end-to-end pipeline): a live trip or
        # OOD verdict invalidates the selected trial schedule before issuance.
        target_exp_code = winner_record.exp_code if winner_record is not None else self.policy.baseline_exp_code
        target_arm = winner_record.treatment_arm if winner_record is not None else self.policy.regular_arm
        z_values = (
            tuple(float(value) for value in feature_z_values)
            if feature_z_values is not None
            else order.telemetry_features
        )
        signal = BreakerSignalInput(
            exp_code=target_exp_code,
            candidate_arm=target_arm,
            observed_retest_rate=float(observed_retest_rate),
            logits=tuple(float(value) for value in logits),
            feature_z_values=z_values,
            temperature=float(temperature),
        )
        verdict = self.breaker.evaluate(signal, config_hash=snap.config_hash)

        reasons: list[str] = []
        if deadline.expired:
            reasons.append("acceptance_deadline_exceeded")
        if winner_record is None:
            reasons.append("no_available_trial_schedule")
        if verdict.tripped:
            reasons.append(
                "trial_circuit_breaker_tripped" if winner_record is not None else "circuit_breaker_tripped"
            )
            reasons.extend(verdict.trigger_reasons)

        trial_usable = winner_record is not None and not verdict.tripped

        if deadline.expired:
            outcome = OUTCOME_RESCHEDULED
            plan = self.planner.reschedule_plan(dispatch_epoch, snap.config_hash, reasons)
        elif trial_usable:
            assert winner_record is not None
            winner_bucket = routing.bucket_by_layer.get(winner_record.layer_id, 0)
            plan = self.planner.trial_plan(
                winner_record, dispatch_epoch, winner_bucket, snap.config_hash, reasons
            )
            outcome = OUTCOME_TRIAL_ISSUED
        else:
            outcome = OUTCOME_CONTROL_FALLBACK
            plan = self.planner.regular_plan(dispatch_epoch, snap.config_hash, reasons)

        selected_trial = None
        if winner_record is not None:
            selected_trial = {
                "exp_code": winner_record.exp_code,
                "version": winner_record.version,
                "config_hash": snap.config_hash,
                "treatment_arm": winner_record.treatment_arm,
                "mutex_domain": winner_record.mutex_domain,
                "layer_id": winner_record.layer_id,
                "bucket": routing.bucket_by_layer.get(winner_record.layer_id),
                "breaker_tripped": verdict.tripped,
            }

        decision = {
            "decision_code": outcome,
            "destination": outcome_to_destination(outcome),
            "collision_policy": "acceptance_deadline_then_available_trial_matrix_v1",
            "dispatch_epoch": dispatch_epoch,
            "dispatch_at": epoch_to_utc_iso(dispatch_epoch),
            "request_epoch": routing.request_epoch,
            "requested_at": order.requested_at,
            "urgency_tier": order.urgency_tier,
            "deadline": deadline.to_dict(),
            "policy": self.policy.to_dict(),
            "candidate_count": len(candidate_reports),
            "available_trial_count": available_count,
            "candidates": candidate_reports,
            "selected_trial": selected_trial,
            "breaker": verdict.to_dict(),
            "routing": routing.to_dict(),
            "arbitration": arbitration.to_dict(),
            "reasons": reasons,
            "plan": plan.to_dict(),
        }
        return {
            "outcome": outcome,
            "plan": plan,
            "decision": decision,
            "routing": routing,
            "arbitration": arbitration,
            "breaker": verdict,
            "winner_record": winner_record,
        }

    # ----------------------------------------------------------------- issue

    def issue(
        self,
        order_payload: dict[str, Any] | IntakeOrder,
        *,
        now: Any = None,
        now_epoch: int | None = None,
        accept_deadline_at: Any = None,
        observed_retest_rate: float = 0.035,
        logits: Sequence[float] = (3.4, 0.3, -1.1),
        feature_z_values: Sequence[float] | None = None,
        temperature: float = 1.0,
        idempotency_key: str | None = None,
        auto_trip_registry: bool = False,
    ) -> IssuanceResult:
        """Issue (or replay) the receipt for one order; safe under concurrency and retry."""
        raw_payload = order_payload if isinstance(order_payload, dict) else {}
        order = (
            order_payload
            if isinstance(order_payload, IntakeOrder)
            else IntakeOrder.from_payload(order_payload)
        )
        dispatch_epoch = self._resolve_dispatch_epoch(now, now_epoch, raw_payload)
        deadline = self._resolve_deadline(order, accept_deadline_at, raw_payload, dispatch_epoch)
        idem_key = idempotency_key
        if not idem_key:
            raw_key = raw_payload.get("idempotency_key")
            idem_key = str(raw_key).strip() if raw_key else None
        receipt_id = self.receipt_id_for(order.order_id)
        created_at = _utc_now_iso()

        try:
            with self.storage.begin_immediate_tx() as conn:
                existing = self._find_receipt_row(conn, order.order_id, idem_key)
                if existing is not None:
                    receipt = DispatchReceipt.from_row(existing)
                    ledger_record = self.ledger.get_record(receipt.ledger_seq_id)
                    return IssuanceResult(receipt=receipt, replayed=True, ledger_record=ledger_record)

                snap = self._snapshot_from_conn(conn)
                bundle = self._build_decision(
                    order,
                    snap,
                    dispatch_epoch,
                    deadline,
                    observed_retest_rate=observed_retest_rate,
                    logits=logits,
                    feature_z_values=feature_z_values,
                    temperature=temperature,
                )
                outcome: str = bundle["outcome"]
                plan: SchedulePlan = bundle["plan"]
                decision: dict[str, Any] = bundle["decision"]
                verdict: BreakerVerdict = bundle["breaker"]
                winner_record: ExperimentRecord | None = bundle["winner_record"]

                pinned_exp_code = plan.exp_code or self.policy.baseline_exp_code
                ledger_payload = {
                    "receipt_id": receipt_id,
                    "outcome": outcome,
                    "destination": outcome_to_destination(outcome),
                    "order_id": order.order_id,
                    "urgency_tier": order.urgency_tier,
                    "pinned_config_hash": snap.config_hash,
                    "experiment_version": plan.experiment_version,
                    "accept_deadline_epoch": deadline.deadline_epoch,
                    "deadline_expired": deadline.expired,
                    "dispatch_epoch": dispatch_epoch,
                    "reasons": list(plan.reason_codes),
                }
                ledger_record = self.ledger.insert_event_in_tx(
                    conn,
                    event_type=RECEIPT_EVENT_TYPE,
                    order_id=order.order_id,
                    exp_code=pinned_exp_code,
                    assigned_arm=plan.treatment_arm,
                    config_hash=snap.config_hash,
                    payload=ledger_payload,
                    created_at=created_at,
                )
                conn.execute(
                    """
                    INSERT INTO calib_dispatch_receipts (
                        receipt_id, order_id, idempotency_key, receipt_status, outcome,
                        destination, exp_code, assigned_arm, experiment_version, config_hash,
                        plan_json, decision_json, ledger_seq_id, ledger_digest,
                        request_epoch, dispatch_epoch, accept_deadline_epoch,
                        deadline_expired, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        receipt_id,
                        order.order_id,
                        idem_key,
                        RECEIPT_STATUS_ISSUED,
                        outcome,
                        outcome_to_destination(outcome),
                        pinned_exp_code,
                        plan.treatment_arm,
                        plan.experiment_version,
                        snap.config_hash,
                        json.dumps(plan.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                        json.dumps(decision, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                        ledger_record.seq_id,
                        ledger_record.entry_digest,
                        normalize_utc_epoch(order.requested_at),
                        dispatch_epoch,
                        deadline.deadline_epoch,
                        int(deadline.expired),
                        created_at,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM calib_dispatch_receipts WHERE receipt_id = ?;",
                    (receipt_id,),
                ).fetchone()
                receipt = DispatchReceipt.from_row(row)
                result = IssuanceResult(
                    receipt=receipt,
                    replayed=False,
                    ledger_record=ledger_record,
                    routing=bundle["routing"],
                    arbitration=bundle["arbitration"],
                    breaker=verdict,
                )
        except sqlite3.IntegrityError:
            # Cross-connection / cross-process race lost the UNIQUE(order_id) race:
            # the winner's receipt is the canonical one; replay it without adding a ledger row.
            receipt = self.get_receipt(order.order_id)
            if receipt is None and idem_key:
                receipt = self.get_receipt_by_key(idem_key)
            if receipt is None:
                raise
            return IssuanceResult(
                receipt=receipt,
                replayed=True,
                ledger_record=self.ledger.get_record(receipt.ledger_seq_id),
            )

        self.ledger.invalidate_cache()

        trip_receipt: TransitionReceipt | None = None
        if (
            auto_trip_registry
            and verdict.tripped
            and winner_record is not None
            and winner_record.status == "ACTIVE"
        ):
            try:
                trip_receipt = self.registry.apply_transition(
                    TransitionRequest(
                        exp_code=winner_record.exp_code,
                        action="TRIP",
                        expected_version=winner_record.version,
                        reason=";".join(verdict.trigger_reasons) or "receipt_breaker_trip",
                    )
                )
            except VersionConflictError:
                trip_receipt = None
        result.registry_trip_receipt = trip_receipt
        return result


#: Descriptive alias matching the feature language ("签发回执").
ScheduleReceiptIssuer.issue_receipt = ScheduleReceiptIssuer.issue
ScheduleReceiptIssuer.get_receipt_by_order = ScheduleReceiptIssuer.get_receipt
