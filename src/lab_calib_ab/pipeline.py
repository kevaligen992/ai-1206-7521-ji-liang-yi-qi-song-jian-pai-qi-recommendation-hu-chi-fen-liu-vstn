"""End-to-end orchestration pipeline wiring routing, mutex arbitration, breaker, and ledger."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from lab_calib_ab.calib_exp_registry import CalibrationExperimentRegistry
from lab_calib_ab.calib_guard_eval import CalibrationGuardEvaluator, GuardProbeConfig
from lab_calib_ab.calib_srm_probe import CalibrationSrmProbe
from lab_calib_ab.calib_wal_db import LabWalStorage
from lab_calib_ab.cert_mutex_matrix import CertMutexMatrixArbitrator
from lab_calib_ab.dispatch_receipt import ScheduleReceiptIssuer, load_receipt_policy
from lab_calib_ab.metro_ab_ledger import MetrologyAbLedger
from lab_calib_ab.metro_req_router import MetrologyRequestRouter
from lab_calib_ab.metro_uplift_eval import CohortObservation, MetrologyUpliftEvaluator
from lab_calib_ab.retest_breaker_gate import BreakerPolicyConfig, RetestBreakerGate


def default_repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_policy_settings(policy_path: str | Path | None = None) -> dict[str, Any]:
    target = Path(policy_path) if policy_path else (default_repo_root() / "configs" / "calib_exp_policy.json")
    if target.is_file():
        return dict(json.loads(target.read_text(encoding="utf-8")))
    return {
        "routing_salt": "metrology-ab-salt-2026",
        "slot_count": 10000,
        "srm_alpha": 0.001,
        "retest_rate_ceiling": 0.085,
        "helmholtz_temperature": 1.0,
        "ood_free_energy_ceiling": -1.25,
        "ood_znorm_ceiling": 4.5,
        "welford_eps": 1e-9,
        "control_baseline_arm": "control_baseline",
    }


class CalibrationPipeline:
    """Unified runtime coordinating all 8 metrology experimentation & safety subsystems."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        seed_path: str | Path | None = None,
        export_dir: str | Path | None = None,
        receipt_policy_path: str | Path | None = None,
    ) -> None:
        self.policy = load_policy_settings(policy_path)
        self.export_dir = Path(
            export_dir
            or os.environ.get("LAB_CALIB_EXPORT_DIR")
            or self.policy.get("default_export_dir", "/tmp/lab_calib_exports")
        )
        self.storage = LabWalStorage(db_path=db_path or self.policy.get("default_db_path"))
        resolved_seed = Path(seed_path) if seed_path else (default_repo_root() / "configs" / "metro_layers_seed.json")
        if resolved_seed.is_file():
            self.storage.seed_from_file(resolved_seed)

        self.router = MetrologyRequestRouter(
            routing_salt=str(self.policy.get("routing_salt", "metrology-ab-salt-2026")),
            slot_count=int(self.policy.get("slot_count", 10000)),
        )
        self.srm_probe = CalibrationSrmProbe(
            default_alpha=float(self.policy.get("srm_alpha", 0.001)),
            variance_eps=float(self.policy.get("welford_eps", 1e-9)),
        )
        breaker_policy = BreakerPolicyConfig(
            retest_rate_ceiling=float(self.policy.get("retest_rate_ceiling", 0.085)),
            ood_free_energy_ceiling=float(self.policy.get("ood_free_energy_ceiling", -1.25)),
            ood_znorm_ceiling=float(self.policy.get("ood_znorm_ceiling", 4.5)),
            default_temperature=float(self.policy.get("helmholtz_temperature", 1.0)),
            control_baseline_arm=str(self.policy.get("control_baseline_arm", "control_baseline")),
        )
        self.arbitrator = CertMutexMatrixArbitrator()
        self.breaker = RetestBreakerGate(policy=breaker_policy)
        self.ledger = MetrologyAbLedger(storage=self.storage)
        self.registry = CalibrationExperimentRegistry(
            storage=self.storage,
            mutex_arbitrator=self.arbitrator,
            breaker_gate=self.breaker,
            ledger=self.ledger,
        )
        snap = self.registry.snapshot()
        self.arbitrator.invalidate_cache(snap.config_hash)
        self.breaker.invalidate_cache(snap.config_hash)
        self.ledger.invalidate_cache(snap.config_hash)

        self.uplift_eval = MetrologyUpliftEvaluator(
            retest_rate_ceiling=float(self.policy.get("retest_rate_ceiling", 0.085)),
            min_cohort_size=int(self.policy.get("uplift_min_samples", 2)),
        )
        self.guard_eval = CalibrationGuardEvaluator(
            router=self.router,
            arbitrator=self.arbitrator,
            srm_probe=self.srm_probe,
            breaker_gate=self.breaker,
            uplift_eval=self.uplift_eval,
        )

        receipt_policy_target = (
            receipt_policy_path
            or self.policy.get("dispatch_receipt_policy_path")
            or (default_repo_root() / "configs" / "dispatch_receipt_policy.json")
        )
        self.receipt_policy = load_receipt_policy(receipt_policy_target)
        self.receipt_issuer = ScheduleReceiptIssuer(
            storage=self.storage,
            router=self.router,
            arbitrator=self.arbitrator,
            breaker=self.breaker,
            ledger=self.ledger,
            registry=self.registry,
            policy=self.receipt_policy,
        )

    def issue_dispatch_receipt(
        self,
        order_payload: dict[str, Any],
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Issue (or idempotently replay) the pinned scheduling recommendation receipt."""
        return self.receipt_issuer.issue(order_payload, **kwargs).to_dict()

    def get_dispatch_receipt(self, order_id: str) -> dict[str, Any] | None:
        """Fetch the immutable receipt originally issued for an order (version-pinned)."""
        receipt = self.receipt_issuer.get_receipt(order_id)
        return receipt.to_dict() if receipt is not None else None

    def fulfill_dispatch_receipt(self, order_id: str) -> dict[str, Any]:
        """Return the original plan the issued receipt must still be honored under."""
        return self.receipt_issuer.fulfill_receipt(order_id)

    # Short aliases for callers that prefer the receipt-domain vocabulary.
    issue_receipt = issue_dispatch_receipt
    get_receipt = get_dispatch_receipt

    def dispatch_order(
        self,
        order_payload: dict[str, Any],
        observed_retest_rate: float = 0.035,
        logits: tuple[float, ...] = (3.4, 0.3, -1.1),
        auto_trip_registry: bool = False,
    ) -> dict[str, Any]:
        """Dispatch one order and issue its idempotent scheduling recommendation receipt.

        The receipt issuer re-validates the live registry/breaker state at issuance,
        pins the winning experiment version and config_hash, and commits the
        receipt together with exactly one hash-chained 分流台账 record per
        order_id. Repeated submissions and disconnected retries return the
        original receipt with ``replayed=True`` and append no ledger row.

        The returned document is a superset of the legacy dispatch result
        (``routing`` / ``arbitration`` / ``breaker`` / ``ledger_entry`` /
        ``registry_trip_receipt``) plus ``receipt``, ``outcome`` and ``replayed``.
        """
        result = self.receipt_issuer.issue(
            order_payload,
            observed_retest_rate=observed_retest_rate,
            logits=tuple(logits),
            temperature=float(self.policy.get("helmholtz_temperature", 1.0)),
            auto_trip_registry=auto_trip_registry,
        )
        return result.to_dict()

    def run_demo_workflow(self) -> dict[str, Any]:
        """Execute end-to-end sample workflow using bundled dirty intake & telemetry feeds."""
        root = default_repo_root()
        orders = json.loads((root / "sample_data" / "dirty_intake_orders.json").read_text(encoding="utf-8"))
        telem = json.loads((root / "sample_data" / "retest_telemetry_feed.json").read_text(encoding="utf-8"))
        cohorts = json.loads((root / "sample_data" / "calib_eval_cohorts.json").read_text(encoding="utf-8"))

        dispatches = [
            self.dispatch_order(orders[0], observed_retest_rate=0.032, logits=(3.6, 0.2, -1.4)),
            self.dispatch_order(orders[1], observed_retest_rate=0.041, logits=(3.1, 0.1, -0.9)),
            self.dispatch_order(orders[2], observed_retest_rate=0.124, logits=(0.04, -0.02, 0.01), auto_trip_registry=True),
        ]
        srm_report = self.srm_probe.run_probe(
            cohort_id=str(telem["cohort_id"]),
            expected_ratios=telem["expected_ratios"],
            observed_counts=telem["observed_counts"],
            telemetry_series=telem["retest_drift_offset_series"],
        )
        healthy = cohorts["healthy_cohort"]
        uplift = self.uplift_eval.evaluate(
            cohort_name=healthy["cohort_name"],
            treatment_records=[CohortObservation.from_payload(r) for r in healthy["treatment_records"]],
            control_records=[CohortObservation.from_payload(r) for r in healthy["control_records"]],
        )
        guard_probe = self.guard_eval.run_probe(GuardProbeConfig())
        export_path = self.export_dir / "demo_ledger_export.json"
        export_receipt = self.ledger.export_atomic_json(export_path)
        return {
            "storage": self.storage.health_snapshot().to_dict(),
            "dispatches": dispatches,
            "srm_probe": srm_report.to_dict(),
            "uplift_eval": uplift.to_dict(),
            "guard_probe": guard_probe.to_dict(),
            "ledger_export": export_receipt.to_dict(),
        }

    def run_degraded_workflow(self) -> dict[str, Any]:
        """Demonstrate blocker-file SQLite fallback + OOD/retest breaker rollback + audit verification."""
        with tempfile.TemporaryDirectory(prefix="lab_calib_degraded_") as tmp_dir:
            tmp_root = Path(tmp_dir)
            blocker = tmp_root / "blocker_file"
            blocker.write_text("regular file blocking sqlite mkdir", encoding="utf-8")
            degraded_pipeline = CalibrationPipeline(
                db_path=blocker / "nested.sqlite3",
                export_dir=tmp_root / "exports",
            )
            breach_dispatch = degraded_pipeline.dispatch_order(
                {
                    "order_id": "ORD-DEGRADED-01",
                    "clerk_id": "CLK-01",
                    "instrument_tag": "INS-OOD-99",
                    "raw_scope_text": "\ufeff热工校准 0.05级 ISO17025",
                    "requested_at": "2026-12-06T08:00:00Z",
                    "urgency_tier": "EMERGENCY",
                    "telemetry_features": [4.2, -3.1, 2.7],
                },
                observed_retest_rate=0.145,
                logits=(0.05, -0.02, 0.01),
                auto_trip_registry=True,
            )
            audit = degraded_pipeline.ledger.verify_chain()
            return {
                "storage": degraded_pipeline.storage.health_snapshot().to_dict(),
                "breach_dispatch": breach_dispatch,
                "chain_audit": audit.to_dict(),
            }
