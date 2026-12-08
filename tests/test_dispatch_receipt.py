"""Tests for the idempotent scheduling-recommendation receipt subsystem.

Covers the task invariants:
* one receipt + one 分流台账 row per order under retry and concurrency;
* breaker trips / rule updates invalidate stale trial schedules before issuance;
* issued receipts stay pinned to the original experiment version/config_hash and
  are still honored after a switch, with original ledger attribution;
* overdue urgent orders are rescheduled while deadline-respecting orders keep
  usable trial samples (the deadline x availability collision matrix);
* HTTP/CLI surface and cross-instance SQLite uniqueness backstop.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from lab_calib_ab.calib_exp_registry import ExperimentRecord, TransitionRequest
from lab_calib_ab.calib_wal_db import LabWalStorage
from lab_calib_ab.cli import main as cli_main
from lab_calib_ab.dispatch_receipt import (
    OUTCOME_CONTROL_FALLBACK,
    OUTCOME_RESCHEDULED,
    OUTCOME_TRIAL_ISSUED,
    ReceiptPolicy,
    ScheduleReceiptIssuer,
    load_receipt_policy,
)
from lab_calib_ab.metro_req_router import normalize_utc_epoch
from lab_calib_ab.pipeline import CalibrationPipeline
from lab_calib_ab.server import start_background_server

REQ_AT = "2026-12-08T03:00:00Z"
REQ_EPOCH = normalize_utc_epoch(REQ_AT)
FRESH_NOW = REQ_EPOCH + 300  # 03:05, inside the 900s EMERGENCY SLA
LATE_NOW = REQ_EPOCH + 3600  # 04:00, past the EMERGENCY deadline

TEST_POLICY = {
    "acceptance_sla_seconds": {"NORMAL": 86400, "EXPEDITED": 1800, "EMERGENCY": 900},
    "reschedule_lead_seconds": 3600,
    "regular_slot_lead_seconds": 600,
    "slot_duration_seconds": 1800,
    "slot_grid_seconds": 1800,
    "regular_arm": "control_baseline",
    "baseline_exp_code": "BASELINE_ONLY",
}

TEST_SEED = {
    "seed_revision": "receipt-test-v1",
    "experiments": [
        {
            "exp_code": "EXP_TRIAL_MAIN",
            "layer_id": "layer_slot_main",
            "mutex_domain": "domain_scheduling",
            "priority_rank": 10,
            "traffic_weight": 0.5,
            "treatment_arm": "arm_trial_main",
            "start_utc": "2026-01-01T00:00:00Z",
            "end_utc": "2027-01-01T00:00:00Z",
            "bucket_range": [0, 10000],
            "status": "ACTIVE",
            "version": 1,
        },
        {
            "exp_code": "EXP_TRIAL_AUX_EXPIRED",
            "layer_id": "layer_aux",
            "mutex_domain": "domain_aux",
            "priority_rank": 20,
            "traffic_weight": 0.4,
            "treatment_arm": "arm_trial_aux",
            "start_utc": "2026-01-01T00:00:00Z",
            "end_utc": "2026-06-01T00:00:00Z",
            "bucket_range": [0, 10000],
            "status": "ACTIVE",
            "version": 1,
        },
    ],
}


def _order_payload(
    order_id: str,
    *,
    urgency: str = "EMERGENCY",
    requested_at: str = REQ_AT,
    clerk: str = "CLK-RCP",
    tag: str = "INS-RCP-1",
    scope: str = "热工校准 0.1级 ISO17025",
    features: tuple[float, ...] = (0.2, -0.1, 0.1),
) -> dict:
    return {
        "order_id": order_id,
        "clerk_id": clerk,
        "instrument_tag": tag,
        "raw_scope_text": scope,
        "requested_at": requested_at,
        "urgency_tier": urgency,
        "telemetry_features": list(features),
    }


def _http_call(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class DispatchReceiptTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="receipt_test_")
        self.tmp = Path(self._tmp.name)
        self.seed_path = self.tmp / "seed.json"
        self.policy_path = self.tmp / "policy.json"
        self.seed_path.write_text(json.dumps(TEST_SEED, ensure_ascii=False), encoding="utf-8")
        self.policy_path.write_text(json.dumps(TEST_POLICY, ensure_ascii=False), encoding="utf-8")
        self.db_path = self.tmp / "receipt.sqlite3"
        self.pipe = CalibrationPipeline(
            db_path=self.db_path,
            export_dir=self.tmp / "exports",
            seed_path=self.seed_path,
            receipt_policy_path=self.policy_path,
        )
        self.addCleanup(self._tmp.cleanup)

    def _chain_count_for_order(self, order_id: str) -> int:
        with self.pipe.storage.read_session() as conn:
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM calib_audit_chain WHERE order_id = ?;",
                    (order_id,),
                ).fetchone()[0]
            )

    def _receipt_count_for_order(self, order_id: str) -> int:
        with self.pipe.storage.read_session() as conn:
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM calib_dispatch_receipts WHERE order_id = ?;",
                    (order_id,),
                ).fetchone()[0]
            )


class TestReceiptIssuanceAndIdempotency(DispatchReceiptTestBase):
    def test_fresh_dispatch_issues_pinned_trial_receipt_and_one_ledger_row(self) -> None:
        payload = _order_payload("ORD-RCP-001")
        result = self.pipe.issue_dispatch_receipt(
            payload,
            now_epoch=FRESH_NOW,
            observed_retest_rate=0.03,
            logits=(3.4, 0.3, -1.1),
        )

        self.assertFalse(result["replayed"])
        self.assertEqual(result["outcome"], OUTCOME_TRIAL_ISSUED)
        self.assertEqual(result["destination"], "TRIAL_EXPERIMENT")
        self.assertEqual(result["active_arm"], "arm_trial_main")
        receipt = result["receipt"]
        self.assertEqual(receipt["receipt_id"], self.pipe.receipt_issuer.receipt_id_for("ORD-RCP-001"))
        self.assertEqual(receipt["exp_code"], "EXP_TRIAL_MAIN")
        self.assertEqual(receipt["experiment_version"], 1)
        self.assertEqual(receipt["config_hash"], self.pipe.registry.snapshot().config_hash)
        self.assertEqual(receipt["plan"]["plan_kind"], "TRIAL")
        self.assertEqual(receipt["plan"]["exp_code"], "EXP_TRIAL_MAIN")
        # Recommended slot lies inside the pinned flight window.
        self.assertGreaterEqual(receipt["plan"]["recommended_slot_epoch"], normalize_utc_epoch("2026-01-01T00:00:00Z"))
        self.assertLess(receipt["plan"]["recommended_slot_epoch"], normalize_utc_epoch("2027-01-01T00:00:00Z"))
        # Ledger carries the pinned version attribution and a valid chain.
        self.assertEqual(result["ledger_entry"]["event_type"], "DISPATCH_RECEIPT")
        self.assertEqual(result["ledger_entry"]["config_hash"], receipt["config_hash"])
        audit = self.pipe.ledger.verify_chain()
        self.assertTrue(audit.intact)
        self.assertEqual(audit.record_count, 1)
        self.assertEqual(self._chain_count_for_order("ORD-RCP-001"), 1)
        self.assertEqual(self._receipt_count_for_order("ORD-RCP-001"), 1)

    def test_disconnected_retry_replays_same_receipt_without_new_ledger_entry(self) -> None:
        payload = _order_payload("ORD-RCP-RETRY")
        first = self.pipe.issue_dispatch_receipt(payload, now_epoch=FRESH_NOW)
        second = self.pipe.issue_dispatch_receipt(payload, now_epoch=FRESH_NOW)

        self.assertFalse(first["replayed"])
        self.assertTrue(second["replayed"])
        self.assertEqual(second["receipt_id"], first["receipt_id"])
        self.assertEqual(second["ledger_entry"]["seq_id"], first["ledger_entry"]["seq_id"])
        self.assertEqual(second["receipt"], first["receipt"])
        self.assertEqual(self._chain_count_for_order("ORD-RCP-RETRY"), 1)
        self.assertEqual(self._receipt_count_for_order("ORD-RCP-RETRY"), 1)
        audit = self.pipe.ledger.verify_chain()
        self.assertTrue(audit.intact)
        self.assertEqual(audit.record_count, 1)

    def test_concurrent_submissions_same_order_record_ledger_once(self) -> None:
        payload = _order_payload("ORD-RCP-CONC")
        barrier = threading.Barrier(16)

        def submit(_idx: int) -> dict:
            barrier.wait()
            return self.pipe.issue_dispatch_receipt(payload, now_epoch=FRESH_NOW)

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(submit, range(16)))

        fresh = [r for r in results if not r["replayed"]]
        replayed = [r for r in results if r["replayed"]]
        self.assertEqual(len(fresh), 1)
        self.assertEqual(len(replayed), 15)
        self.assertEqual({r["receipt_id"] for r in results}, {results[0]["receipt_id"]})
        self.assertEqual({r["ledger_entry"]["seq_id"] for r in results}, {results[0]["ledger_entry"]["seq_id"]})
        self.assertEqual(self._receipt_count_for_order("ORD-RCP-CONC"), 1)
        self.assertEqual(self._chain_count_for_order("ORD-RCP-CONC"), 1)
        self.assertTrue(self.pipe.ledger.verify_chain().intact)

    def test_concurrent_issuers_on_shared_sqlite_file_have_unique_backstop(self) -> None:
        # Seed once through the pipeline, then give each thread its own storage/issuer
        # (separate process-local locks, same SQLite file) to exercise the UNIQUE backstop.
        seed_payload = _order_payload("ORD-RCP-SHARED-SEED")
        self.pipe.issue_dispatch_receipt(seed_payload, now_epoch=FRESH_NOW)

        storages = [LabWalStorage(self.db_path) for _ in range(8)]
        issuers = [ScheduleReceiptIssuer(storage, policy=ReceiptPolicy.from_dict(TEST_POLICY)) for storage in storages]
        payload = _order_payload("ORD-RCP-SHARED")
        barrier = threading.Barrier(8)
        outcomes: list[dict] = []
        lock = threading.Lock()

        def submit(issuer: ScheduleReceiptIssuer) -> None:
            barrier.wait()
            result = issuer.issue(payload, now_epoch=FRESH_NOW)
            with lock:
                outcomes.append({"replayed": result.replayed, "receipt_id": result.receipt.receipt_id})

        threads = [threading.Thread(target=submit, args=(issuer,)) for issuer in issuers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertTrue(all(not thread.is_alive() for thread in threads))

        self.assertEqual(sum(1 for o in outcomes if not o["replayed"]), 1)
        self.assertEqual(len({o["receipt_id"] for o in outcomes}), 1)
        self.assertEqual(self._receipt_count_for_order("ORD-RCP-SHARED"), 1)
        self.assertEqual(self._chain_count_for_order("ORD-RCP-SHARED"), 1)


class TestPreIssuanceValidationAndSwitchPinning(DispatchReceiptTestBase):
    def test_registry_trip_before_issue_blocks_invalidated_trial(self) -> None:
        snap = self.pipe.registry.snapshot()
        main = next(e for e in snap.experiments if e.exp_code == "EXP_TRIAL_MAIN")
        trip = self.pipe.registry.apply_transition(
            TransitionRequest(exp_code="EXP_TRIAL_MAIN", action="TRIP", expected_version=main.version)
        )
        self.assertEqual(trip.new_status, "TRIPPED")

        result = self.pipe.issue_dispatch_receipt(_order_payload("ORD-RCP-TRIP"), now_epoch=FRESH_NOW)
        self.assertEqual(result["outcome"], OUTCOME_CONTROL_FALLBACK)
        self.assertEqual(result["active_arm"], "control_baseline")
        self.assertEqual(result["receipt"]["exp_code"], "BASELINE_ONLY")
        self.assertEqual(result["receipt"]["plan"]["plan_kind"], "REGULAR")
        candidate = next(c for c in result["receipt"]["decision"]["candidates"] if c["exp_code"] == "EXP_TRIAL_MAIN")
        self.assertFalse(candidate["eligible"])
        self.assertIn("status_tripped", candidate["disqualify_reasons"])
        self.assertIn("no_available_trial_schedule", result["receipt"]["decision"]["reasons"])
        # Decision is attributed to the NEW config hash under which the check ran.
        self.assertEqual(result["config_hash"], trip.new_config_hash)
        self.assertTrue(self.pipe.ledger.verify_chain().intact)

    def test_live_breaker_trip_blocks_trial_and_can_auto_trip_registry(self) -> None:
        result = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-BREAKER"),
            now_epoch=FRESH_NOW,
            observed_retest_rate=0.145,
            logits=(0.05, -0.02, 0.01),
            feature_z_values=(4.2, -3.1, 2.7),
            auto_trip_registry=True,
        )
        self.assertTrue(result["breaker"]["tripped"])
        self.assertEqual(result["outcome"], OUTCOME_CONTROL_FALLBACK)
        self.assertEqual(result["active_arm"], "control_baseline")
        self.assertIn("trial_circuit_breaker_tripped", result["receipt"]["decision"]["reasons"])
        trip_receipt = result["registry_trip_receipt"]
        self.assertIsNotNone(trip_receipt)
        self.assertEqual(trip_receipt["new_status"], "TRIPPED")
        # The receipt pinned the pre-trip config hash; the registry then switched.
        self.assertNotEqual(result["config_hash"], self.pipe.registry.snapshot().config_hash)
        stored = self.pipe.get_dispatch_receipt("ORD-RCP-BREAKER")
        self.assertEqual(stored["config_hash"], result["config_hash"])

    def test_rule_update_pins_old_receipt_and_new_orders_attribute_new_version(self) -> None:
        first = self.pipe.issue_dispatch_receipt(_order_payload("ORD-RCP-PIN-1"), now_epoch=FRESH_NOW)
        old_hash = first["config_hash"]
        self.assertEqual(first["receipt"]["experiment_version"], 1)

        updated = ExperimentRecord(
            exp_code="EXP_TRIAL_MAIN",
            layer_id="layer_slot_main",
            mutex_domain="domain_scheduling",
            priority_rank=10,
            traffic_weight=0.9,
            treatment_arm="arm_trial_main",
            start_utc="2026-01-01T00:00:00Z",
            end_utc="2027-01-01T00:00:00Z",
            bucket_low=0,
            bucket_high=10000,
            status="ACTIVE",
            version=1,
            updated_at="2026-12-08T03:10:00Z",
        )
        self.pipe.registry.register_experiment(updated)
        new_hash = self.pipe.registry.snapshot().config_hash
        self.assertNotEqual(old_hash, new_hash)

        # Already-issued receipt is still served under the original plan/attribution.
        stored = self.pipe.get_dispatch_receipt("ORD-RCP-PIN-1")
        self.assertEqual(stored["config_hash"], old_hash)
        self.assertEqual(stored["experiment_version"], 1)
        self.assertEqual(stored["plan"]["experiment_version"], 1)
        self.assertEqual(stored["plan"]["config_hash"], old_hash)
        fulfillment = self.pipe.fulfill_dispatch_receipt("ORD-RCP-PIN-1")
        self.assertTrue(fulfillment["honored_under_original_plan"])
        self.assertTrue(fulfillment["experiment_switch_detected"])
        self.assertTrue(fulfillment["ledger_attribution_pinned"])
        self.assertEqual(fulfillment["pinned_config_hash"], old_hash)
        original_ledger = self.pipe.ledger.get_record(first["ledger_entry"]["seq_id"])
        self.assertEqual(original_ledger.config_hash, old_hash)

        # Retry after the switch replays the old receipt and writes nothing new.
        replay = self.pipe.issue_dispatch_receipt(_order_payload("ORD-RCP-PIN-1"), now_epoch=FRESH_NOW)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["config_hash"], old_hash)
        self.assertEqual(self._chain_count_for_order("ORD-RCP-PIN-1"), 1)

        # A fresh order after the rule update is issued against the new version.
        second = self.pipe.issue_dispatch_receipt(_order_payload("ORD-RCP-PIN-2"), now_epoch=FRESH_NOW)
        self.assertEqual(second["outcome"], OUTCOME_TRIAL_ISSUED)
        self.assertEqual(second["receipt"]["experiment_version"], 2)
        self.assertEqual(second["config_hash"], new_hash)
        self.assertEqual(second["receipt"]["plan"]["config_hash"], new_hash)

        report = self.pipe.receipt_issuer.attribution_report()
        hashes = {group["config_hash"]: group["receipt_count"] for group in report["groups"]}
        self.assertEqual(hashes[old_hash], 1)
        self.assertEqual(hashes[new_hash], 1)
        self.assertTrue(self.pipe.ledger.verify_chain().intact)

    def test_window_shrink_rule_update_makes_trial_schedule_invalid_for_new_dispatch(self) -> None:
        shrunk = ExperimentRecord(
            exp_code="EXP_TRIAL_MAIN",
            layer_id="layer_slot_main",
            mutex_domain="domain_scheduling",
            priority_rank=10,
            traffic_weight=0.5,
            treatment_arm="arm_trial_main",
            start_utc="2026-01-01T00:00:00Z",
            end_utc="2026-01-02T00:00:00Z",
            bucket_low=0,
            bucket_high=10000,
            status="ACTIVE",
            version=1,
            updated_at="2026-12-08T03:10:00Z",
        )
        self.pipe.registry.register_experiment(shrunk)

        result = self.pipe.issue_dispatch_receipt(_order_payload("ORD-RCP-WINDOW"), now_epoch=FRESH_NOW)
        self.assertEqual(result["outcome"], OUTCOME_CONTROL_FALLBACK)
        candidate = next(c for c in result["receipt"]["decision"]["candidates"] if c["exp_code"] == "EXP_TRIAL_MAIN")
        self.assertIn("outside_flight_window", candidate["disqualify_reasons"])
        self.assertFalse(result["breaker"]["tripped"])  # healthy telemetry; invalidation is registry-side


class TestDeadlineCollisionMatrix(DispatchReceiptTestBase):
    def test_overdue_emergency_reschedules_even_when_trial_available(self) -> None:
        result = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-LATE", urgency="EMERGENCY"),
            now_epoch=LATE_NOW,
        )
        self.assertEqual(result["outcome"], OUTCOME_RESCHEDULED)
        self.assertEqual(result["destination"], "RESCHEDULED_REGULAR")
        self.assertEqual(result["active_arm"], "control_baseline")
        receipt = result["receipt"]
        self.assertTrue(receipt["deadline_expired"])
        self.assertEqual(receipt["decision"]["deadline"]["source"], "sla:EMERGENCY")
        self.assertIn("acceptance_deadline_exceeded", receipt["decision"]["reasons"])
        self.assertEqual(receipt["plan"]["plan_kind"], "RESCHEDULE")
        # Rescheduled slot is at least one reschedule lead after dispatch and grid aligned.
        self.assertGreaterEqual(receipt["plan"]["recommended_slot_epoch"], LATE_NOW + 3600)
        self.assertEqual(
            receipt["plan"]["recommended_slot_epoch"],
            ((LATE_NOW + 3600 + 1800 - 1) // 1800) * 1800,
        )
        # The still-available trial was considered but the SLA rule won.
        self.assertIsNotNone(receipt["decision"]["selected_trial"])
        self.assertEqual(receipt["decision"]["selected_trial"]["exp_code"], "EXP_TRIAL_MAIN")

    def test_fresh_emergency_keeps_trial_sample(self) -> None:
        result = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-FRESH", urgency="EMERGENCY"),
            now_epoch=FRESH_NOW,
        )
        self.assertEqual(result["outcome"], OUTCOME_TRIAL_ISSUED)
        self.assertFalse(result["receipt"]["deadline_expired"])

    def test_explicit_deadline_drives_reschedule(self) -> None:
        expired = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-EXPDL-1"),
            now_epoch=LATE_NOW,
            accept_deadline_at="2026-12-08T03:30:00Z",
        )
        self.assertEqual(expired["outcome"], OUTCOME_RESCHEDULED)
        self.assertTrue(expired["receipt"]["decision"]["deadline"]["source"].startswith("explicit:"))

        in_time = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-EXPDL-2", clerk="CLK-RCP2", tag="INS-RCP-2"),
            now_epoch=FRESH_NOW,
            accept_deadline_at="2026-12-09T00:00:00Z",
        )
        self.assertEqual(in_time["outcome"], OUTCOME_TRIAL_ISSUED)

    def test_overdue_order_without_available_trial_still_reschedules(self) -> None:
        main = next(e for e in self.pipe.registry.snapshot().experiments if e.exp_code == "EXP_TRIAL_MAIN")
        self.pipe.registry.apply_transition(
            TransitionRequest(exp_code="EXP_TRIAL_MAIN", action="TRIP", expected_version=main.version)
        )
        result = self.pipe.issue_dispatch_receipt(
            _order_payload("ORD-RCP-LATE-NO-TRIAL"),
            now_epoch=LATE_NOW,
        )
        self.assertEqual(result["outcome"], OUTCOME_RESCHEDULED)
        self.assertEqual(result["receipt"]["plan"]["plan_kind"], "RESCHEDULE")


class TestReceiptHttpAndCli(DispatchReceiptTestBase):
    def test_http_receipt_endpoint_idempotent_lookup_and_aliases(self) -> None:
        httpd, thread = start_background_server("127.0.0.1", 0, pipeline=self.pipe)
        port = httpd.server_address[1]
        base = f"http://127.0.0.1:{port}"
        try:
            body = {
                "order": _order_payload("HTTP-RCP-1"),
                "now_epoch": FRESH_NOW,
                "observed_retest_rate": 0.03,
                "logits": [3.4, 0.3, -1.1],
            }
            code, first = _http_call(f"{base}/api/v1/dispatch/receipt", method="POST", payload=body)
            self.assertEqual(code, 200, first)
            self.assertFalse(first["replayed"])
            self.assertEqual(first["outcome"], OUTCOME_TRIAL_ISSUED)

            code, second = _http_call(f"{base}/api/v1/dispatch/receipt", method="POST", payload=body)
            self.assertEqual(code, 200, second)
            self.assertTrue(second["replayed"])
            self.assertEqual(second["receipt_id"], first["receipt_id"])

            code, lookup = _http_call(f"{base}/api/v1/dispatch/receipt?order_id=HTTP-RCP-1")
            self.assertEqual(code, 200)
            self.assertTrue(lookup["found"])
            self.assertEqual(lookup["receipt"]["order_id"], "HTTP-RCP-1")
            self.assertTrue(lookup["fulfillment"]["honored_under_original_plan"])

            code, path_lookup = _http_call(f"{base}/api/v1/dispatch/receipts/HTTP-RCP-1")
            self.assertEqual(code, 200)
            self.assertTrue(path_lookup["found"])

            code, missing = _http_call(f"{base}/api/v1/dispatch/receipt?order_id=NO-SUCH-ORDER")
            self.assertEqual(code, 404)
            self.assertFalse(missing["found"])

            code, alias = _http_call(
                f"{base}/api/v1/pipeline/receipt",
                method="POST",
                payload={"order": _order_payload("HTTP-RCP-2", clerk="CLK-H2", tag="INS-H2"), "now_epoch": FRESH_NOW},
            )
            self.assertEqual(code, 200, alias)
            self.assertIn("receipt_id", alias)

            code, bad = _http_call(
                f"{base}/api/v1/dispatch/receipt",
                method="POST",
                payload={"order_id": "HTTP-BAD"},
            )
            self.assertEqual(code, 400)
            self.assertIn("error", bad)
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)

    def test_http_concurrent_retries_hit_single_ledger_row(self) -> None:
        httpd, thread = start_background_server("127.0.0.1", 0, pipeline=self.pipe)
        port = httpd.server_address[1]
        base = f"http://127.0.0.1:{port}"
        body = {"order": _order_payload("HTTP-RCP-CONC"), "now_epoch": FRESH_NOW}
        try:
            with ThreadPoolExecutor(max_workers=12) as pool:
                codes_bodies = list(
                    pool.map(lambda _i: _http_call(f"{base}/api/v1/dispatch/receipt", "POST", body), range(12))
                )
            self.assertTrue(all(code == 200 for code, _ in codes_bodies))
            bodies = [item for _code, item in codes_bodies]
            self.assertEqual(sum(1 for b in bodies if not b["replayed"]), 1)
            self.assertEqual(len({b["receipt_id"] for b in bodies}), 1)
            self.assertEqual(self._chain_count_for_order("HTTP-RCP-CONC"), 1)
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)

    def test_cli_receipt_issue_replay_and_get_persist_across_invocations(self) -> None:
        import io
        import contextlib

        argv_common = [
            "--db-path", str(self.db_path),
            "receipt",
            "--order-id", "CLI-RCP-1",
            "--clerk", "CLK-CLI",
            "--instrument-tag", "INS-CLI-1",
            "--scope", "热工校准 0.1级 ISO17025",
            "--requested-at", REQ_AT,
            "--urgency", "EMERGENCY",
            "--now-epoch", str(FRESH_NOW),
            "--retest-rate", "0.03",
        ]
        buf1 = io.StringIO()
        with contextlib.redirect_stdout(buf1):
            rc1 = cli_main(argv_common)
        self.assertEqual(rc1, 0)
        first = json.loads(buf1.getvalue())
        self.assertIn("receipt_id", first)
        self.assertFalse(first["replayed"])

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = cli_main(argv_common)
        self.assertEqual(rc2, 0)
        second = json.loads(buf2.getvalue())
        self.assertTrue(second["replayed"])
        self.assertEqual(second["receipt_id"], first["receipt_id"])

        buf3 = io.StringIO()
        with contextlib.redirect_stdout(buf3):
            rc3 = cli_main(["--db-path", str(self.db_path), "receipt", "--get", "--order-id", "CLI-RCP-1"])
        self.assertEqual(rc3, 0)
        fetched = json.loads(buf3.getvalue())
        self.assertTrue(fetched["found"])
        self.assertEqual(fetched["receipt"]["receipt_id"], first["receipt_id"])

    def test_receipt_policy_defaults_load_from_repo_config(self) -> None:
        policy = load_receipt_policy()
        self.assertEqual(policy.acceptance_sla_seconds["EMERGENCY"], 900)
        self.assertEqual(policy.regular_arm, "control_baseline")
        loaded = ReceiptPolicy.from_dict(json.loads(self.policy_path.read_text(encoding="utf-8")))
        self.assertEqual(loaded.acceptance_sla_seconds["EMERGENCY"], 900)


if __name__ == "__main__":
    unittest.main()
