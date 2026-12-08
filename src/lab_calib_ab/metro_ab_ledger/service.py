"""Hash-chained SQLite ledger service with config_hash cache and atomic JSON export."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lab_calib_ab.calib_wal_db import LabWalStorage
from lab_calib_ab.metro_ab_ledger.contracts import (
    GENESIS_CHAIN_DIGEST,
    ChainAuditResult,
    LedgerExportReceipt,
    LedgerRecord,
    LedgerSummary,
    compute_chain_digest,
)


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class MetrologyAbLedger:
    """Persists SHA-256 hash-chained A/B routing & breaker events and exports atomically."""

    def __init__(self, storage: LabWalStorage, initial_config_hash: str = "bootstrap-v1") -> None:
        self.storage = storage
        self._lock = threading.RLock()
        self._config_hash = initial_config_hash
        self._summary_cache: dict[str, LedgerSummary] = {}

    @property
    def config_hash(self) -> str:
        with self._lock:
            return self._config_hash

    @property
    def cache_size(self) -> int:
        with self._lock:
            return len(self._summary_cache)

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        """Invalidate cached ledger summaries and optionally update tracked config_hash."""
        with self._lock:
            evicted = len(self._summary_cache)
            self._summary_cache.clear()
            if new_config_hash is not None:
                self._config_hash = str(new_config_hash)
            return evicted

    def _record_from_row(self, row: Any) -> LedgerRecord:
        return LedgerRecord(
            seq_id=int(row["seq_id"]),
            event_type=str(row["event_type"]),
            order_id=str(row["order_id"]),
            exp_code=str(row["exp_code"]),
            assigned_arm=str(row["assigned_arm"]),
            config_hash=str(row["config_hash"]),
            payload_json=str(row["payload_json"]),
            prev_digest=str(row["prev_digest"]),
            entry_digest=str(row["entry_digest"]),
            created_at=str(row["created_at"]),
        )

    def insert_event_in_tx(
        self,
        conn: sqlite3.Connection,
        event_type: str,
        order_id: str,
        exp_code: str,
        assigned_arm: str,
        config_hash: str,
        payload: dict[str, Any] | None = None,
        created_at: str | None = None,
    ) -> LedgerRecord:
        """Append a hash-chained row on a caller-owned BEGIN IMMEDIATE connection.

        The caller owns the surrounding transaction so the receipt row and the
        ledger row commit atomically, guaranteeing exactly one 分流台账 entry
        per order even under concurrent submission or disconnected retry.
        """
        payload_str = json.dumps(payload or {}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        entry_created_at = created_at or _now_utc_iso()
        tail = conn.execute(
            "SELECT entry_digest FROM calib_audit_chain ORDER BY seq_id DESC LIMIT 1;"
        ).fetchone()
        prev_digest = str(tail["entry_digest"]) if tail is not None else GENESIS_CHAIN_DIGEST
        entry_digest = compute_chain_digest(
            event_type=event_type,
            order_id=order_id,
            exp_code=exp_code,
            assigned_arm=assigned_arm,
            config_hash=config_hash,
            payload_json=payload_str,
            prev_digest=prev_digest,
        )
        cur = conn.execute(
            """
            INSERT INTO calib_audit_chain (
                event_type, order_id, exp_code, assigned_arm,
                config_hash, payload_json, prev_digest, entry_digest, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                event_type,
                order_id,
                exp_code,
                assigned_arm,
                config_hash,
                payload_str,
                prev_digest,
                entry_digest,
                entry_created_at,
            ),
        )
        return LedgerRecord(
            seq_id=int(cur.lastrowid),
            event_type=event_type,
            order_id=order_id,
            exp_code=exp_code,
            assigned_arm=assigned_arm,
            config_hash=config_hash,
            payload_json=payload_str,
            prev_digest=prev_digest,
            entry_digest=entry_digest,
            created_at=entry_created_at,
        )

    def get_record(self, seq_id: int) -> LedgerRecord | None:
        """Fetch a single chain record by primary key, or None when absent."""
        with self.storage.read_session() as conn:
            row = conn.execute(
                """
                SELECT seq_id, event_type, order_id, exp_code, assigned_arm,
                       config_hash, payload_json, prev_digest, entry_digest, created_at
                FROM calib_audit_chain WHERE seq_id = ?;
                """,
                (int(seq_id),),
            ).fetchone()
        return self._record_from_row(row) if row is not None else None

    def append_event(
        self,
        event_type: str,
        order_id: str,
        exp_code: str,
        assigned_arm: str,
        config_hash: str,
        payload: dict[str, Any] | None = None,
    ) -> LedgerRecord:
        """Append a new hash-chained record inside an immediate SQLite WAL transaction."""
        with self.storage.begin_immediate_tx() as conn:
            ledger_rec = self.insert_event_in_tx(
                conn,
                event_type=event_type,
                order_id=order_id,
                exp_code=exp_code,
                assigned_arm=assigned_arm,
                config_hash=config_hash,
                payload=payload,
            )
        with self._lock:
            self._summary_cache.clear()
        return ledger_rec

    def fetch_records(self, limit: int = 200, offset: int = 0) -> list[LedgerRecord]:
        if limit <= 0 or offset < 0:
            raise ValueError("limit must be > 0 and offset must be >= 0")
        with self.storage.read_session() as conn:
            rows = conn.execute(
                """
                SELECT seq_id, event_type, order_id, exp_code, assigned_arm,
                       config_hash, payload_json, prev_digest, entry_digest, created_at
                FROM calib_audit_chain
                ORDER BY seq_id ASC
                LIMIT ? OFFSET ?;
                """,
                (int(limit), int(offset)),
            ).fetchall()
        return [
            LedgerRecord(
                seq_id=int(r["seq_id"]),
                event_type=str(r["event_type"]),
                order_id=str(r["order_id"]),
                exp_code=str(r["exp_code"]),
                assigned_arm=str(r["assigned_arm"]),
                config_hash=str(r["config_hash"]),
                payload_json=str(r["payload_json"]),
                prev_digest=str(r["prev_digest"]),
                entry_digest=str(r["entry_digest"]),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]

    def verify_chain(self) -> ChainAuditResult:
        """Recompute every entry_digest from genesis to tip and report any chain break."""
        records = self.fetch_records(limit=100_000, offset=0)
        expected_prev = GENESIS_CHAIN_DIGEST
        broken: list[int] = []
        for rec in records:
            recomputed = compute_chain_digest(
                event_type=rec.event_type,
                order_id=rec.order_id,
                exp_code=rec.exp_code,
                assigned_arm=rec.assigned_arm,
                config_hash=rec.config_hash,
                payload_json=rec.payload_json,
                prev_digest=rec.prev_digest,
            )
            if rec.prev_digest != expected_prev or rec.entry_digest != recomputed:
                broken.append(rec.seq_id)
            expected_prev = rec.entry_digest
        head = records[-1].entry_digest if records else GENESIS_CHAIN_DIGEST
        return ChainAuditResult(
            intact=(len(broken) == 0),
            record_count=len(records),
            head_digest=head,
            broken_seq_ids=tuple(broken),
        )

    def summarize(self, config_hash: str | None = None) -> LedgerSummary:
        with self._lock:
            active_hash = config_hash or self._config_hash
            if config_hash is not None and config_hash != self._config_hash:
                self._summary_cache.clear()
                self._config_hash = config_hash
            cached = self._summary_cache.get(active_hash)
            if cached is not None:
                return LedgerSummary(
                    config_hash=cached.config_hash,
                    cache_hit=True,
                    total_records=cached.total_records,
                    breaker_trip_count=cached.breaker_trip_count,
                    arm_distribution=dict(cached.arm_distribution),
                )

        records = self.fetch_records(limit=100_000, offset=0)
        arm_counts: dict[str, int] = {}
        trip_count = 0
        for rec in records:
            arm_counts[rec.assigned_arm] = arm_counts.get(rec.assigned_arm, 0) + 1
            if rec.event_type == "BREAKER_TRIP":
                trip_count += 1
        summary = LedgerSummary(
            config_hash=active_hash,
            cache_hit=False,
            total_records=len(records),
            breaker_trip_count=trip_count,
            arm_distribution=arm_counts,
        )
        with self._lock:
            if active_hash == self._config_hash:
                self._summary_cache[active_hash] = summary
        return summary

    def export_atomic_json(self, destination: str | Path) -> LedgerExportReceipt:
        """Serialize hash-chained ledger atomically via same-dir temp file, fsync, and os.replace."""
        target = Path(destination)
        target.parent.mkdir(parents=True, exist_ok=True)
        audit = self.verify_chain()
        records = self.fetch_records(limit=100_000, offset=0)
        document = {
            "exported_at": _now_utc_iso(),
            "chain_audit": audit.to_dict(),
            "records": [rec.to_dict() for rec in records],
        }
        encoded = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode("utf-8")

        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                prefix=f".{target.name}.",
                suffix=".tmp",
                dir=str(target.parent),
                delete=False,
            ) as tmp_file:
                tmp_path = tmp_file.name
                tmp_file.write(encoded)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, target)
            tmp_path = None
        finally:
            if tmp_path is not None and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

        return LedgerExportReceipt(
            output_path=str(target),
            record_count=len(records),
            chain_intact=audit.intact,
            bytes_written=len(encoded),
            head_digest=audit.head_digest,
        )
