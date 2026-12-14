#!/usr/bin/env python3
"""03. Dirty JSONL ingestion with dead-letter quarantine and idempotent upsert.

Demonstrates how production Python ingestion differs from happy-path scripts:
- Malformed JSON lines, missing required fields, and invalid numeric amounts
  are routed to a quarantine list with line numbers and structured reasons
  instead of crashing the entire batch or silently disappearing.
- Currency amounts are parsed with Decimal (never float) to avoid binary
  rounding drift.
- Each valid record derives a deterministic SHA-256 idempotency key so
  replaying the exact same batch twice leaves the sink in an identical state.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import json


@dataclass(frozen=True)
class CleanOrderEvent:
    idempotency_key: str
    order_id: str
    account_id: int
    amount_usd: Decimal
    status: str
    event_ts: str


@dataclass(frozen=True)
class QuarantineRecord:
    line_number: int
    raw_line: str
    reason: str


ALLOWED_STATUSES = frozenset({"pending", "captured", "refunded"})


def compute_idempotency_key(order_id: str, status: str, event_ts: str) -> str:
    """Deterministic SHA-256 over the natural event grain (order_id, status, event_ts)."""
    canonical = json.dumps([order_id, status, event_ts], separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def parse_jsonl_record(line: str) -> tuple[CleanOrderEvent | None, str | None]:
    """Validate and coerce one JSONL line. Returns (event, None) or (None, reason)."""
    try:
        payload = json.loads(line)
    except json.JSONDecodeError as exc:
        return None, f"invalid_json: {exc.msg}"

    if not isinstance(payload, dict):
        return None, "payload_not_object"

    order_id = payload.get("order_id")
    if not isinstance(order_id, str) or not order_id.strip():
        return None, "missing_or_invalid_order_id"
    order_id = order_id.strip()

    raw_account = payload.get("account_id")
    if isinstance(raw_account, (bool, float)) or raw_account is None:
        return None, "missing_or_invalid_account_id"
    try:
        account_id = int(raw_account)
    except (TypeError, ValueError):
        return None, "invalid_account_id"
    if account_id <= 0:
        return None, "non_positive_account_id"

    raw_amount = payload.get("amount_usd")
    if isinstance(raw_amount, bool) or raw_amount is None:
        return None, "missing_amount_usd"
    try:
        amount_usd = Decimal(str(raw_amount).strip())
    except InvalidOperation:
        return None, "invalid_amount_usd"
    if not amount_usd.is_finite() or amount_usd < Decimal("0"):
        return None, "negative_or_non_finite_amount"

    status = payload.get("status")
    if not isinstance(status, str) or status.strip().lower() not in ALLOWED_STATUSES:
        return None, "invalid_status"
    status = status.strip().lower()

    event_ts = payload.get("event_ts")
    if not isinstance(event_ts, str) or not event_ts.strip():
        return None, "missing_event_ts"
    event_ts = event_ts.strip()

    key = compute_idempotency_key(order_id, status, event_ts)
    return (
        CleanOrderEvent(
            idempotency_key=key,
            order_id=order_id,
            account_id=account_id,
            amount_usd=amount_usd.quantize(Decimal("0.01")),
            status=status,
            event_ts=event_ts,
        ),
        None,
    )


class NaiveAppendSink:
    """BUGGY: appends blindly on retry, duplicating revenue."""

    def __init__(self) -> None:
        self.rows: list[CleanOrderEvent] = []

    def write(self, event: CleanOrderEvent) -> None:
        self.rows.append(event)


class IdempotentUpsertSink:
    """Keyed by deterministic idempotency_key so retries overwrite in place."""

    def __init__(self) -> None:
        self.rows_by_key: dict[str, CleanOrderEvent] = {}

    def upsert(self, event: CleanOrderEvent) -> None:
        self.rows_by_key[event.idempotency_key] = event

    def total_captured_usd(self) -> Decimal:
        return sum(
            (row.amount_usd for row in self.rows_by_key.values() if row.status == "captured"),
            start=Decimal("0.00"),
        )


def run_batch(
    lines: Iterable[str],
    sink: IdempotentUpsertSink,
) -> tuple[int, list[QuarantineRecord]]:
    """Ingest a JSONL batch, upserting valid rows and quarantining invalid rows."""
    accepted = 0
    quarantined: list[QuarantineRecord] = []

    for line_no, raw in enumerate(lines, start=1):
        stripped = raw.strip()
        if not stripped:
            continue
        event, err = parse_jsonl_record(stripped)
        if err is not None or event is None:
            quarantined.append(QuarantineRecord(line_no, stripped, err or "unknown_error"))
            continue
        sink.upsert(event)
        accepted += 1

    return accepted, quarantined


def main() -> None:
    dirty_batch = [
        '{"order_id": "ord-100", "account_id": "42", "amount_usd": "19.99", "status": "CAPTURED", "event_ts": "2026-11-01T10:00:00Z"}',
        '{"order_id": "ord-101", "account_id": 43, "amount_usd": 5.5, "status": "pending", "event_ts": "2026-11-01T10:01:00Z"}',
        '{"order_id": "ord-102", "account_id": 44, "amount_usd": "100.00", "status": "captured", "event_ts": "2026-11-01T10:02:00Z"}',
        # Duplicate inside the same batch (producer retry):
        '{"order_id": "ord-100", "account_id": 42, "amount_usd": "19.99", "status": "captured", "event_ts": "2026-11-01T10:00:00Z"}',
        # Dirty records that must be quarantined:
        '{"order_id": "ord-bad-json"',
        '{"order_id": "", "account_id": 45, "amount_usd": "10.00", "status": "captured", "event_ts": "2026-11-01T10:03:00Z"}',
        '{"order_id": "ord-103", "account_id": 46, "amount_usd": "-5.00", "status": "captured", "event_ts": "2026-11-01T10:04:00Z"}',
        '{"order_id": "ord-104", "account_id": true, "amount_usd": "12.00", "status": "captured", "event_ts": "2026-11-01T10:05:00Z"}',
        '{"order_id": "ord-105", "account_id": 47, "amount_usd": "12.00", "status": "shipped", "event_ts": "2026-11-01T10:06:00Z"}',
        '{"order_id": "ord-106", "account_id": 42.9, "amount_usd": "12.00", "status": "captured", "event_ts": "2026-11-01T10:07:00Z"}',
    ]

    # 0. Prove JSON-array idempotency encoding prevents delimiter-collision spoofing.
    assert compute_idempotency_key("a|b", "captured", "2026-11-01T10:00:00Z") != (
        compute_idempotency_key("a", "b|captured", "2026-11-01T10:00:00Z")
    )

    # 1. Prove naive append sink duplicates rows across an in-batch retry + batch replay.
    naive_sink = NaiveAppendSink()
    for _ in range(2):
        for line in dirty_batch:
            event, err = parse_jsonl_record(line)
            if err is None and event is not None:
                naive_sink.write(event)
    assert len(naive_sink.rows) == 8, "Naive append sink duplicated valid rows on retry"

    # 2. Run idempotent pipeline once and check exact accepted + quarantined counts.
    sink = IdempotentUpsertSink()
    accepted_run1, quarantined_run1 = run_batch(dirty_batch, sink)
    assert accepted_run1 == 4  # 3 distinct valid events + 1 in-batch retry
    assert len(sink.rows_by_key) == 3
    assert sink.total_captured_usd() == Decimal("119.99")
    assert quarantined_run1[0].reason.startswith("invalid_json:")
    assert [q.reason for q in quarantined_run1[1:]] == [
        "missing_or_invalid_order_id",
        "negative_or_non_finite_amount",
        "missing_or_invalid_account_id",
        "invalid_status",
        "missing_or_invalid_account_id",
    ]
    assert [q.line_number for q in quarantined_run1] == [5, 6, 7, 8, 9, 10]

    snapshot_after_run1 = dict(sink.rows_by_key)

    # 3. Replay the exact same batch a second time: sink state must be byte-for-byte identical.
    accepted_run2, quarantined_run2 = run_batch(dirty_batch, sink)
    assert accepted_run2 == 4
    assert len(quarantined_run2) == 6
    assert sink.rows_by_key == snapshot_after_run1
    assert len(sink.rows_by_key) == 3
    assert sink.total_captured_usd() == Decimal("119.99")


if __name__ == "__main__":
    main()
