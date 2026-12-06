"""Shared between backfill_logic and verify_logic (avoids a circular import)."""
from datetime import datetime, timedelta, timezone

LEDGER_TABLE = "trades.gap_ledger"
LEDGER_COLUMNS = [
    "symbol", "layer", "from_id", "to_id", "status",
    "retry_count", "failure_reason", "run_id", "found_at",
]  # updated_at comes from the column DEFAULT

LAYERS = {
    "bronze": {"table": "trades.binance_agg_trades_bronze", "symbol_col": "s", "id_col": "a"},
    "silver": {"table": "trades.binance_agg_trades_silver", "symbol_col": "symbol",
               "id_col": "agg_trade_id"},
}

# "partial" is informational only (a range that was split): never active.
ACTIVE_STATUSES = ["open", "filled", "unfillable"]
MAX_RETRIES = 3  # failed attempts before a range becomes unfillable


def micros_to_datetime(micros):
    """Epoch microseconds -> UTC-aware datetime, exact (no float rounding).

    found_at is read as an epoch and written back as an aware datetime, so the
    value does not shift by the time zone difference between client and server.
    """
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)


def merge_ranges(ranges):
    """Joins touching ranges, e.g. gaps that were split by a chunk border."""
    merged = []
    for f, t in sorted(ranges):
        if merged and f <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], t))
        else:
            merged.append((f, t))
    return merged
