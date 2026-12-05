"""Verification logic against a real ClickHouse (Docker), in the order of the DAG tasks.

Real: ClickHouse, every SQL of verify_logic (argMax over the ledger, HAVING by alias,
now64 arithmetic, Array parameters, the alert sub-query), the watermark read from
backfill_state, bronze bounds.
Not used: Airflow (the steps are called directly, like the DAG tasks do), Kafka, Binance
(the verification never calls Binance).

Run only these:      pytest -m integration
Run all but these:   pytest -m "not integration"

The extra tables (silver, gap_ledger, verify_state) are created here, on top of the `ch`
fixture of conftest.py (bronze and backfill_state). Align the DDL with the real one.
"""
import time
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from airflow.dags import backfill_logic, verify_logic

from backfill_fakes import BRONZE_COLUMNS, BRONZE_TABLE, bronze_row

pytestmark = pytest.mark.integration

SYMBOL = "BTCUSDT"
SYMBOLS = ["btcusdt"]  # as the DAG passes them; verify_logic upper-cases
SILVER_TABLE = "trades.binance_agg_trades_silver"
SILVER_COLUMNS = [
    "event_type", "event_time", "symbol", "agg_trade_id", "price", "quantity",
    "first_trade_id", "last_trade_id", "trade_time", "is_buyer_maker", "is_best_match",
]

DDL = [
    """
    CREATE TABLE IF NOT EXISTS trades.binance_agg_trades_silver
    (
        event_type       LowCardinality(String),
        event_time       DateTime64(3, 'UTC'),
        symbol           LowCardinality(String),
        agg_trade_id     Int64,
        price            Decimal64(8),
        quantity         Decimal64(8),
        first_trade_id   Int64,
        last_trade_id    Int64,
        trade_time       DateTime64(3, 'UTC'),
        is_buyer_maker   Bool,
        is_best_match    Bool,
        ingested_at      DateTime64(3, 'UTC') DEFAULT now64(3)
    )
    ENGINE = MergeTree
    PARTITION BY toYYYYMMDD(trade_time)
    ORDER BY (symbol, trade_time)
    """,
    """
    CREATE TABLE IF NOT EXISTS trades.gap_ledger
    (
        symbol          LowCardinality(String),
        layer           LowCardinality(String),
        from_id         Int64,
        to_id           Int64,
        status          LowCardinality(String),
        retry_count     UInt16 DEFAULT 0,
        failure_reason  String DEFAULT '',
        run_id          String,
        found_at        DateTime64(6),
        updated_at      DateTime64(6) DEFAULT now64(6)
    )
    ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY (symbol, layer, from_id, to_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS trades.verify_state
    (
        symbol              LowCardinality(String),
        run_id              String,
        from_id             Int64,
        to_id               Int64,
        verified_up_to_id   Int64,
        bronze_uniq         UInt64,
        bronze_expected     UInt64,
        silver_uniq         UInt64,
        silver_expected     UInt64,
        bronze_gap_ranges   UInt32,
        silver_gap_ranges   UInt32,
        ranges_closed       UInt32,
        ranges_reopened     UInt32,
        updated_at          DateTime64(6) DEFAULT now64(6)
    )
    ENGINE = MergeTree
    ORDER BY (symbol, updated_at)
    """,
]


# ---------- fixtures and helpers ----------

@pytest.fixture
def vch(ch):
    """`ch` (empty bronze and backfill_state) plus empty silver, ledger and state tables."""
    for ddl in DDL:
        ch.command(ddl)
    for table in (SILVER_TABLE, "trades.gap_ledger", "trades.verify_state"):
        ch.command(f"TRUNCATE TABLE {table}")
    return ch


def silver_row(symbol, a, t_ms):
    t = datetime.fromtimestamp(t_ms / 1000, tz=timezone.utc)
    return ["aggTrade", t, symbol, a, Decimal("1.0"), Decimal("2.0"), a, a, t, False, True]


def ids_without(first, last, *missing):
    """Ids first..last minus the given inclusive (from, to) ranges."""
    skip = set()
    for f, t in missing:
        skip |= set(range(f, t + 1))
    return [i for i in range(first, last + 1) if i not in skip]


def seed(ch, bronze=(), silver=(), symbol=SYMBOL):
    # trades are 1 h old, so they are outside the 5 min safety margin
    base_ms = int(time.time() * 1000) - 3_600_000
    if bronze:
        ch.insert(BRONZE_TABLE, [bronze_row(symbol, i, base_ms + i) for i in bronze],
                  column_names=BRONZE_COLUMNS)
    if silver:
        ch.insert(SILVER_TABLE, [silver_row(symbol, i, base_ms + i) for i in silver],
                  column_names=SILVER_COLUMNS)


def set_watermark(ch, watermark, symbol=SYMBOL):
    ch.insert("trades.backfill_state", [[symbol, watermark, "backfill", 0, 0]],
              column_names=backfill_logic.STATE_COLUMNS)


def put_ledger(ch, layer, f, t, status, retries=0, age_sec=0, found_hours=0, symbol=SYMBOL):
    """Writes one ledger version; the times are computed by ClickHouse itself."""
    ch.command(
        "INSERT INTO trades.gap_ledger "
        "(symbol, layer, from_id, to_id, status, retry_count, failure_reason, run_id, "
        "found_at, updated_at) "
        "SELECT {symbol:String}, {layer:String}, {f:Int64}, {t:Int64}, {status:String}, "
        "{retries:UInt16}, '', 'seed', "
        "now64(6) - toIntervalHour({found_hours:UInt32}), "
        "now64(6) - toIntervalSecond({age:UInt32})",
        parameters={"symbol": symbol, "layer": layer, "f": f, "t": t, "status": status,
                    "retries": retries, "found_hours": found_hours, "age": age_sec},
    )


def ledger(ch, symbol=SYMBOL):
    """{(layer, from_id, to_id): (status, retry_count, failure_reason)} - latest versions."""
    rows = ch.query(
        """
        SELECT layer, from_id, to_id,
               argMax(status, updated_at), argMax(retry_count, updated_at),
               argMax(failure_reason, updated_at)
        FROM trades.gap_ledger
        WHERE symbol = {s:String}
        GROUP BY layer, from_id, to_id
        """,
        parameters={"s": symbol},
    ).result_rows
    return {(layer, f, t): (st, retries, reason) for layer, f, t, st, retries, reason in rows}


def state_rows(ch):
    return ch.query(
        "SELECT symbol, from_id, to_id, verified_up_to_id, bronze_uniq, bronze_expected, "
        "silver_uniq, silver_expected, bronze_gap_ranges, silver_gap_ranges, "
        "ranges_closed, ranges_reopened FROM trades.verify_state ORDER BY updated_at"
    ).result_rows


def run_verify(ch, run_id="verify-1", max_ids=0):
    """One DAG run: the same steps in the same order as the DAG tasks."""
    stats = verify_logic.recheck_filled(ch, SYMBOLS, run_id)
    ranges = verify_logic.plan_ranges(ch, SYMBOLS, max_ids)
    results = verify_logic.find_gaps(ch, ranges)
    written = verify_logic.write_ledger(ch, SYMBOLS, results, run_id)
    state = verify_logic.write_state(ch, results, stats, run_id)
    return SimpleNamespace(stats=stats, ranges=ranges, results=results,
                           written=written, state=state)


# ---------- gap detection, ledger and marker ----------

def test_gaps_in_both_layers_go_to_the_ledger_and_marker_reaches_the_watermark(vch):
    seed(vch, bronze=ids_without(1, 100, (21, 30), (61, 65)),
         silver=ids_without(1, 100, (41, 45), (61, 65)))
    set_watermark(vch, 100)

    run = run_verify(vch)

    assert run.ranges == [{"symbol": SYMBOL, "from_id": 1, "to_id": 100}]
    assert run.written == {"written": 4}
    assert ledger(vch) == {
        ("bronze", 21, 30): ("open", 0, ""),
        ("bronze", 61, 65): ("open", 0, ""),
        ("silver", 41, 45): ("open", 0, ""),
        ("silver", 61, 65): ("open", 0, ""),
    }
    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {SYMBOL: 100}
    # bronze 100-15=85 ids, silver 100-10=90 ids, two gap ranges per layer
    assert state_rows(vch) == [(SYMBOL, 1, 100, 100, 85, 100, 90, 100, 2, 2, 0, 0)]


def test_second_run_has_nothing_to_do(vch):
    seed(vch, bronze=ids_without(1, 100, (21, 30)), silver=range(1, 101))
    set_watermark(vch, 100)
    run_verify(vch, "verify-1")

    run = run_verify(vch, "verify-2")

    assert run.ranges == [] and run.written == {"written": 0}
    assert len(state_rows(vch)) == 1
    assert len(ledger(vch)) == 1


def test_complete_data_writes_no_ledger_rows_but_moves_the_marker(vch):
    seed(vch, bronze=range(1, 101), silver=range(1, 101))
    set_watermark(vch, 100)

    run = run_verify(vch)

    assert run.written == {"written": 0}
    assert ledger(vch) == {}
    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {SYMBOL: 100}


def test_marker_never_goes_past_the_watermark(vch):
    seed(vch, bronze=ids_without(1, 100, (70, 80)), silver=range(1, 101))
    set_watermark(vch, 60)  # the backfill has confirmed only up to 60

    run_verify(vch)

    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {SYMBOL: 60}
    assert ledger(vch) == {}  # the gap above the watermark is not in scope yet


def test_next_run_continues_from_the_marker_when_the_watermark_moves(vch):
    seed(vch, bronze=ids_without(1, 100, (70, 80)), silver=range(1, 101))
    set_watermark(vch, 60)
    run_verify(vch, "verify-1")

    set_watermark(vch, 100)
    run = run_verify(vch, "verify-2")

    assert run.ranges == [{"symbol": SYMBOL, "from_id": 61, "to_id": 100}]
    assert ledger(vch) == {("bronze", 70, 80): ("open", 0, "")}
    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {SYMBOL: 100}
    assert [r[3] for r in state_rows(vch)] == [60, 100]


def test_id_cap_is_continued_by_the_following_runs(vch):
    seed(vch, bronze=range(1, 101), silver=range(1, 101))
    set_watermark(vch, 100)

    markers = []
    for n in range(4):
        run_verify(vch, f"verify-{n}", max_ids=40)
        markers.append(verify_logic.fetch_verified(vch, [SYMBOL])[SYMBOL])

    assert markers == [40, 80, 100, 100]
    assert [(r[1], r[2]) for r in state_rows(vch)] == [(1, 40), (41, 80), (81, 100)]


def test_symbol_without_watermark_is_not_verified(vch):
    seed(vch, bronze=range(1, 101), silver=range(1, 101))  # no backfill_state row

    run = run_verify(vch)

    assert run.ranges == []
    assert state_rows(vch) == []


def test_first_run_with_late_silver_reports_a_silver_gap_from_the_oldest_bronze_id(vch):
    # Documents CURRENT behavior: the first run starts at the oldest bronze id, so a
    # silver table that started later gets one big leading gap in the ledger.
    seed(vch, bronze=range(1, 51), silver=range(21, 51))
    set_watermark(vch, 50)

    run_verify(vch)

    assert ledger(vch) == {("silver", 1, 20): ("open", 0, "")}


def test_rerun_after_failed_state_write_keeps_a_status_changed_by_the_backfill(vch):
    seed(vch, bronze=ids_without(1, 100, (21, 30)), silver=range(1, 101))
    set_watermark(vch, 100)

    # first run crashes after write_ledger: the marker is never written
    ranges = verify_logic.plan_ranges(vch, SYMBOLS)
    results = verify_logic.find_gaps(vch, ranges)
    verify_logic.write_ledger(vch, SYMBOLS, results, "verify-1")
    assert ledger(vch) == {("bronze", 21, 30): ("open", 0, "")}
    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {}

    # meanwhile the backfill marks the range filled
    put_ledger(vch, "bronze", 21, 30, "filled")

    run = run_verify(vch, "verify-2")

    assert ledger(vch) == {("bronze", 21, 30): ("filled", 0, "")}  # not reset to open
    assert run.written == {"written": 0}
    assert verify_logic.fetch_verified(vch, [SYMBOL]) == {SYMBOL: 100}


# ---------- recheck of filled ranges ----------

def test_recheck_closes_a_complete_range_and_keeps_found_at(vch):
    seed(vch, bronze=range(1, 101))
    put_ledger(vch, "bronze", 21, 30, "filled", age_sec=3600, found_hours=5)
    found_before = verify_logic.fetch_ledger(vch, [SYMBOL], ["filled"])[0]["found_at"]

    stats = verify_logic.recheck_filled(vch, SYMBOLS, "verify-1")

    assert stats == {SYMBOL: {"closed": 1, "reopened": 0}}
    assert ledger(vch) == {("bronze", 21, 30): ("closed", 0, "")}
    assert verify_logic.fetch_ledger(vch, [SYMBOL], ["closed"])[0]["found_at"] == found_before


def test_recheck_reopens_an_incomplete_range_with_retry_and_reason(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)))
    put_ledger(vch, "bronze", 21, 30, "filled", age_sec=3600)

    stats = verify_logic.recheck_filled(vch, SYMBOLS, "verify-1")

    assert stats == {SYMBOL: {"closed": 0, "reopened": 1}}
    status, retries, reason = ledger(vch)[("bronze", 21, 30)]
    assert (status, retries) == ("open", 1)
    assert reason == "still_missing_after_fill: 2 ids in 1 ranges"


def test_range_becomes_unfillable_after_the_retry_limit(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)))
    key = ("bronze", 21, 30)
    put_ledger(vch, *key, "filled")

    seen = []
    for _ in range(3):
        verify_logic.recheck_filled(vch, SYMBOLS, "verify-1", max_retries=3, grace_sec=0)
        status, retries, _ = ledger(vch)[key]
        seen.append((status, retries))
        if status == "open":  # the backfill "fills" it again, the ids still do not arrive
            put_ledger(vch, *key, "filled", retries=retries)

    assert seen == [("open", 1), ("open", 2), ("unfillable", 3)]


def test_recently_filled_range_is_left_alone(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)))
    put_ledger(vch, "bronze", 21, 30, "filled", age_sec=60)  # inside the 10 min grace

    stats = verify_logic.recheck_filled(vch, SYMBOLS, "verify-1")

    assert stats == {}
    assert ledger(vch) == {("bronze", 21, 30): ("filled", 0, "")}


def test_recheck_ignores_ranges_that_are_not_filled(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)))
    for status, f in (("open", 1), ("closed", 11), ("unfillable", 21)):
        put_ledger(vch, "bronze", f, f + 9, status, age_sec=3600)

    stats = verify_logic.recheck_filled(vch, SYMBOLS, "verify-1")

    assert stats == {}
    assert ledger(vch) == {
        ("bronze", 1, 10): ("open", 0, ""),
        ("bronze", 11, 20): ("closed", 0, ""),
        ("bronze", 21, 30): ("unfillable", 0, ""),
    }


def test_recheck_looks_only_at_the_layer_of_the_range(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)), silver=range(1, 101))
    put_ledger(vch, "silver", 21, 30, "filled", age_sec=3600)  # complete in silver

    verify_logic.recheck_filled(vch, SYMBOLS, "verify-1")

    assert ledger(vch) == {("silver", 21, 30): ("closed", 0, "")}


def test_closed_and_reopened_counts_land_in_verify_state(vch):
    seed(vch, bronze=ids_without(1, 100, (25, 26)), silver=range(1, 101))
    put_ledger(vch, "silver", 21, 30, "filled", age_sec=3600)  # complete -> closed
    put_ledger(vch, "bronze", 21, 30, "filled", age_sec=3600)  # incomplete -> reopened
    set_watermark(vch, 100)

    run_verify(vch)

    row = state_rows(vch)[0]
    assert (row[-2], row[-1]) == (1, 1)


# ---------- alert ----------

def seed_alert_ledger(ch):
    put_ledger(ch, "bronze", 1, 10, "open", found_hours=5)  # open for too long: counted
    put_ledger(ch, "bronze", 20, 30, "open", found_hours=0)  # fresh: not counted
    put_ledger(ch, "bronze", 40, 44, "unfillable")  # counted
    put_ledger(ch, "bronze", 50, 60, "filled", found_hours=9)  # not counted
    put_ledger(ch, "bronze", 70, 80, "closed", found_hours=9)  # not counted


def test_problem_summary_counts_unfillable_and_long_open_ranges(vch):
    seed_alert_ledger(vch)

    summary = verify_logic.fetch_problem_summary(vch, [SYMBOL], hours=3)

    assert {status: (ranges, ids) for status, ranges, ids in summary} == {
        "open": (1, 10),
        "unfillable": (1, 5),
    }


def test_problem_summary_is_empty_when_all_is_fine(vch):
    put_ledger(vch, "bronze", 20, 30, "open", found_hours=0)
    put_ledger(vch, "bronze", 50, 60, "closed", found_hours=9)

    assert verify_logic.fetch_problem_summary(vch, [SYMBOL], hours=3) == []


def test_closed_range_is_no_longer_a_problem(vch):
    put_ledger(vch, "bronze", 1, 10, "open", found_hours=5)
    put_ledger(vch, "bronze", 1, 10, "closed", found_hours=5)  # newer version of the same key

    assert verify_logic.fetch_problem_summary(vch, [SYMBOL], hours=3) == []


def test_send_alert_posts_the_message_when_there_are_problems(vch):
    seed_alert_ledger(vch)
    post = MagicMock()

    message = verify_logic.send_alert(vch, SYMBOLS, "http://hook", post=post)

    assert "unfillable" in message and "open" in message
    post.assert_called_once()
    assert post.call_args.kwargs["json"] == {"text": message}


def test_send_alert_is_silent_when_there_are_no_problems(vch):
    post = MagicMock()

    assert verify_logic.send_alert(vch, SYMBOLS, "http://hook", post=post) is None
    post.assert_not_called()
