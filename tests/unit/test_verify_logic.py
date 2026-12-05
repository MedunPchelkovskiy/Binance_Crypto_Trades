import logging
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
import requests

from airflow.dags import verify_logic
from airflow.dags.verify_logic import (
    build_gap_rows, build_state_rows, compute_verify_ranges, count_unique, decide_recheck,
    fetch_ledger, fetch_problem_summary, fetch_verified, find_gaps, format_alert, is_covered,
    ledger_row, merge_ranges, plan_ranges, recheck_filled, scan_layer, send_alert,
    write_ledger, write_state, STATE_COLUMNS, LEDGER_COLUMNS,
)

FOUND = datetime(2026, 1, 1, tzinfo=timezone.utc)
NOW = datetime(2026, 1, 2, tzinfo=timezone.utc)


# ---------- helpers ----------

def led(symbol="BTCUSDT", layer="bronze", f=1, t=10, status="open", retries=0):
    """Ledger row as returned by fetch_ledger."""
    return {"symbol": symbol, "layer": layer, "from_id": f, "to_id": t,
            "status": status, "retries": retries, "found_at": FOUND}


def result(symbol="BTCUSDT", f=1, t=100, bronze_gaps=(), silver_gaps=()):
    """One item of find_gaps output."""
    return {"symbol": symbol, "from_id": f, "to_id": t,
            "bronze_uniq": 100, "bronze_expected": 100,
            "silver_uniq": 100, "silver_expected": 100,
            "bronze_gaps": list(bronze_gaps), "silver_gaps": list(silver_gaps)}


def patch_layers(monkeypatch, bronze=(), silver=()):
    """Replaces the two SQL reads of scan_layer with in-memory id sets."""
    data = {"bronze": set(bronze), "silver": set(silver)}

    def count(client, layer, symbol, f, t):
        return len([i for i in data[layer] if f <= i <= t])

    fetch = MagicMock(side_effect=lambda client, layer, symbol, f, t:
                      sorted(i for i in data[layer] if f <= i <= t))
    monkeypatch.setattr(verify_logic, "count_unique", count)
    monkeypatch.setattr(verify_logic, "fetch_ids", fetch)
    return fetch


def client_with_rows(*rows):
    c = MagicMock()
    c.query.return_value = MagicMock(result_rows=list(rows))
    return c


def inserted(client):
    """(table, rows, column_names) of the single insert."""
    client.insert.assert_called_once()
    call = client.insert.call_args
    return call.args[0], call.args[1], call.kwargs["column_names"]


# ---------- merge_ranges ----------

def test_merge_touching_ranges():
    assert merge_ranges([(1, 3), (4, 6)]) == [(1, 6)]


def test_merge_keeps_separate_ranges():
    assert merge_ranges([(1, 3), (5, 6)]) == [(1, 3), (5, 6)]


def test_merge_unsorted_and_overlapping():
    assert merge_ranges([(8, 9), (1, 5), (4, 7)]) == [(1, 9)]


def test_merge_empty():
    assert merge_ranges([]) == []


# ---------- is_covered ----------

def test_covered_by_larger_range():
    assert is_covered([led(f=1, t=100)], "BTCUSDT", "bronze", 10, 20)


def test_covered_by_exact_range():
    assert is_covered([led(f=10, t=20)], "BTCUSDT", "bronze", 10, 20)


def test_partially_overlapping_range_does_not_cover():
    assert not is_covered([led(f=15, t=30)], "BTCUSDT", "bronze", 10, 20)


def test_other_layer_or_symbol_does_not_cover():
    existing = [led(f=1, t=100)]
    assert not is_covered(existing, "BTCUSDT", "silver", 10, 20)
    assert not is_covered(existing, "ETHUSDT", "bronze", 10, 20)


def test_nothing_covers_with_empty_ledger():
    assert not is_covered([], "BTCUSDT", "bronze", 1, 2)


# ---------- compute_verify_ranges ----------

def test_first_run_starts_at_oldest_bronze_id():
    r = compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (100, 900)}, {"BTCUSDT": 500}, {})
    assert r == [{"symbol": "BTCUSDT", "from_id": 100, "to_id": 500}]


def test_next_run_continues_after_verified_marker():
    r = compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (100, 900)},
                              {"BTCUSDT": 500}, {"BTCUSDT": 300})
    assert r == [{"symbol": "BTCUSDT", "from_id": 301, "to_id": 500}]


def test_nothing_new_behind_watermark_is_skipped():
    r = compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (100, 900)},
                              {"BTCUSDT": 500}, {"BTCUSDT": 500})
    assert r == []


def test_symbol_without_watermark_is_skipped():
    assert compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (1, 10)}, {}, {}) == []


def test_symbol_without_bronze_data_is_skipped():
    assert compute_verify_ranges(["BTCUSDT"], {}, {"BTCUSDT": 10}, {}) == []


def test_max_ids_caps_the_range_end():
    r = compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (1, 9999)},
                              {"BTCUSDT": 5000}, {}, max_ids=100)
    assert r == [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 100}]


def test_max_ids_does_not_extend_past_watermark():
    r = compute_verify_ranges(["BTCUSDT"], {"BTCUSDT": (1, 9999)},
                              {"BTCUSDT": 50}, {}, max_ids=100)
    assert r[0]["to_id"] == 50


def test_symbols_are_independent():
    r = compute_verify_ranges(
        ["A", "B"], {"A": (1, 10), "B": (1, 10)}, {"A": 10, "B": 5}, {"A": 10, "B": 2}
    )
    assert r == [{"symbol": "B", "from_id": 3, "to_id": 5}]


# ---------- decide_recheck ----------

def test_complete_range_is_closed_and_keeps_retries():
    assert decide_recheck(1, []) == ("closed", 1, "")


def test_incomplete_range_goes_back_to_open_with_retry():
    status, retries, reason = decide_recheck(0, [(5, 6), (9, 9)])
    assert (status, retries) == ("open", 1)
    assert "3 ids in 2 ranges" in reason


def test_incomplete_range_becomes_unfillable_at_retry_limit():
    assert decide_recheck(2, [(5, 6)], max_retries=3)[:2] == ("unfillable", 3)


def test_incomplete_range_below_limit_stays_open():
    assert decide_recheck(1, [(5, 6)], max_retries=3)[:2] == ("open", 2)


# ---------- row builders ----------

def test_ledger_row_matches_columns_and_keeps_found_at():
    row = ledger_row(led(f=5, t=9), "closed", 2, "", "run-1")
    assert row == ["BTCUSDT", "bronze", 5, 9, "closed", 2, "", "run-1", FOUND]
    assert len(row) == len(LEDGER_COLUMNS)


def test_build_gap_rows_both_layers_as_open():
    rows = build_gap_rows([result(bronze_gaps=[(3, 5)], silver_gaps=[(7, 7), (9, 9)])],
                          [], "run-1", NOW)
    assert rows == [
        ["BTCUSDT", "bronze", 3, 5, "open", 0, "", "run-1", NOW],
        ["BTCUSDT", "silver", 7, 7, "open", 0, "", "run-1", NOW],
        ["BTCUSDT", "silver", 9, 9, "open", 0, "", "run-1", NOW],
    ]


def test_build_gap_rows_skips_gaps_already_in_ledger():
    existing = [led(layer="bronze", f=1, t=100, status="filled")]
    rows = build_gap_rows([result(bronze_gaps=[(3, 5)], silver_gaps=[(3, 5)])],
                          existing, "run-1", NOW)
    assert [r[1] for r in rows] == ["silver"]


def test_build_gap_rows_no_gaps():
    assert build_gap_rows([result()], [], "run-1", NOW) == []


def test_build_state_rows_marker_is_range_end():
    rows = build_state_rows([result(f=11, t=200, bronze_gaps=[(20, 25)])],
                            {"BTCUSDT": {"closed": 2, "reopened": 1}}, "run-1")
    assert rows == [["BTCUSDT", "run-1", 11, 200, 200, 100, 100, 100, 100, 1, 0, 2, 1]]
    assert len(rows[0]) == len(STATE_COLUMNS)


def test_build_state_rows_without_recheck_stats_uses_zeros():
    row = build_state_rows([result()], {}, "run-1")[0]
    assert row[-2:] == [0, 0]


def test_build_state_rows_empty():
    assert build_state_rows([], {}, "run-1") == []


# ---------- format_alert ----------

def test_format_alert_no_problems_returns_none():
    assert format_alert([]) is None


def test_format_alert_lists_statuses_and_counts():
    msg = format_alert([("unfillable", 2, 15), ("open", 1, 4)], hours=3)
    assert "unfillable: 2 ranges, 15 ids" in msg
    assert "open: 1 ranges, 4 ids" in msg
    assert "3h" in msg


# ---------- count_unique / fetch_ids wiring ----------

def test_count_unique_returns_value_and_passes_params():
    c = client_with_rows((7,))
    assert count_unique(c, "bronze", "BTCUSDT", 1, 10) == 7
    assert c.query.call_args.kwargs["parameters"] == {"symbol": "BTCUSDT", "from_id": 1, "to_id": 10}


def test_count_unique_uses_layer_table_and_columns():
    c = client_with_rows((0,))
    count_unique(c, "silver", "BTCUSDT", 1, 10)
    sql = c.query.call_args.args[0]
    assert "binance_agg_trades_silver" in sql and "agg_trade_id" in sql and "uniqExact" in sql

    c = client_with_rows((0,))
    count_unique(c, "bronze", "BTCUSDT", 1, 10)
    sql = c.query.call_args.args[0]
    assert "binance_agg_trades_bronze" in sql and "uniqExact(a)" in sql


def test_fetch_ids_returns_flat_list():
    c = client_with_rows((1,), (2,), (5,))
    assert verify_logic.fetch_ids(c, "silver", "BTCUSDT", 1, 5) == [1, 2, 5]


# ---------- scan_layer ----------

def test_scan_no_gaps_makes_no_exact_scan(monkeypatch):
    fetch = patch_layers(monkeypatch, bronze=range(1, 11))
    res = scan_layer(None, "bronze", "BTCUSDT", 1, 10, chunk_size=4)
    assert res == {"uniq": 10, "expected": 10, "gaps": []}
    fetch.assert_not_called()


def test_scan_inner_gap(monkeypatch):
    patch_layers(monkeypatch, bronze=[1, 2, 6, 7, 8, 9, 10])
    assert scan_layer(None, "bronze", "BTCUSDT", 1, 10)["gaps"] == [(3, 5)]


def test_scan_leading_gap(monkeypatch):
    patch_layers(monkeypatch, bronze=range(5, 11))
    assert scan_layer(None, "bronze", "BTCUSDT", 1, 10)["gaps"] == [(1, 4)]


def test_scan_trailing_gap(monkeypatch):
    patch_layers(monkeypatch, bronze=range(1, 8))
    assert scan_layer(None, "bronze", "BTCUSDT", 1, 10)["gaps"] == [(8, 10)]


def test_scan_missing_last_id_is_a_gap_because_bounds_are_fixed(monkeypatch):
    patch_layers(monkeypatch, bronze=range(1, 10))  # data max is 9, bound is 10
    assert scan_layer(None, "bronze", "BTCUSDT", 1, 10)["gaps"] == [(10, 10)]


def test_scan_empty_layer_whole_range_is_gap(monkeypatch):
    patch_layers(monkeypatch)
    res = scan_layer(None, "silver", "BTCUSDT", 1, 10)
    assert res == {"uniq": 0, "expected": 10, "gaps": [(1, 10)]}


def test_scan_gap_across_chunk_border_is_merged(monkeypatch):
    patch_layers(monkeypatch, bronze=[1, 2, 3, 8, 9, 10])
    res = scan_layer(None, "bronze", "BTCUSDT", 1, 10, chunk_size=5)  # chunks 1-5, 6-10
    assert res["gaps"] == [(4, 7)]
    assert res["uniq"] == 6 and res["expected"] == 10


def test_scan_exact_search_only_for_chunks_with_mismatch(monkeypatch):
    fetch = patch_layers(monkeypatch, bronze=[1, 2, 3, 4, 5, 6, 7, 9, 10])
    res = scan_layer(None, "bronze", "BTCUSDT", 1, 10, chunk_size=5)
    assert res["gaps"] == [(8, 8)]
    assert fetch.call_count == 1


def test_scan_layers_are_independent(monkeypatch):
    patch_layers(monkeypatch, bronze=range(1, 11), silver=[1, 2, 3])
    assert scan_layer(None, "bronze", "BTCUSDT", 1, 10)["gaps"] == []
    assert scan_layer(None, "silver", "BTCUSDT", 1, 10)["gaps"] == [(4, 10)]


# ---------- fetch_ledger / fetch_verified / fetch_problem_summary ----------

def test_fetch_ledger_maps_rows_to_dicts_and_passes_params():
    last = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    found_micros = int(FOUND.timestamp() * 1_000_000)
    c = client_with_rows(("BTCUSDT", "bronze", 1, 5, "open", 2, found_micros, last))
    rows = fetch_ledger(c, ["BTCUSDT"], ["open"], 600)
    assert rows == [{"symbol": "BTCUSDT", "layer": "bronze", "from_id": 1, "to_id": 5,
                     "status": "open", "retries": 2, "found_at": FOUND}]
    assert c.query.call_args.kwargs["parameters"] == {
        "symbols": ["BTCUSDT"], "statuses": ["open"], "age": 600}


def test_micros_to_datetime_is_exact_and_utc_aware():
    dt = verify_logic.micros_to_datetime(1_767_225_600_123_456)
    assert dt == datetime(2026, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc)
    assert dt.tzinfo is not None


def test_fetch_verified_returns_symbol_to_marker():
    c = client_with_rows(("BTCUSDT", 500), ("ETHUSDT", 40))
    assert fetch_verified(c, ["BTCUSDT", "ETHUSDT"]) == {"BTCUSDT": 500, "ETHUSDT": 40}


def test_fetch_verified_empty_for_new_symbols():
    assert fetch_verified(client_with_rows(), ["BTCUSDT"]) == {}


def test_fetch_problem_summary_returns_tuples():
    c = client_with_rows(("unfillable", 2, 15))
    assert fetch_problem_summary(c, ["BTCUSDT"], 3) == [("unfillable", 2, 15)]
    assert c.query.call_args.kwargs["parameters"] == {"symbols": ["BTCUSDT"], "hours": 3}


# ---------- recheck_filled ----------

def patch_recheck(monkeypatch, ledger_rows, gaps_by_range):
    """gaps_by_range: {(layer, from_id, to_id): [gap, ...]}"""
    fetch = MagicMock(return_value=ledger_rows)
    monkeypatch.setattr(verify_logic, "fetch_ledger", fetch)
    monkeypatch.setattr(
        verify_logic, "scan_layer",
        lambda client, layer, symbol, f, t, **k: {
            "uniq": 0, "expected": 0, "gaps": gaps_by_range.get((layer, f, t), [])},
    )
    return fetch


def test_recheck_closes_complete_range(monkeypatch):
    patch_recheck(monkeypatch, [led(f=21, t=30, status="filled")], {})
    c = MagicMock()

    stats = recheck_filled(c, ["btcusdt"], "run-1")

    table, rows, columns = inserted(c)
    assert table == "trades.gap_ledger" and columns == LEDGER_COLUMNS
    assert rows == [["BTCUSDT", "bronze", 21, 30, "closed", 0, "", "run-1", FOUND]]
    assert stats == {"BTCUSDT": {"closed": 1, "reopened": 0}}


def test_recheck_reopens_incomplete_range_with_retry_and_reason(monkeypatch):
    patch_recheck(monkeypatch, [led(layer="silver", f=21, t=30, status="filled", retries=1)],
                  {("silver", 21, 30): [(25, 26)]})
    c = MagicMock()

    stats = recheck_filled(c, ["btcusdt"], "run-1")

    row = inserted(c)[1][0]
    assert row[1] == "silver" and row[4] == "open" and row[5] == 2
    assert "2 ids in 1 ranges" in row[6]
    assert stats == {"BTCUSDT": {"closed": 0, "reopened": 1}}


def test_recheck_marks_unfillable_at_retry_limit(monkeypatch):
    patch_recheck(monkeypatch, [led(f=21, t=30, status="filled", retries=2)],
                  {("bronze", 21, 30): [(25, 25)]})
    c = MagicMock()

    recheck_filled(c, ["btcusdt"], "run-1", max_retries=3)

    row = inserted(c)[1][0]
    assert row[4] == "unfillable" and row[5] == 3


def test_recheck_many_ranges_single_insert_and_stats_per_symbol(monkeypatch):
    patch_recheck(
        monkeypatch,
        [led("BTCUSDT", f=1, t=5, status="filled"),
         led("BTCUSDT", f=10, t=15, status="filled"),
         led("ETHUSDT", f=1, t=5, status="filled")],
        {("bronze", 10, 15): [(12, 12)]},
    )
    c = MagicMock()

    stats = recheck_filled(c, ["btcusdt", "ethusdt"], "run-1")

    assert len(inserted(c)[1]) == 3
    assert stats == {"BTCUSDT": {"closed": 1, "reopened": 1},
                     "ETHUSDT": {"closed": 1, "reopened": 0}}


def test_recheck_nothing_filled_does_not_insert(monkeypatch):
    patch_recheck(monkeypatch, [], {})
    c = MagicMock()

    assert recheck_filled(c, ["btcusdt"], "run-1") == {}
    c.insert.assert_not_called()


def test_recheck_reads_only_filled_ranges_with_grace_period_and_upper_symbols(monkeypatch):
    fetch = patch_recheck(monkeypatch, [], {})

    recheck_filled(MagicMock(), ["btcusdt"], "run-1", grace_sec=123)

    assert fetch.call_args.args[1:] == (["BTCUSDT"], ["filled"], 123)


# ---------- plan_ranges ----------

def test_plan_ranges_wires_bounds_watermarks_and_marker(monkeypatch):
    monkeypatch.setattr(verify_logic.backfill_logic, "fetch_bronze_bounds",
                        lambda c, s: {"BTCUSDT": (100, 900)})
    monkeypatch.setattr(verify_logic.backfill_logic, "fetch_watermarks",
                        lambda c, s: {"BTCUSDT": 500})
    monkeypatch.setattr(verify_logic, "fetch_verified", lambda c, s: {"BTCUSDT": 300})

    assert plan_ranges(MagicMock(), ["btcusdt"]) == [
        {"symbol": "BTCUSDT", "from_id": 301, "to_id": 500}]


def test_plan_ranges_uppercases_symbols_and_applies_cap(monkeypatch):
    seen = []
    monkeypatch.setattr(verify_logic.backfill_logic, "fetch_bronze_bounds",
                        lambda c, s: seen.append(s) or {"BTCUSDT": (1, 900)})
    monkeypatch.setattr(verify_logic.backfill_logic, "fetch_watermarks",
                        lambda c, s: {"BTCUSDT": 800})
    monkeypatch.setattr(verify_logic, "fetch_verified", lambda c, s: {})

    r = plan_ranges(MagicMock(), ["btcusdt"], max_ids=50)

    assert seen == [["BTCUSDT"]]
    assert r == [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 50}]


# ---------- find_gaps ----------

def test_find_gaps_combines_both_layers(monkeypatch):
    def scan(client, layer, symbol, f, t, **k):
        if layer == "bronze":
            return {"uniq": 9, "expected": 10, "gaps": [(3, 3)]}
        return {"uniq": 10, "expected": 10, "gaps": []}

    monkeypatch.setattr(verify_logic, "scan_layer", scan)

    res = find_gaps(MagicMock(), [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 10}])

    assert res == [{
        "symbol": "BTCUSDT", "from_id": 1, "to_id": 10,
        "bronze_uniq": 9, "bronze_expected": 10, "silver_uniq": 10, "silver_expected": 10,
        "bronze_gaps": [(3, 3)], "silver_gaps": [],
    }]


def test_find_gaps_no_ranges_makes_no_scans(monkeypatch):
    scan = MagicMock()
    monkeypatch.setattr(verify_logic, "scan_layer", scan)

    assert find_gaps(MagicMock(), []) == []
    scan.assert_not_called()


# ---------- write_ledger ----------

def test_write_ledger_inserts_new_open_gaps(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_ledger", MagicMock(return_value=[]))
    c = MagicMock()

    res = write_ledger(c, ["btcusdt"], [result(bronze_gaps=[(3, 5)])], "run-1", now=NOW)

    table, rows, columns = inserted(c)
    assert table == "trades.gap_ledger" and columns == LEDGER_COLUMNS
    assert rows == [["BTCUSDT", "bronze", 3, 5, "open", 0, "", "run-1", NOW]]
    assert res == {"written": 1}


def test_write_ledger_skips_gaps_covered_by_active_ranges(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_ledger",
                        MagicMock(return_value=[led(layer="bronze", f=1, t=100, status="filled")]))
    c = MagicMock()

    res = write_ledger(c, ["btcusdt"], [result(bronze_gaps=[(3, 5)])], "run-1", now=NOW)

    c.insert.assert_not_called()
    assert res == {"written": 0}


def test_write_ledger_reads_active_statuses_only(monkeypatch):
    fetch = MagicMock(return_value=[])
    monkeypatch.setattr(verify_logic, "fetch_ledger", fetch)

    write_ledger(MagicMock(), ["btcusdt"], [], "run-1", now=NOW)

    assert fetch.call_args.args[1:] == (["BTCUSDT"], ["open", "filled", "unfillable"])


def test_write_ledger_without_now_uses_current_time(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_ledger", MagicMock(return_value=[]))
    c = MagicMock()

    write_ledger(c, ["btcusdt"], [result(silver_gaps=[(3, 5)])], "run-1")

    found_at = inserted(c)[1][0][-1]
    assert found_at.tzinfo is not None


# ---------- write_state ----------

def test_write_state_inserts_marker_rows():
    c = MagicMock()

    res = write_state(c, [result(f=11, t=200)], {"BTCUSDT": {"closed": 1, "reopened": 0}}, "run-1")

    table, rows, columns = inserted(c)
    assert table == "trades.verify_state" and columns == STATE_COLUMNS
    assert rows[0][:5] == ["BTCUSDT", "run-1", 11, 200, 200]
    assert res == {"symbols": 1}


def test_write_state_empty_does_not_insert():
    c = MagicMock()

    assert write_state(c, [], {}, "run-1") == {"symbols": 0}
    c.insert.assert_not_called()


# ---------- send_alert ----------

def test_alert_without_problems_returns_none_and_does_not_post(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_problem_summary", MagicMock(return_value=[]))
    post = MagicMock()

    assert send_alert(MagicMock(), ["btcusdt"], "http://hook", post=post) is None
    post.assert_not_called()


def test_alert_posts_message_to_webhook_and_logs(monkeypatch, caplog):
    monkeypatch.setattr(verify_logic, "fetch_problem_summary",
                        MagicMock(return_value=[("unfillable", 1, 5)]))
    post = MagicMock()

    with caplog.at_level(logging.ERROR):
        msg = send_alert(MagicMock(), ["btcusdt"], "http://hook", post=post)

    assert "unfillable" in msg and "unfillable" in caplog.text
    post.assert_called_once()
    assert post.call_args.args[0] == "http://hook"
    assert post.call_args.kwargs["json"] == {"text": msg}


def test_alert_without_webhook_only_logs(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_problem_summary",
                        MagicMock(return_value=[("open", 1, 5)]))
    post = MagicMock()

    assert send_alert(MagicMock(), ["btcusdt"], "", post=post) is not None
    post.assert_not_called()


def test_alert_webhook_failure_does_not_raise(monkeypatch):
    monkeypatch.setattr(verify_logic, "fetch_problem_summary",
                        MagicMock(return_value=[("open", 1, 5)]))
    post = MagicMock(side_effect=requests.ConnectionError("down"))

    assert send_alert(MagicMock(), ["btcusdt"], "http://hook", post=post) is not None


def test_alert_uppercases_symbols_and_passes_hours(monkeypatch):
    summary = MagicMock(return_value=[])
    monkeypatch.setattr(verify_logic, "fetch_problem_summary", summary)

    send_alert(MagicMock(), ["btcusdt"], hours=5)

    assert summary.call_args.args[1:] == (["BTCUSDT"], 5)
