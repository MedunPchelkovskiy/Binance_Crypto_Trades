from datetime import datetime, timezone

import backfill_logic as bl
import verify_logic
from ledger_common import merge_ranges

FOUND = datetime(2026, 1, 1, tzinfo=timezone.utc)


def lr(from_id=1, to_id=100, layer="bronze", retries=0):
    return {"symbol": "BTCUSDT", "layer": layer, "from_id": from_id, "to_id": to_id,
            "retries": retries, "found_at": FOUND}


def gap(f, t):
    return {"symbol": "BTCUSDT", "from_id": f, "to_id": t}


def test_split_into_chunks_copies_extra_fields():
    chunks = bl.split_into_chunks([lr(1, 120, "silver", 2)], 50)
    assert [(c["from_id"], c["to_id"]) for c in chunks] == [(1, 50), (51, 100), (101, 120)]
    assert all(c["layer"] == "silver" and c["retries"] == 2 for c in chunks)


def test_split_into_chunks_watermark_ranges_unchanged():
    r = {"symbol": "BTCUSDT", "from_id": 1, "to_id": 60}
    assert bl.split_into_chunks([r], 50) == [
        {"symbol": "BTCUSDT", "from_id": 1, "to_id": 50},
        {"symbol": "BTCUSDT", "from_id": 51, "to_id": 60},
    ]


def test_shared_helpers_still_reachable_from_verify():
    assert verify_logic.merge_ranges is merge_ranges
    assert "partial" not in verify_logic.ACTIVE_STATUSES


def test_plan_filled_when_nothing_left():
    rows = bl.plan_ledger_updates(lr(), [], 100, "r1")
    assert rows == [["BTCUSDT", "bronze", 1, 100, "filled", 0, "", "r1", FOUND]]


def test_plan_nothing_processed_writes_nothing():
    assert bl.plan_ledger_updates(lr(), [], 0, "r1") == []


def test_plan_no_progress_same_range_retry_plus_one():
    rows = bl.plan_ledger_updates(lr(), [gap(1, 50), gap(51, 100)], 100, "r1")
    assert len(rows) == 1
    assert rows[0][2:6] == [1, 100, "open", 1]


def test_plan_no_progress_becomes_unfillable_at_limit():
    rows = bl.plan_ledger_updates(lr(retries=2), [gap(1, 100)], 100, "r1")
    assert rows[0][4] == "unfillable" and rows[0][5] == 3


def test_plan_split_remainders_merged_and_partial_last():
    rows = bl.plan_ledger_updates(
        lr(1, 100, retries=1), [gap(10, 20), gap(21, 30), gap(70, 80)], 100, "r1")
    assert [(r[2], r[3], r[4], r[5]) for r in rows] == [
        (10, 30, "open", 2), (70, 80, "open", 2), (1, 100, "partial", 1)]


def test_plan_tail_keeps_retry_and_remainder_gets_plus_one():
    rows = bl.plan_ledger_updates(lr(1, 100), [gap(10, 20)], 50, "r1")
    assert [(r[2], r[3], r[4], r[5]) for r in rows] == [
        (10, 20, "open", 1), (51, 100, "open", 0), (1, 100, "partial", 0)]
    assert all(r[8] == FOUND for r in rows)


def test_plan_only_tail_left():
    rows = bl.plan_ledger_updates(lr(1, 100), [], 50, "r1")
    assert [(r[2], r[3], r[4], r[5]) for r in rows] == [
        (51, 100, "open", 0), (1, 100, "partial", 0)]


class FakeClient:
    def __init__(self):
        self.inserted = []

    def insert(self, table, rows, column_names=None):
        self.inserted.append((table, rows))


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_ledger_phase_runs_before_watermark_and_marks_silver_filled(monkeypatch):
    order = []

    def fake_get(gaps, **kw):
        order.append(("fetch", gaps[0]["from_id"]))
        return [{"a": i} for g in gaps for i in range(g["from_id"], g["to_id"] + 1)]

    class Model:
        @staticmethod
        def model_validate(t):
            class V:
                def model_dump(self_inner):
                    return t
            return V()

    def fake_bronze(client, symbol, f, t):
        order.append(("fetch", f))
        return [{"a": i} for i in range(f, t + 1)]

    monkeypatch.setattr(bl, "fetch_bronze_trades", fake_bronze)
    monkeypatch.setattr(bl, "get_binance_data", fake_get)
    monkeypatch.setattr(bl, "publish_trades", lambda *a, **k: None)
    monkeypatch.setattr(bl, "find_gaps", lambda c, w: [])
    monkeypatch.setattr(bl, "save_watermarks", lambda *a, **k: order.append("wm"))

    client = FakeClient()
    stats = bl.process_ranges(
        client, None, None, "t", Model,
        [{"symbol": "BTCUSDT", "from_id": 1000, "to_id": 1010}], "r1",
        clock=Clock(), max_runtime_sec=100, chunk_size=50,
        ledger_ranges=[lr(1, 60, "silver")])

    assert order[:2] == [("fetch", 1), ("fetch", 51)]  # both chunks, before the watermark
    assert order[-1] == "wm"
    table, rows = client.inserted[0]
    assert rows[0][2:5] == [1, 60, "filled"]
    assert stats["ledger_ranges_done"] == 1 and stats["ledger_chunks_done"] == 2


def test_ledger_phase_timeout_leaves_tail_open(monkeypatch):
    clock = Clock()
    calls = []

    def fake_run_chunk(*a, **k):
        calls.append(1)
        clock.t = 100  # the priority deadline passes after the first chunk
        return {"status": "ok", "gaps": [], "valid": [], "invalid": [], "remaining": []}

    monkeypatch.setattr(bl, "_run_chunk", fake_run_chunk)
    client = FakeClient()
    stats = {"ledger_chunks_done": 0, "published": 0, "rejected": 0, "ledger_ranges_done": 0,
             "rate_limited": False}
    bl.process_ledger_ranges(
        client, None, None, "t", None, [lr(1, 120)], "r1", stats, deadline=50,
        clock=clock, chunk_size=50, http_get=None, sleep=None,
        verify_interval_sec=0, verify_attempts=1)
    rows = client.inserted[0][1]
    assert [(r[2], r[3], r[4]) for r in rows] == [(51, 120, "open"), (1, 120, "partial")]
    assert len(calls) == 1 and stats["ledger_ranges_done"] == 0


def test_fetch_bronze_trades_maps_columns():
    class R:
        result_rows = [("aggTrade", 5, "BTCUSDT", 1, "1.0", "2.0", 1, 1, 5, True, False)]

    class C:
        def query(self, sql, parameters=None):
            assert "LIMIT 1 BY a" in sql
            return R()

    (trade,) = bl.fetch_bronze_trades(C(), "BTCUSDT", 1, 1)
    assert trade["a"] == 1 and trade["m"] is True and "trade_time" not in trade


def test_silver_remaining_when_bronze_lacks_ids(monkeypatch):
    monkeypatch.setattr(bl, "fetch_bronze_trades",
                        lambda c, s, f, t: [{"a": i} for i in range(f, 6)])
    monkeypatch.setattr(bl, "publish_trades", lambda *a, **k: None)

    class Model:
        @staticmethod
        def model_validate(t):
            class V:
                def model_dump(self_inner):
                    return t
            return V()

    res = bl._run_chunk(None, None, None, "t", Model, gap(1, 10), silver=True,
                        http_get=None, sleep=None, clock=Clock(), chunk_size=50,
                        deadline=None, verify_interval_sec=0, verify_attempts=1)
    assert [(g["from_id"], g["to_id"]) for g in res["remaining"]] == [(6, 10)]
