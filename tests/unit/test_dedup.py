# tests/test_dedup.py
from unittest.mock import MagicMock

from consumers.dedup import drop_existing

TF = "T BETWEEN {t_min:Int64} AND {t_max:Int64}"


def trade(a, s="BTCUSDT", t=1000):
    return {"s": s, "a": a, "T": t + a}


def client_with_existing(*ids):
    c = MagicMock()
    c.query.return_value = MagicMock(result_rows=[(i,) for i in ids])
    return c


def run(client, records):
    return drop_existing(client, "tbl", records, symbol_col="s", id_col="a", time_filter=TF)


def test_existing_ids_are_dropped_and_order_is_kept():
    new = run(client_with_existing(2), [trade(3), trade(2), trade(1)])
    assert [t["a"] for t in new] == [3, 1]


def test_repeats_inside_the_batch_are_dropped():
    new = run(client_with_existing(), [trade(1), trade(2), trade(1)])
    assert [t["a"] for t in new] == [1, 2]


def test_same_id_for_different_symbols_is_not_a_duplicate():
    c = MagicMock()
    c.query.side_effect = [MagicMock(result_rows=[(5,)]), MagicMock(result_rows=[])]
    new = run(c, [trade(5, "BTCUSDT"), trade(5, "ETHUSDT")])
    assert [(t["s"], t["a"]) for t in new] == [("ETHUSDT", 5)]


def test_one_query_per_symbol_with_time_bounds_and_ids():
    c = client_with_existing()
    run(c, [trade(1), trade(9), trade(4, "ETHUSDT")])
    params = [call.kwargs["parameters"] for call in c.query.call_args_list]
    assert {"symbol": "BTCUSDT", "t_min": 1001, "t_max": 1009, "ids": [1, 9]} in params
    assert {"symbol": "ETHUSDT", "t_min": 1004, "t_max": 1004, "ids": [4]} in params


def test_empty_batch_makes_no_queries():
    c = MagicMock()
    assert run(c, []) == []
    c.query.assert_not_called()
