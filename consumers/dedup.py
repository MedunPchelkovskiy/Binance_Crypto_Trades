# consumers/dedup.py
"""
Drops trades that are already stored in a table.

Used right before a ClickHouse insert, so a repeated Kafka delivery (crash
between insert and commit) or a backfill of an id that already arrived never
reaches the table and the Gold materialized views behind it.

Safe only while a single consumer writes into the table: nobody else can
insert the same id between the check and the insert.
"""
from collections import defaultdict


def drop_existing(client, table, records, *, symbol_col, id_col, time_filter):
    """Returns the records that are new, in their original order.

    records     - dicts with the raw Binance keys s, a and T.
    time_filter - SQL condition on the table's time column using {t_min:Int64}
                  and {t_max:Int64}; it lets ClickHouse use the primary key
                  instead of scanning the whole symbol.

    A trade is identified by (symbol, agg_trade_id). Repeats inside the batch
    are dropped too.
    """
    unique, seen = [], set()
    for r in records:
        key = (r["s"], r["a"])
        if key not in seen:
            seen.add(key)
            unique.append(r)

    by_symbol = defaultdict(list)
    for r in unique:
        by_symbol[r["s"]].append(r)

    existing = set()
    for symbol, items in by_symbol.items():
        result = client.query(
            f"SELECT {id_col} FROM {table} "
            f"WHERE {symbol_col} = {{symbol:String}} AND {time_filter} "
            f"AND {id_col} IN {{ids:Array(Int64)}}",
            parameters={
                "symbol": symbol,
                "t_min": min(i["T"] for i in items),
                "t_max": max(i["T"] for i in items),
                "ids": [i["a"] for i in items],
            },
        )
        existing.update((symbol, row[0]) for row in result.result_rows)

    return [r for r in unique if (r["s"], r["a"]) not in existing]
