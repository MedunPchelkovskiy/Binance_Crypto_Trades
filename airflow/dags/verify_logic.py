import logging
from datetime import datetime, timedelta, timezone

import requests

import backfill_logic

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
LEDGER_TABLE = "trades.gap_ledger"
STATE_TABLE = "trades.verify_state"
LEDGER_COLUMNS = [
    "symbol", "layer", "from_id", "to_id", "status",
    "retry_count", "failure_reason", "run_id", "found_at",
]  # updated_at comes from the column DEFAULT
STATE_COLUMNS = [
    "symbol", "run_id", "from_id", "to_id", "verified_up_to_id",
    "bronze_uniq", "bronze_expected", "silver_uniq", "silver_expected",
    "bronze_gap_ranges", "silver_gap_ranges", "ranges_closed", "ranges_reopened",
]

LAYERS = {
    "bronze": {"table": "trades.binance_agg_trades_bronze", "symbol_col": "s", "id_col": "a"},
    "silver": {"table": "trades.binance_agg_trades_silver", "symbol_col": "symbol",
               "id_col": "agg_trade_id"},
}

ACTIVE_STATUSES = ["open", "filled", "unfillable"]
MAX_RETRIES = 3  # failed rechecks before a range becomes unfillable
# A range marked filled very recently may still be in Kafka/consumer buffers.
RECHECK_GRACE_SEC = 600
SCAN_CHUNK = 500_000  # ids per cheap count / exact scan
ALERT_OPEN_HOURS = 3


def upper_symbols(symbols):
    return [s.upper() for s in symbols]  # tables store BNBUSDT, the DAG uses bnbusdt


def micros_to_datetime(micros):
    """Epoch microseconds -> UTC-aware datetime, exact (no float rounding).

    found_at is read as an epoch and written back as an aware datetime, so the
    value does not shift by the time zone difference between client and server.
    """
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)


# ---------------------------------------------------------------------------
# Pure functions
# ---------------------------------------------------------------------------
def merge_ranges(ranges):
    """Joins touching ranges, e.g. gaps that were split by a chunk border."""
    merged = []
    for f, t in sorted(ranges):
        if merged and f <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], t))
        else:
            merged.append((f, t))
    return merged


def is_covered(existing, symbol, layer, from_id, to_id):
    """True if an active ledger range already contains this gap."""
    return any(
        e["symbol"] == symbol and e["layer"] == layer
        and e["from_id"] <= from_id and e["to_id"] >= to_id
        for e in existing
    )


def compute_verify_ranges(symbols, bounds, watermarks, verified, max_ids=0):
    """Decides which id range to verify per symbol: from the last verified id
    (or the oldest bronze id on the first run) up to the backfill watermark."""
    ranges = []
    for symbol in symbols:
        if symbol not in bounds or symbol not in watermarks:
            continue  # no data yet, or the backfill has not confirmed anything
        start = verified[symbol] + 1 if symbol in verified else bounds[symbol][0]
        end = watermarks[symbol]
        if max_ids:
            end = min(end, start + max_ids - 1)
        if end < start:
            continue  # nothing new behind the watermark
        ranges.append({"symbol": symbol, "from_id": start, "to_id": end})
    return ranges


def decide_recheck(retries, gaps, max_retries=MAX_RETRIES):
    """Returns (status, retry_count, failure_reason) for a range marked filled."""
    if not gaps:
        return "closed", retries, ""
    missing = sum(t - f + 1 for f, t in gaps)
    retries += 1
    status = "unfillable" if retries >= max_retries else "open"
    reason = f"still_missing_after_fill: {missing} ids in {len(gaps)} ranges"
    return status, retries, reason


def ledger_row(r, status, retries, reason, run_id):
    return [r["symbol"], r["layer"], r["from_id"], r["to_id"],
            status, retries, reason, run_id, r["found_at"]]


def build_gap_rows(results, existing, run_id, now):
    """New open ledger rows for gaps that no active ledger range covers yet."""
    rows = []
    for res in results:
        for layer in LAYERS:
            for f, t in res[f"{layer}_gaps"]:
                if is_covered(existing, res["symbol"], layer, f, t):
                    continue
                rows.append([res["symbol"], layer, f, t, "open", 0, "", run_id, now])
    return rows


def build_state_rows(results, recheck_stats, run_id):
    rows = []
    for r in results:
        s = recheck_stats.get(r["symbol"], {})
        rows.append([
            r["symbol"], run_id, r["from_id"], r["to_id"], r["to_id"],
            r["bronze_uniq"], r["bronze_expected"],
            r["silver_uniq"], r["silver_expected"],
            len(r["bronze_gaps"]), len(r["silver_gaps"]),
            s.get("closed", 0), s.get("reopened", 0),
        ])
    return rows


def format_alert(summary, hours=ALERT_OPEN_HOURS):
    """summary: [(status, ranges, ids)]. Returns the message, or None if all is fine."""
    if not summary:
        return None
    parts = [f"{status}: {ranges} ranges, {ids} ids" for status, ranges, ids in summary]
    return (f"Binance verify: problem ranges in gap_ledger (open > {hours}h or unfillable) - "
            + "; ".join(parts))


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------
def count_unique(client, layer, symbol, from_id, to_id):
    cfg = LAYERS[layer]
    result = client.query(
        f"SELECT uniqExact({cfg['id_col']}) FROM {cfg['table']} "
        f"WHERE {cfg['symbol_col']} = {{symbol:String}} "
        f"AND {cfg['id_col']} BETWEEN {{from_id:Int64}} AND {{to_id:Int64}}",
        parameters={"symbol": symbol, "from_id": from_id, "to_id": to_id},
    )
    return result.result_rows[0][0]


def fetch_ids(client, layer, symbol, from_id, to_id):
    cfg = LAYERS[layer]
    result = client.query(
        f"SELECT DISTINCT {cfg['id_col']} FROM {cfg['table']} "
        f"WHERE {cfg['symbol_col']} = {{symbol:String}} "
        f"AND {cfg['id_col']} BETWEEN {{from_id:Int64}} AND {{to_id:Int64}} "
        f"ORDER BY {cfg['id_col']}",
        parameters={"symbol": symbol, "from_id": from_id, "to_id": to_id},
    )
    return [row[0] for row in result.result_rows]


def scan_layer(client, layer, symbol, from_id, to_id, chunk_size=SCAN_CHUNK):
    """Cheap check first (distinct count vs expected), exact ranges only on mismatch.

    The bounds are fixed by us, not taken from the data, so a missing last id
    is still seen as a gap.
    """
    uniq = expected = 0
    gaps = []
    start = from_id
    while start <= to_id:
        end = min(to_id, start + chunk_size - 1)
        size = end - start + 1
        found = count_unique(client, layer, symbol, start, end)
        uniq += found
        expected += size
        if found != size:
            ids = fetch_ids(client, layer, symbol, start, end)
            gaps.extend(backfill_logic.find_missing_ranges(ids, start, end))
        start = end + 1
    return {"uniq": uniq, "expected": expected, "gaps": merge_ranges(gaps)}


def fetch_ledger(client, symbols, statuses, min_age_sec=0):
    """Latest version of each ledger range with one of `statuses`,
    last changed at least `min_age_sec` ago."""
    result = client.query(
        f"""
        SELECT symbol, layer, from_id, to_id,
               argMax(status, updated_at)         AS st,
               argMax(retry_count, updated_at)    AS retries,
               toUnixTimestamp64Micro(min(found_at)) AS first_found,
               max(updated_at)                    AS last_update
        FROM {LEDGER_TABLE}
        WHERE symbol IN {{symbols:Array(String)}}
        GROUP BY symbol, layer, from_id, to_id
        HAVING st IN {{statuses:Array(String)}}
           AND last_update <= now64(6) - toIntervalSecond({{age:UInt32}})
        """,
        parameters={"symbols": symbols, "statuses": statuses, "age": min_age_sec},
    )
    return [
        {"symbol": symbol, "layer": layer, "from_id": from_id, "to_id": to_id,
         "status": st, "retries": retries, "found_at": micros_to_datetime(first_found)}
        for symbol, layer, from_id, to_id, st, retries, first_found, _ in result.result_rows
    ]


def fetch_verified(client, symbols):
    """Returns {symbol: verified_up_to_id}; symbols never verified are absent."""
    result = client.query(
        f"""
        SELECT symbol, argMax(verified_up_to_id, updated_at)
        FROM {STATE_TABLE}
        WHERE symbol IN {{symbols:Array(String)}}
        GROUP BY symbol
        """,
        parameters={"symbols": symbols},
    )
    return {s: v for s, v in result.result_rows}


def fetch_problem_summary(client, symbols, hours=ALERT_OPEN_HOURS):
    """[(status, ranges, ids)] for unfillable ranges and ranges open for too long."""
    result = client.query(
        f"""
        SELECT st, count(), sum(to_id - from_id + 1)
        FROM (
            SELECT symbol, layer, from_id, to_id,
                   argMax(status, updated_at) AS st,
                   min(found_at)              AS first_found
            FROM {LEDGER_TABLE}
            WHERE symbol IN {{symbols:Array(String)}}
            GROUP BY symbol, layer, from_id, to_id
        )
        WHERE st = 'unfillable'
           OR (st = 'open' AND first_found < now64(6) - toIntervalHour({{hours:UInt32}}))
        GROUP BY st
        """,
        parameters={"symbols": symbols, "hours": hours},
    )
    return [tuple(row) for row in result.result_rows]


# ---------------------------------------------------------------------------
# Steps (one per DAG task)
# ---------------------------------------------------------------------------
def recheck_filled(client, symbols, run_id, max_retries=MAX_RETRIES,
                   grace_sec=RECHECK_GRACE_SEC):
    """Re-verifies ranges the backfill marked filled: complete -> closed,
    still missing -> open again (retry_count + 1), or unfillable at the limit.

    All changes go into one insert at the end, so a failure half-way
    leaves the ledger untouched. Returns {symbol: {closed, reopened}}.
    """
    symbols = upper_symbols(symbols)
    stats, rows = {}, []
    for r in fetch_ledger(client, symbols, ["filled"], grace_sec):
        res = scan_layer(client, r["layer"], r["symbol"], r["from_id"], r["to_id"])
        status, retries, reason = decide_recheck(r["retries"], res["gaps"], max_retries)
        rows.append(ledger_row(r, status, retries, reason, run_id))
        s = stats.setdefault(r["symbol"], {"closed": 0, "reopened": 0})
        s["closed" if status == "closed" else "reopened"] += 1

    if rows:
        client.insert(LEDGER_TABLE, rows, column_names=LEDGER_COLUMNS)
    return stats


def plan_ranges(client, symbols, max_ids=0):
    """The watermark is read once here and is the upper bound for the whole run,
    so a backfill moving it meanwhile is picked up by the next run."""
    symbols = upper_symbols(symbols)
    return compute_verify_ranges(
        symbols,
        backfill_logic.fetch_bronze_bounds(client, symbols),
        backfill_logic.fetch_watermarks(client, symbols),
        fetch_verified(client, symbols),
        max_ids,
    )


def find_gaps(client, ranges):
    """Per range and layer: gap ranges plus distinct/expected counts.

    Both layers use the same fixed bounds, so bronze_uniq != silver_uniq
    in verify_state is the bronze-vs-silver mismatch.
    """
    results = []
    for r in ranges:
        bronze = scan_layer(client, "bronze", r["symbol"], r["from_id"], r["to_id"])
        silver = scan_layer(client, "silver", r["symbol"], r["from_id"], r["to_id"])
        results.append({
            **r,
            "bronze_uniq": bronze["uniq"], "bronze_expected": bronze["expected"],
            "silver_uniq": silver["uniq"], "silver_expected": silver["expected"],
            "bronze_gaps": bronze["gaps"], "silver_gaps": silver["gaps"],
        })
    return results


def write_ledger(client, symbols, results, run_id, now=None):
    """Writes new gaps as open. Gaps already covered by an active ledger range are
    skipped, so a re-run after a failed write_state does not overwrite a status
    the backfill changed meanwhile."""
    existing = fetch_ledger(client, upper_symbols(symbols), ACTIVE_STATUSES)
    rows = build_gap_rows(results, existing, run_id, now or datetime.now(timezone.utc))
    if rows:
        client.insert(LEDGER_TABLE, rows, column_names=LEDGER_COLUMNS)
    return {"written": len(rows)}


def write_state(client, results, recheck_stats, run_id):
    """Last step of a run: the marker moves only if everything before it succeeded."""
    rows = build_state_rows(results, recheck_stats, run_id)
    if rows:
        client.insert(STATE_TABLE, rows, column_names=STATE_COLUMNS)
    return {"symbols": len(rows)}


def send_alert(client, symbols, webhook_url="", post=requests.post, hours=ALERT_OPEN_HOURS):
    """Problem ranges are reported here, they never fail the DAG run."""
    message = format_alert(fetch_problem_summary(client, upper_symbols(symbols), hours), hours)
    if message is None:
        return None
    logging.error(message)
    if webhook_url:
        try:
            post(webhook_url, json={"text": message}, timeout=10)
        except requests.RequestException as exc:
            logging.warning("Alert webhook failed: %s", exc)
    return message
