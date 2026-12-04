import logging
from datetime import datetime, timedelta, timezone

import requests
from decouple import config

import backfill_logic
from airflow.sdk import dag, task
from clients.clickhouse_clients import get_clickhouse_client

SYMBOLS = ["BNBUSDT", "BTCUSDT", "ETHUSDT"]  # bronze/silver store upper case

LEDGER = "trades.gap_ledger"
STATE = "trades.verify_state"

LAYERS = {
    "bronze": {
        "table": "trades.binance_agg_trades_bronze",
        "symbol_col": "s",
        "id_col": "a",
    },
    "silver": {
        "table": "trades.binance_agg_trades_silver",
        "symbol_col": "symbol",
        "id_col": "agg_trade_id",
    },
}

LEDGER_COLUMNS = [
    "symbol", "layer", "from_id", "to_id", "status",
    "retry_count", "failure_reason", "run_id", "found_at",
]  # updated_at comes from the column DEFAULT
STATE_COLUMNS = [
    "symbol", "run_id", "from_id", "to_id", "verified_up_to_id",
    "bronze_uniq", "bronze_expected", "silver_uniq", "silver_expected",
    "bronze_gap_ranges", "silver_gap_ranges", "ranges_closed", "ranges_reopened",
]

MAX_RETRIES = 3  # failed rechecks before a range becomes unfillable
# A range marked filled very recently may still be in Kafka/consumer buffers.
RECHECK_GRACE_SEC = 600
SCAN_CHUNK = 500_000  # ids per cheap count / exact scan
# 0 = no limit. Caps the id span per symbol per run (first run can be huge).
MAX_IDS_PER_RUN = config("VERIFY_MAX_IDS", default=5_000_000, cast=int)
ALERT_OPEN_HOURS = 3
ALERT_WEBHOOK_URL = config("ALERT_WEBHOOK_URL", default="")

TASK_TIMEOUT = timedelta(minutes=25)

# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------
@task(execution_timeout=TASK_TIMEOUT, retries=1, retry_delay=timedelta(minutes=2))
def recheck_filled(run_id=None):
    """Re-verifies ranges the backfill marked filled: complete -> closed,
    still missing -> open again (retry_count + 1), or unfillable at the limit.

    All changes are written in one insert at the end, so a failure
    half-way leaves the ledger untouched.
    """
    client = get_clickhouse_client()
    stats = {}
    rows = []

    for r in fetch_ledger(client, ["filled"], RECHECK_GRACE_SEC):
        res = scan_layer(client, r["layer"], r["symbol"], r["from_id"], r["to_id"])
        symbol_stats = stats.setdefault(r["symbol"], {"closed": 0, "reopened": 0})

        if not res["gaps"]:
            rows.append(ledger_row(r, "closed", r["retries"], "", run_id))
            symbol_stats["closed"] += 1
            continue

        missing = sum(t - f + 1 for f, t in res["gaps"])
        retries = r["retries"] + 1
        status = "unfillable" if retries >= MAX_RETRIES else "open"
        reason = f"still_missing_after_fill: {missing} ids in {len(res['gaps'])} ranges"
        rows.append(ledger_row(r, status, retries, reason, run_id))
        symbol_stats["reopened"] += 1

    if rows:
        client.insert(LEDGER, rows, column_names=LEDGER_COLUMNS)
    logging.info("Recheck filled: %s", stats)
    return stats


@task(execution_timeout=TASK_TIMEOUT)
def plan_ranges():
    """Reads the backfill watermark ONCE: it is the upper bound for the whole run,
    so a backfill moving it meanwhile is picked up by the next run."""
    client = get_clickhouse_client()
    bounds = backfill_logic.fetch_bronze_bounds(client, SYMBOLS)
    watermarks = backfill_logic.fetch_watermarks(client, SYMBOLS)
    verified = fetch_verified(client)

    plan = []
    for symbol in SYMBOLS:
        if symbol not in watermarks or symbol not in bounds:
            continue  # backfill has not confirmed anything yet
        # First run starts at the oldest id in bronze, like the backfill does.
        start = verified[symbol] + 1 if symbol in verified else bounds[symbol][0]
        end = watermarks[symbol]
        if MAX_IDS_PER_RUN:
            end = min(end, start + MAX_IDS_PER_RUN - 1)
        if end < start:
            continue  # nothing new behind the watermark
        plan.append({"symbol": symbol, "from_id": start, "to_id": end})

    logging.info("Verify plan: %s", plan)
    return plan


@task(execution_timeout=TASK_TIMEOUT)
def find_gaps(plan):
    """Per symbol and layer: distinct count vs expected, exact ranges on mismatch.

    Both layers use the same fixed bounds, so bronze_uniq != silver_uniq
    in verify_state is the bronze-vs-silver mismatch.
    """
    client = get_clickhouse_client()
    results = []
    for p in plan:
        bronze = scan_layer(client, "bronze", p["symbol"], p["from_id"], p["to_id"])
        silver = scan_layer(client, "silver", p["symbol"], p["from_id"], p["to_id"])
        results.append({
            **p,
            "bronze_uniq": bronze["uniq"], "bronze_expected": bronze["expected"],
            "silver_uniq": silver["uniq"], "silver_expected": silver["expected"],
            "bronze_gaps": bronze["gaps"], "silver_gaps": silver["gaps"],
        })
    return results


@task(execution_timeout=TASK_TIMEOUT)
def write_ledger(results, run_id=None):
    """Writes new gaps as open. Ranges already covered by an active ledger
    range are skipped, so a re-run after a failed write_state does not
    overwrite a status the backfill changed meanwhile."""
    client = get_clickhouse_client()
    existing = fetch_ledger(client, ["open", "filled", "unfillable"])
    now = datetime.now(timezone.utc)

    rows = []
    for res in results:
        for layer in LAYERS:
            for f, t in res[f"{layer}_gaps"]:
                if is_covered(existing, res["symbol"], layer, f, t):
                    continue
                rows.append([res["symbol"], layer, f, t, "open", 0, "", run_id, now])

    if rows:
        client.insert(LEDGER, rows, column_names=LEDGER_COLUMNS)
    logging.info("Ledger: %s new open ranges", len(rows))
    return {"written": len(rows)}


@task(execution_timeout=TASK_TIMEOUT)
def write_state(results, recheck_stats, ledger_result, run_id=None):
    """Last step: the marker moves only if everything before it succeeded.
    ledger_result is only here to enforce the order."""
    client = get_clickhouse_client()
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
    if rows:
        client.insert(STATE, rows, column_names=STATE_COLUMNS)
    logging.info("Verify state written: %s symbols", len(rows))
    return {"symbols": len(rows)}


@task(trigger_rule="all_done")
def alert():
    """Separate from run success: data problems never turn the DAG red."""
    client = get_clickhouse_client()
    result = client.query(
        f"""
        SELECT st, count(), sum(to_id - from_id + 1)
        FROM (
            SELECT symbol, layer, from_id, to_id,
                   argMax(status, updated_at) AS st,
                   min(found_at)              AS first_found
            FROM {LEDGER}
            WHERE symbol IN {{symbols:Array(String)}}
            GROUP BY symbol, layer, from_id, to_id
        )
        WHERE st = 'unfillable'
           OR (st = 'open' AND first_found < now64(6) - toIntervalHour({{hours:UInt32}}))
        GROUP BY st
        """,
        parameters={"symbols": SYMBOLS, "hours": ALERT_OPEN_HOURS},
    )
    parts = [f"{st}: {ranges} ranges, {ids} ids" for st, ranges, ids in result.result_rows]
    if parts:
        notify(
            "Binance verify: problem ranges in gap_ledger "
            f"(open > {ALERT_OPEN_HOURS}h or unfillable) - " + "; ".join(parts)
        )


@dag(
    dag_id="binance_agg_trades_verify",
    schedule="30 * * * *",  # offset from the backfill (starts at :00)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=55),
)
def binance_agg_trades_verify():
    recheck = recheck_filled()
    plan = plan_ranges()
    recheck >> plan

    results = find_gaps(plan)
    ledger = write_ledger(results)
    state = write_state(results, recheck, ledger)
    state >> alert()


binance_agg_trades_verify()