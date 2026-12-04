import logging
from datetime import datetime, timedelta

from decouple import config

import verify_logic
from airflow.sdk import dag, task
from clients.clickhouse_clients import get_clickhouse_client

SYMBOLS = ["bnbusdt", "btcusdt", "ethusdt"]
# 0 = no limit. Max ids verified per symbol in one run (the first run can be huge).
MAX_IDS = config("VERIFY_MAX_IDS", default=5_000_000, cast=int)
ALERT_WEBHOOK_URL = config("ALERT_WEBHOOK_URL", default="")

TASK_TIMEOUT = timedelta(minutes=25)


@task(execution_timeout=TASK_TIMEOUT, retries=1, retry_delay=timedelta(minutes=2))
def recheck_filled(run_id=None):
    stats = verify_logic.recheck_filled(get_clickhouse_client(), SYMBOLS, run_id)
    logging.info("Recheck filled: %s", stats)
    return stats


@task(execution_timeout=TASK_TIMEOUT)
def plan_ranges(recheck_stats):
    # recheck_stats is not used: it is passed so that recheck_filled runs first.
    ranges = verify_logic.plan_ranges(get_clickhouse_client(), SYMBOLS, MAX_IDS)
    logging.info("Verify ranges: %s", ranges)
    return ranges


@task(execution_timeout=TASK_TIMEOUT)
def find_gaps(ranges):
    return verify_logic.find_gaps(get_clickhouse_client(), ranges)


@task(execution_timeout=TASK_TIMEOUT)
def write_ledger(results, run_id=None):
    written = verify_logic.write_ledger(get_clickhouse_client(), SYMBOLS, results, run_id)
    logging.info("Ledger: %s", written)
    return written


# Last step of the run: the verified marker moves only if everything before succeeded.
@task(execution_timeout=TASK_TIMEOUT)
def write_state(results, recheck_stats, ledger, run_id=None):
    # ledger is not used: it is passed so that write_ledger runs first.
    state = verify_logic.write_state(get_clickhouse_client(), results, recheck_stats, run_id)
    logging.info("Verify state: %s", state)
    return state


# Runs even if an earlier task failed. Problem ranges never fail the DAG run.
@task(trigger_rule="all_done")
def alert(state):
    verify_logic.send_alert(get_clickhouse_client(), SYMBOLS, ALERT_WEBHOOK_URL)


@dag(
    dag_id="binance_agg_trades_verify",
    schedule="30 * * * *",  # offset from the backfill (starts at :00) to balance ClickHouse load
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=55),
)
def binance_agg_trades_verify():
    recheck_stats = recheck_filled()
    ranges = plan_ranges(recheck_stats)
    results = find_gaps(ranges)
    ledger = write_ledger(results)
    state = write_state(results, recheck_stats, ledger)
    alert(state)


binance_agg_trades_verify()
