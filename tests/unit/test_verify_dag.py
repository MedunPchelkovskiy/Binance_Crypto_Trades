"""Tests for verify_dag.py without Airflow.

The project folder is called airflow/, so the real airflow.sdk is not
importable here (and installing Airflow could shadow that folder). A tiny
fake of `dag` and `task` is installed instead. It records the task options
and which task receives the result of which, which is how the DAG file
defines its dependencies.

Not covered by the fake: the real Airflow scheduler, run_id injection by
parameter name (only checked through the function signatures) and XCom.
"""
import importlib
import inspect
import sys
import types
from datetime import timedelta
from unittest.mock import MagicMock

import pytest


# ---------- fake airflow.sdk ----------

class FakeNode:
    """What a task call returns inside the DAG body (stands for its result)."""

    def __init__(self, task_id, options, upstream):
        self.task_id = task_id
        self.options = options
        self.upstream = upstream

    @property
    def trigger_rule(self):
        return self.options.get("trigger_rule", "all_success")


class FakeDag:
    current = None  # the DAG whose body is being built

    def __init__(self, settings):
        self.settings = settings
        self.nodes = {}

    def upstream(self, task_id):
        return set(self.nodes[task_id].upstream)

    def downstream(self, task_id):
        return {n.task_id for n in self.nodes.values() if task_id in n.upstream}


class FakeTask:
    """Result of the @task decorator: keeps the function in `.function`."""

    def __init__(self, function, options):
        self.function = function
        self.options = options
        self.task_id = function.__name__

    def __call__(self, *args, **kwargs):
        dag = FakeDag.current
        if dag is None:
            raise RuntimeError("task called outside of a DAG body")
        upstream = {a.task_id for a in (*args, *kwargs.values()) if isinstance(a, FakeNode)}
        node = FakeNode(self.task_id, self.options, upstream)
        dag.nodes[self.task_id] = node
        return node


def fake_task(function=None, **options):
    def wrap(f):
        return FakeTask(f, options)

    return wrap(function) if function is not None else wrap


def fake_dag(**settings):
    def wrap(function):
        def build():
            dag = FakeDag(settings)
            FakeDag.current = dag
            try:
                function()
            finally:
                FakeDag.current = None
            return dag

        build.__name__ = function.__name__
        return build

    return wrap


# ---------- fixtures ----------

@pytest.fixture(scope="module")
def verify_dag():
    """verify_dag.py imported against the fake airflow.sdk, then removed again."""
    fake_sdk = types.ModuleType("airflow.sdk")
    fake_sdk.dag = fake_dag
    fake_sdk.task = fake_task

    with pytest.MonkeyPatch.context() as mp:
        mp.setitem(sys.modules, "airflow.sdk", fake_sdk)
        mp.delitem(sys.modules, "airflow.dags.verify_dag", raising=False)
        module = importlib.import_module("airflow.dags.verify_dag")
        yield module
    sys.modules.pop("airflow.dags.verify_dag", None)


@pytest.fixture(scope="module")
def dag(verify_dag):
    return verify_dag.binance_agg_trades_verify()


@pytest.fixture
def client(verify_dag, monkeypatch):
    c = MagicMock()
    monkeypatch.setattr(verify_dag, "get_clickhouse_client", lambda: c)
    return c


@pytest.fixture
def logic(verify_dag, monkeypatch):
    """Replaces the business logic the tasks call, so no query is made."""
    m = MagicMock()
    monkeypatch.setattr(verify_dag, "verify_logic", m)
    return m


# ---------- DAG settings ----------

def test_dag_settings(dag):
    assert dag.settings["dag_id"] == "binance_agg_trades_verify"
    assert dag.settings["schedule"] == "30 * * * *"
    assert dag.settings["max_active_runs"] == 1
    assert dag.settings["catchup"] is False


def test_runs_at_minute_30_to_stay_away_from_the_backfill_start(dag):
    assert dag.settings["schedule"].split()[0] == "30"


def test_dag_run_timeout_is_below_the_hourly_interval(dag):
    assert dag.settings["dagrun_timeout"] < timedelta(hours=1)


def test_dag_has_exactly_the_expected_tasks(dag):
    assert set(dag.nodes) == {
        "recheck_filled", "plan_ranges", "find_gaps", "write_ledger", "write_state", "alert",
    }


# ---------- dependencies ----------

def test_recheck_filled_runs_first(dag):
    assert dag.upstream("recheck_filled") == set()


def test_plan_ranges_waits_for_recheck_filled(dag):
    # recheck_stats is passed to plan_ranges only to enforce this order
    assert dag.upstream("plan_ranges") == {"recheck_filled"}


def test_find_gaps_depends_on_plan_ranges(dag):
    assert dag.upstream("find_gaps") == {"plan_ranges"}


def test_write_ledger_depends_on_find_gaps(dag):
    assert dag.upstream("write_ledger") == {"find_gaps"}


def test_write_state_waits_for_write_ledger(dag):
    # ledger is passed to write_state only to enforce this order:
    # the marker must never move before the gaps are recorded
    assert dag.upstream("write_state") == {"find_gaps", "recheck_filled", "write_ledger"}


def test_alert_depends_only_on_write_state(dag):
    assert dag.upstream("alert") == {"write_state"}


def test_write_state_is_the_last_step_before_alert(dag):
    assert dag.downstream("write_state") == {"alert"}
    assert dag.downstream("alert") == set()


# ---------- trigger rules, retries, timeouts ----------

def test_alert_runs_even_if_an_earlier_task_failed(dag):
    assert dag.nodes["alert"].trigger_rule == "all_done"


def test_other_tasks_stop_on_upstream_failure(dag):
    for task_id in ("plan_ranges", "find_gaps", "write_ledger", "write_state"):
        assert dag.nodes[task_id].trigger_rule == "all_success"


def test_recheck_filled_has_retry(dag):
    options = dag.nodes["recheck_filled"].options
    assert options["retries"] == 1
    assert options["retry_delay"] == timedelta(minutes=2)


def test_working_tasks_have_execution_timeout(dag, verify_dag):
    for task_id in ("recheck_filled", "plan_ranges", "find_gaps", "write_ledger", "write_state"):
        assert dag.nodes[task_id].options["execution_timeout"] == verify_dag.TASK_TIMEOUT


# ---------- run_id is injected by parameter name ----------

@pytest.mark.parametrize("name", ["recheck_filled", "write_ledger", "write_state"])
def test_tasks_that_write_accept_run_id(verify_dag, name):
    # Airflow passes run_id only to a task that declares it
    assert "run_id" in inspect.signature(getattr(verify_dag, name).function).parameters


# ---------- task wrappers call the logic with the right arguments ----------

def test_recheck_filled_task_calls_logic_and_returns_stats(verify_dag, client, logic):
    logic.recheck_filled.return_value = {"BTCUSDT": {"closed": 1, "reopened": 0}}

    res = verify_dag.recheck_filled.function(run_id="run-1")

    logic.recheck_filled.assert_called_once_with(client, verify_dag.SYMBOLS, "run-1")
    assert res == {"BTCUSDT": {"closed": 1, "reopened": 0}}


def test_plan_ranges_task_uses_symbols_and_cap_and_ignores_recheck_stats(verify_dag, client, logic):
    logic.plan_ranges.return_value = [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 5}]

    res = verify_dag.plan_ranges.function({"ignored": True})

    logic.plan_ranges.assert_called_once_with(client, verify_dag.SYMBOLS, verify_dag.MAX_IDS)
    assert res == [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 5}]


def test_find_gaps_task_passes_ranges(verify_dag, client, logic):
    ranges = [{"symbol": "BTCUSDT", "from_id": 1, "to_id": 5}]
    logic.find_gaps.return_value = ["result"]

    assert verify_dag.find_gaps.function(ranges) == ["result"]
    logic.find_gaps.assert_called_once_with(client, ranges)


def test_write_ledger_task_passes_symbols_results_and_run_id(verify_dag, client, logic):
    logic.write_ledger.return_value = {"written": 2}

    res = verify_dag.write_ledger.function(["result"], run_id="run-1")

    logic.write_ledger.assert_called_once_with(client, verify_dag.SYMBOLS, ["result"], "run-1")
    assert res == {"written": 2}


def test_write_state_task_passes_args_and_ignores_ledger_result(verify_dag, client, logic):
    logic.write_state.return_value = {"symbols": 1}

    res = verify_dag.write_state.function(["result"], {"BTCUSDT": {}}, {"written": 9}, run_id="run-1")

    logic.write_state.assert_called_once_with(client, ["result"], {"BTCUSDT": {}}, "run-1")
    assert res == {"symbols": 1}


def test_alert_task_passes_symbols_and_webhook_and_ignores_state(verify_dag, client, logic):
    verify_dag.alert.function({"symbols": 1})

    logic.send_alert.assert_called_once_with(
        client, verify_dag.SYMBOLS, verify_dag.ALERT_WEBHOOK_URL)