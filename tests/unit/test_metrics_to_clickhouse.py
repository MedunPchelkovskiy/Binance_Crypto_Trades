# tests/unit/test_metrics_to_clickhouse.py
from datetime import datetime, timezone
from unittest.mock import MagicMock

from monitoring.metrics_to_clickhouse import (
    METRICS_COLUMNS,
    METRICS_TABLE,
    write_pipeline_metrics,
)

TS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make_metrics():
    return {
        "batch_duration_ms": 12,
        "records_processed": 3,
        "avg_latency_ms": 150.0,
        "max_latency_ms": 200,
        "p95_latency_ms": 150,
    }


# --- Normal case: one row with the metrics in column order ---
def test_write_pipeline_metrics_inserts_one_row():
    client = MagicMock()

    write_pipeline_metrics(client, "silver", "batch-1", TS, make_metrics())

    client.insert.assert_called_once_with(
        METRICS_TABLE,
        [["silver", "batch-1", TS, 12, 3, 150.0, 200, 150]],
        column_names=METRICS_COLUMNS,
    )


# --- Edge case: metrics=None (empty batch) writes nothing ---
def test_write_pipeline_metrics_none_metrics_does_not_insert():
    client = MagicMock()

    write_pipeline_metrics(client, "bronze", "batch-2", TS, None)

    client.insert.assert_not_called()
