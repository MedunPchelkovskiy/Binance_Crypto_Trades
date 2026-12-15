# tests/test_delivery_report.py
import time
from unittest.mock import MagicMock, patch

from ingestion import producer as producer_module


def make_fake_msg(topic="trade_streams_avro_dev", partition=0, offset=123):
    """Fake Kafka message, mimicking what confluent_kafka passes to the callback."""
    msg = MagicMock()
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


def patched_metrics():
    return (
        patch.object(producer_module, "kafka_delivered_total"),
        patch.object(producer_module, "kafka_delivery_errors_total"),
        patch.object(producer_module, "kafka_produce_latency_seconds"),
    )


# --- Normal case: successful delivery ---
def test_delivery_report_success_increments_delivered_counter():
    p_ok, p_err, p_lat = patched_metrics()
    with p_ok as mock_delivered, p_err as mock_errors, p_lat as mock_latency:
        producer_module.delivery_report(None, make_fake_msg(), start_time=time.monotonic())

        mock_delivered.inc.assert_called_once()
        mock_errors.inc.assert_not_called()
        mock_latency.observe.assert_called_once()


# --- Edge case: failed delivery still records latency ---
def test_delivery_report_failure_increments_error_counter():
    p_ok, p_err, p_lat = patched_metrics()
    with p_ok as mock_delivered, p_err as mock_errors, p_lat as mock_latency:
        producer_module.delivery_report("some Kafka error", make_fake_msg(), start_time=time.monotonic())

        mock_errors.inc.assert_called_once()
        mock_delivered.inc.assert_not_called()
        mock_latency.observe.assert_called_once()


# --- Latency is measured from the start_time passed in ---
def test_delivery_report_latency_is_measured_from_start_time():
    p_ok, p_err, p_lat = patched_metrics()
    with p_ok, p_err, p_lat as mock_latency:
        producer_module.delivery_report(None, make_fake_msg(), start_time=time.monotonic() - 2.0)

        observed = mock_latency.observe.call_args.args[0]
        assert 2.0 <= observed < 3.0


# --- The message key is no longer needed, so a message without a key is fine ---
def test_delivery_report_does_not_depend_on_message_key():
    p_ok, p_err, p_lat = patched_metrics()
    with p_ok as mock_delivered, p_err, p_lat:
        msg = make_fake_msg()
        msg.key.return_value = None

        producer_module.delivery_report(None, msg, start_time=time.monotonic())

        mock_delivered.inc.assert_called_once()


# --- Regression: the shared pending_trades dict must be gone ---
def test_pending_trades_dict_no_longer_exists():
    assert not hasattr(producer_module, "pending_trades")
