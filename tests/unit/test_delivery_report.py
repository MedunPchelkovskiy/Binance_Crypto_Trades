from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import time

import pytest

from ingestion import producer as producer_module


def make_fake_msg(key, topic="trade_streams_avro_dev", partition=0, offset=123):
    """Fake Kafka message object, mimicking what confluent_kafka passes
    to the delivery callback."""
    msg = MagicMock()
    msg.key.return_value = key.encode()
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


# --- Normal case: successful delivery ---
def test_delivery_report_success_increments_delivered_counter():
    with patch.object(producer_module, "kafka_delivered_total") as mock_delivered, \
         patch.object(producer_module, "kafka_delivery_errors_total") as mock_errors, \
         patch.object(producer_module, "kafka_produce_latency_seconds") as mock_latency:

        start_time = time.monotonic()
        msg = make_fake_msg(key="123")

        producer_module.delivery_report(None, msg, start_time)

        mock_delivered.inc.assert_called_once()
        mock_errors.inc.assert_not_called()
        mock_latency.observe.assert_called_once()


# --- Edge case: failed delivery ---
def test_delivery_report_failure_increments_error_counter():
    with patch.object(producer_module, "kafka_delivered_total") as mock_delivered, \
         patch.object(producer_module, "kafka_delivery_errors_total") as mock_errors, \
         patch.object(producer_module, "kafka_produce_latency_seconds") as mock_latency:

        start_time = time.monotonic()
        msg = make_fake_msg(key="456")

        producer_module.delivery_report("some Kafka error", msg, start_time)

        mock_errors.inc.assert_called_once()
        mock_delivered.inc.assert_not_called()
        mock_latency.observe.assert_called_once()


# --- Latency is recorded using the start_time passed to the callback ---
def test_delivery_report_records_latency():
    with patch.object(producer_module, "kafka_delivered_total"), \
         patch.object(producer_module, "kafka_delivery_errors_total"), \
         patch.object(producer_module, "kafka_produce_latency_seconds") as mock_latency:

        start_time = time.monotonic()
        msg = make_fake_msg(key="789")

        producer_module.delivery_report(None, msg, start_time)

        mock_latency.observe.assert_called_once()


# --- Callback works without any pending_trades entry ---
def test_delivery_report_does_not_require_pending_entry():
    with patch.object(producer_module, "kafka_delivered_total") as mock_delivered, \
         patch.object(producer_module, "kafka_delivery_errors_total"), \
         patch.object(producer_module, "kafka_produce_latency_seconds") as mock_latency:

        msg = make_fake_msg(key="999")
        start_time = time.monotonic()

        producer_module.delivery_report(None, msg, start_time)

        mock_delivered.inc.assert_called_once()
        mock_latency.observe.assert_called_once()


# --- Regression: poll error is not counted as serialization error ---
def test_poll_error_is_not_counted_as_serialization_error():
    mock_producer = MagicMock()
    mock_producer.poll.side_effect = RuntimeError("callback boom")

    data = SimpleNamespace(to_dict=lambda: {
        "e": "aggTrade",
        "E": 1789215829640,
        "s": "BNBUSDT",
        "a": 857488061,
        "p": "736.01000000",
        "q": "0.52400000",
        "f": 1584058807,
        "l": 1584058807,
        "T": 1789215829639,
        "m": False,
        "M": True,
    })

    with patch.object(producer_module, "serialization_errors_total") as mock_counter:
        producer_module.on_trade_message(
            data,
            avro_serializer=MagicMock(return_value=b"fake-bytes"),
            producer=mock_producer,
        )

        mock_counter.inc.assert_not_called()
