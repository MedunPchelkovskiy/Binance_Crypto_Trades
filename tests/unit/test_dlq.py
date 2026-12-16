import json
import logging
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from consumers import dlq


def make_msg(value=b"\x01\xab", key=b"BTCUSDT",
             topic="trade_streams_avro", partition=2, offset=42):
    msg = MagicMock()
    msg.value.return_value = value
    msg.key.return_value = key
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


@pytest.fixture
def producer(monkeypatch):
    p = MagicMock()
    monkeypatch.setattr(dlq, "_get_dlq_producer", lambda: p)
    return p


@pytest.fixture
def counter(monkeypatch):
    c = MagicMock()
    monkeypatch.setattr(dlq, "dlq_messages_total", c)
    return c


def published_payload(producer):
    return json.loads(producer.produce.call_args.kwargs["value"])


def delivery_callback(producer):
    return producer.produce.call_args.kwargs["callback"]


# ---------- payload and routing ----------

def test_publishes_to_dlq_topic_with_original_key(producer, counter):
    dlq.send_to_dlq(make_msg(), "boom", "SchemaError", "silver-group")

    kwargs = producer.produce.call_args.kwargs
    assert kwargs["topic"] == dlq.DLQ_TOPIC
    assert kwargs["key"] == b"BTCUSDT"


def test_payload_contains_source_and_error_metadata(producer, counter):
    dlq.send_to_dlq(make_msg(), ValueError("bad price"), "ValidationError", "bronze-minio")

    payload = published_payload(producer)
    assert payload["source_topic"] == "trade_streams_avro"
    assert payload["source_partition"] == 2
    assert payload["source_offset"] == 42
    assert payload["consumer_group"] == "bronze-minio"
    assert payload["error_type"] == "ValidationError"
    assert payload["error_message"] == "bad price"


def test_original_message_is_hex_encoded_for_replay(producer, counter):
    dlq.send_to_dlq(make_msg(value=b"\x01\xab"), "err", "T", "g")

    assert published_payload(producer)["original_message"] == "01ab"


def test_none_value_is_handled(producer, counter):
    dlq.send_to_dlq(make_msg(value=None), "err", "T", "g")

    assert published_payload(producer)["original_message"] is None


def test_failed_at_is_timezone_aware_iso_timestamp(producer, counter):
    dlq.send_to_dlq(make_msg(), "err", "T", "g")

    ts = datetime.fromisoformat(published_payload(producer)["failed_at"])
    assert ts.tzinfo is not None


# ---------- non-blocking behavior and metric ----------

def test_produce_then_poll_and_never_flush(producer, counter):
    assert dlq.send_to_dlq(make_msg(), "err", "T", "g") is True

    assert [c[0] for c in producer.mock_calls] == ["produce", "poll"]
    producer.poll.assert_called_once_with(0)
    producer.flush.assert_not_called()


def test_metric_is_not_counted_before_delivery_is_confirmed(producer, counter):
    dlq.send_to_dlq(make_msg(), "err", "T", "g")

    counter.inc.assert_not_called()


def test_metric_is_counted_when_delivery_succeeds(producer, counter):
    dlq.send_to_dlq(make_msg(), "err", "T", "g")

    delivery_callback(producer)(None, MagicMock())

    counter.inc.assert_called_once()


def test_failed_delivery_is_logged_with_hex_and_not_counted(producer, counter, caplog):
    dlq.send_to_dlq(make_msg(value=b"\x01\xab", offset=77), "err", "T", "silver-group")

    with caplog.at_level(logging.ERROR, logger="DLQ publisher"):
        delivery_callback(producer)("broker down", None)

    counter.inc.assert_not_called()
    assert "broker down" in caplog.text
    assert "01ab" in caplog.text
    assert "77" in caplog.text


# ---------- errors never reach the consumer ----------

def test_produce_failure_returns_false_and_logs_hex(producer, counter, caplog):
    producer.produce.side_effect = RuntimeError("kafka down")

    with caplog.at_level(logging.ERROR, logger="DLQ publisher"):
        result = dlq.send_to_dlq(make_msg(value=b"\x01\xab"), "err", "T", "g")

    assert result is False
    assert "01ab" in caplog.text
    counter.inc.assert_not_called()


def test_producer_creation_failure_does_not_raise(monkeypatch, counter):
    def boom():
        raise RuntimeError("no broker")

    monkeypatch.setattr(dlq, "_get_dlq_producer", boom)

    assert dlq.send_to_dlq(make_msg(), "err", "T", "g") is False


def test_buffer_error_drains_queue_with_timeout_and_retries_once(producer, counter):
    producer.produce.side_effect = [BufferError(), None]

    assert dlq.send_to_dlq(make_msg(), "err", "T", "g") is True

    assert producer.produce.call_count == 2
    producer.flush.assert_called_once_with(dlq.DLQ_FLUSH_TIMEOUT_SEC)


def test_buffer_error_twice_returns_false_without_raising(producer, counter):
    producer.produce.side_effect = [BufferError(), BufferError()]

    assert dlq.send_to_dlq(make_msg(), "err", "T", "g") is False
    assert producer.produce.call_count == 2


# ---------- flush_dlq (shutdown) ----------

def test_flush_dlq_without_producer_does_nothing(monkeypatch):
    monkeypatch.setattr(dlq, "_dlq_producer", None)
    factory = MagicMock()
    monkeypatch.setattr(dlq, "get_producer", factory)

    assert dlq.flush_dlq() == 0
    factory.assert_not_called()  # shutdown must not open a connection


def test_flush_dlq_flushes_with_timeout_and_returns_remaining(monkeypatch):
    fake = MagicMock()
    fake.flush.return_value = 3
    monkeypatch.setattr(dlq, "_dlq_producer", fake)

    assert dlq.flush_dlq() == 3
    fake.flush.assert_called_once_with(dlq.DLQ_FLUSH_TIMEOUT_SEC)


def test_flush_dlq_never_raises(monkeypatch):
    fake = MagicMock()
    fake.flush.side_effect = RuntimeError("boom")
    monkeypatch.setattr(dlq, "_dlq_producer", fake)

    assert dlq.flush_dlq() == -1


# ---------- lazy producer ----------

def test_producer_is_created_lazily_and_only_once(monkeypatch):
    fake = MagicMock()
    factory = MagicMock(return_value=fake)
    monkeypatch.setattr(dlq, "get_producer", factory)
    monkeypatch.setattr(dlq, "_dlq_producer", None)

    assert dlq._get_dlq_producer() is fake
    assert dlq._get_dlq_producer() is fake
    factory.assert_called_once()
