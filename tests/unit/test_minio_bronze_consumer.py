# tests/test_minio_bronze_consumer.py
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from consumers import minio_bronze_consumer as bronze


# ---------- helpers ----------

def tp(partition=0, offset=1, topic="t"):
    p = MagicMock()
    p.topic, p.partition, p.offset = topic, partition, offset
    return p


def make_msg(offset, partition=0, value=b"x", error=None):
    msg = MagicMock()
    msg.error.return_value = error
    msg.value.return_value = value
    msg.topic.return_value = bronze.TOPIC
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


class FakeConsumer:
    """poll() returns the given messages, then stops the loop."""

    def __init__(self, messages, stop_event):
        self.messages = list(messages)
        self.stop_event = stop_event
        self.commit = MagicMock()
        self.close = MagicMock()
        self.subscribe = MagicMock()

    def poll(self, timeout=None):
        if self.messages:
            return self.messages.pop(0)
        self.stop_event.set()
        return None


@pytest.fixture
def metrics(monkeypatch):
    wait, duration = MagicMock(), MagicMock()
    monkeypatch.setattr(bronze, "batch_wait_seconds", wait)
    monkeypatch.setattr(bronze, "batch_duration_seconds", duration)
    return SimpleNamespace(wait=wait, duration=duration)


@pytest.fixture
def write(monkeypatch):
    """write_batch_to_minio mock. flush_batch clears the buffer list after the
    write and a mock keeps a reference, so a copy of each batch is stored in
    `batches` - assert on that, not on call_args."""
    w = MagicMock()
    w.batches = []
    w.side_effect = lambda s3, records: w.batches.append(list(records))
    monkeypatch.setattr(bronze, "write_batch_to_minio", w)
    return w


@pytest.fixture
def env(monkeypatch, write, metrics):
    """Patches everything main() creates itself; returns a runner."""
    monkeypatch.setattr(bronze, "setup_logging", lambda name: None)
    monkeypatch.setattr(bronze, "get_s3_client", lambda: MagicMock())
    dlq = MagicMock()
    monkeypatch.setattr(bronze, "send_to_dlq", dlq)

    def run(messages, deserialize):
        stop = threading.Event()
        consumer = FakeConsumer(messages, stop)
        run.consumer = consumer  # reachable even when main() raises
        monkeypatch.setattr(bronze, "get_consumer", lambda group: consumer)
        monkeypatch.setattr(bronze, "get_avro_deserializer", lambda: deserialize)
        bronze.main(stop)
        return consumer

    run.dlq = dlq
    return run


def committed(consumer):
    """[(partition, offset)] of the single commit call."""
    consumer.commit.assert_called_once()
    call = consumer.commit.call_args
    assert call.kwargs["asynchronous"] is False
    return [(p.partition, p.offset) for p in call.kwargs["offsets"]]


# ---------- commit_offsets ----------

def test_commit_offsets_commits_values_synchronously_and_clears():
    consumer = MagicMock()
    last = {0: tp(0, 5), 1: tp(1, 9)}

    bronze.commit_offsets(consumer, last)

    kwargs = consumer.commit.call_args.kwargs
    assert kwargs["asynchronous"] is False
    assert len(kwargs["offsets"]) == 2
    assert last == {}


def test_commit_offsets_empty_does_not_commit():
    consumer = MagicMock()
    bronze.commit_offsets(consumer, {})
    consumer.commit.assert_not_called()


# ---------- flush_batch ----------

def test_flush_empty_buffer_does_nothing(write, metrics):
    consumer = MagicMock()

    bronze.flush_batch(consumer, MagicMock(), [], {0: tp()}, None)

    write.assert_not_called()
    consumer.commit.assert_not_called()


def test_flush_writes_then_commits_then_clears(write, metrics):
    order = []
    write.side_effect = lambda s3, records: (order.append("write"), write.batches.append(list(records)))
    consumer = MagicMock()
    consumer.commit.side_effect = lambda **k: order.append("commit")
    buffer, last = [{"a": 1}, {"a": 2}], {0: tp(0, 3)}

    bronze.flush_batch(consumer, "s3", buffer, last, batch_start_time=0.0)

    assert order == ["write", "commit"]
    assert write.batches == [[{"a": 1}, {"a": 2}]]
    assert buffer == [] and last == {}
    metrics.wait.observe.assert_called_once()
    metrics.duration.observe.assert_called_once()


def test_flush_without_start_time_skips_wait_metric(write, metrics):
    bronze.flush_batch(MagicMock(), "s3", [{"a": 1}], {0: tp()}, None)

    metrics.wait.observe.assert_not_called()
    metrics.duration.observe.assert_called_once()


def test_failed_write_keeps_buffer_offsets_and_does_not_commit(write, metrics):
    write.side_effect = RuntimeError("minio down")
    consumer = MagicMock()
    buffer, last = [{"a": 1}], {0: tp()}

    with pytest.raises(RuntimeError, match="minio down"):
        bronze.flush_batch(consumer, "s3", buffer, last, 0.0)

    consumer.commit.assert_not_called()
    assert buffer == [{"a": 1}] and 0 in last
    metrics.duration.observe.assert_not_called()


def test_failed_commit_keeps_buffer(write, metrics):
    consumer = MagicMock()
    consumer.commit.side_effect = RuntimeError("commit failed")
    buffer = [{"a": 1}]

    with pytest.raises(RuntimeError, match="commit failed"):
        bronze.flush_batch(consumer, "s3", buffer, {0: tp()}, 0.0)

    assert buffer == [{"a": 1}]


# ---------- write_batch_to_minio ----------

def test_write_batch_uploads_partitioned_avro_and_counts(monkeypatch):
    counters = {n: MagicMock() for n in
                ("batch_to_minio_counter", "last_batch_timestamp", "records_counter")}
    for name, c in counters.items():
        monkeypatch.setattr(bronze, name, c)
    s3 = MagicMock()
    record = {"e": "aggTrade", "E": 1, "s": "BTCUSDT", "a": 1, "p": "1.0",
              "q": "2.0", "f": 1, "l": 1, "T": 1, "m": False, "M": True}

    bronze.write_batch_to_minio(s3, [record])

    kwargs = s3.put_object.call_args.kwargs
    assert kwargs["Bucket"] == bronze.BUCKET_NAME
    assert kwargs["Key"].startswith("bronze/dt=") and "/hour=" in kwargs["Key"]
    assert kwargs["Key"].endswith(".avro")
    counters["records_counter"].inc.assert_called_once_with(1)
    counters["batch_to_minio_counter"].inc.assert_called_once()


# ---------- main loop ----------

def test_batch_is_flushed_on_size_and_remainder_on_shutdown(env, write, monkeypatch):
    monkeypatch.setattr(bronze, "BATCH_SIZE", 2)
    consumer = env([make_msg(0), make_msg(1), make_msg(2)], lambda v, c: {"a": 1})

    assert [len(b) for b in write.batches] == [2, 1]
    assert consumer.commit.call_count == 2
    offsets = [[p.offset for p in c.kwargs["offsets"]] for c in consumer.commit.call_args_list]
    assert offsets == [[2], [3]]
    consumer.close.assert_called_once()


def test_bad_message_with_empty_buffer_goes_to_dlq_and_is_committed(env, write):
    def bad(v, c):
        raise ValueError("boom")

    consumer = env([make_msg(7)], bad)

    env.dlq.assert_called_once()
    assert env.dlq.call_args.args[2:] == ("avro_deserialization", bronze.CONSUMER_GROUP)
    write.assert_not_called()
    assert committed(consumer) == [(0, 8)]


def test_bad_message_with_buffered_records_is_committed_with_the_flush(env, write):
    results = iter([{"a": 1}, ValueError("boom")])

    def deserialize(v, c):
        r = next(results)
        if isinstance(r, Exception):
            raise r
        return r

    consumer = env([make_msg(0), make_msg(1)], deserialize)

    env.dlq.assert_called_once()
    write.assert_called_once()
    assert write.batches == [[{"a": 1}]]
    # one commit, after the write, already past the bad message
    assert committed(consumer) == [(0, 2)]


def test_dlq_failure_does_not_commit_past_the_bad_message(env, write):
    results = iter([{"a": 1}, ValueError("boom")])

    def deserialize(v, c):
        r = next(results)
        if isinstance(r, Exception):
            raise r
        return r

    env.dlq.side_effect = RuntimeError("dlq down")

    with pytest.raises(RuntimeError, match="dlq down"):
        env([make_msg(0), make_msg(1)], deserialize)

    # the good record is flushed in finally; commit stops before the bad message
    write.assert_called_once()
    assert committed(env.consumer) == [(0, 1)]
    env.consumer.close.assert_called_once()


def test_none_record_with_empty_buffer_is_committed_not_written(env, write):
    consumer = env([make_msg(4)], lambda v, c: None)

    write.assert_not_called()
    assert committed(consumer) == [(0, 5)]


def test_kafka_error_message_raises_and_still_closes(env):
    from confluent_kafka import KafkaException

    with pytest.raises(KafkaException):
        env([make_msg(0, error="broker error")], lambda v, c: {"a": 1})

    env.consumer.close.assert_called_once()


def test_failed_final_flush_is_raised_and_consumer_closed(env, write):
    write.side_effect = RuntimeError("minio down")

    with pytest.raises(RuntimeError, match="minio down"):
        env([make_msg(0)], lambda v, c: {"a": 1})

    env.consumer.commit.assert_not_called()
    env.consumer.close.assert_called_once()
