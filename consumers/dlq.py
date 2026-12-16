# consumers/dlq.py
"""
Shared Dead Letter Queue publisher for all consumers.

One module so every layer (bronze MinIO, bronze ClickHouse, silver) writes
the same payload format to the same topic.

The consumer loop is the hot path, so publishing here never blocks on
delivery and never raises:
  * produce() is async; delivery is confirmed in a callback (poll(0) serves it).
  * any failure is logged (with the hex payload as a last-resort copy) and
    send_to_dlq returns False instead of killing the consumer.
  * flush_dlq() drains the queue once, on shutdown.
"""

import json
import logging
from datetime import datetime, timezone

from decouple import config

from clients.kafka_clients import get_producer
from monitoring.prometheus_metrics import dlq_messages_total

logger = logging.getLogger("DLQ publisher")

DLQ_TOPIC = config("DLQ_TOPIC", default="trade_streams_avro_dlq")
DLQ_FLUSH_TIMEOUT_SEC = 10

_dlq_producer = None


def _get_dlq_producer():
    """Lazy init, so importing this module never opens a Kafka connection."""
    global _dlq_producer
    if _dlq_producer is None:
        _dlq_producer = get_producer()
    return _dlq_producer


def _make_delivery_callback(payload):
    """Callback bound to one payload: the metric counts only confirmed delivery."""

    def on_delivery(err, _msg):
        if err is not None:
            logger.error(
                "DLQ delivery failed: %s | group=%s topic=%s partition=%s offset=%s "
                "original_message=%s",
                err,
                payload["consumer_group"],
                payload["source_topic"],
                payload["source_partition"],
                payload["source_offset"],
                payload["original_message"],
            )
            return
        dlq_messages_total.inc()

    return on_delivery


def _produce(producer, key, value, callback):
    """produce(); on a full local queue drain it once (bounded) and retry once."""
    kwargs = dict(topic=DLQ_TOPIC, key=key, value=value, callback=callback)
    try:
        producer.produce(**kwargs)
    except BufferError:
        producer.flush(DLQ_FLUSH_TIMEOUT_SEC)
        producer.produce(**kwargs)


def send_to_dlq(msg, error, error_type, consumer_group):
    """Publishes a failed Kafka message to the DLQ without blocking or raising.

    Returns True if the message was queued for delivery, False if it could not
    be queued (it is then logged with its hex payload). True is not a delivery
    confirmation: that arrives in the callback and is counted in the metric.

    consumer_group is in the payload because all three consumers read the
    same topic: one bad message lands in the DLQ once per group, and
    without it there is no way to tell which consumer rejected it.
    """
    value = msg.value()
    payload = {
        "source_topic": msg.topic(),
        "source_partition": msg.partition(),
        "source_offset": msg.offset(),
        "consumer_group": consumer_group,
        "error_type": error_type,
        "error_message": str(error),
        "failed_at": datetime.now(timezone.utc).isoformat(),
        # Hex preserves the original bytes for replay.
        "original_message": value.hex() if value is not None else None,
    }

    try:
        producer = _get_dlq_producer()
        _produce(
            producer,
            key=msg.key(),
            value=json.dumps(payload).encode("utf-8"),
            callback=_make_delivery_callback(payload),
        )
        producer.poll(0)  # serves delivery callbacks of earlier messages
    except Exception:
        logger.exception(
            "Could not queue message for DLQ: group=%s topic=%s partition=%s "
            "offset=%s original_message=%s",
            consumer_group,
            payload["source_topic"],
            payload["source_partition"],
            payload["source_offset"],
            payload["original_message"],
        )
        return False

    logger.warning(
        "Message queued for DLQ: group=%s topic=%s partition=%s offset=%s",
        consumer_group,
        payload["source_topic"],
        payload["source_partition"],
        payload["source_offset"],
    )
    return True


def flush_dlq(timeout=DLQ_FLUSH_TIMEOUT_SEC):
    """Drains the DLQ producer once, at consumer shutdown.

    Returns the number of messages still undelivered (0 if nothing was
    ever sent). Never raises, so it is safe inside `finally`.
    """
    if _dlq_producer is None:
        return 0
    try:
        remaining = _dlq_producer.flush(timeout)
    except Exception:
        logger.exception("DLQ flush failed")
        return -1
    if remaining:
        logger.warning("DLQ flush timed out: %s messages undelivered", remaining)
    return remaining