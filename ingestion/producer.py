import asyncio
import functools
import logging
import time

from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import start_http_server

from clients.binance_client import stream_agg_trades
from clients.kafka_clients import get_producer, get_avro_serializer
from monitoring.logging_config import setup_logging
from ingestion.validation import Trade
from monitoring.prometheus_metrics import (
    validation_errors_total,
    serialization_errors_total,
    produce_errors_total,
    kafka_delivery_errors_total,
    kafka_delivered_total,
    kafka_produce_latency_seconds,
    validation_duration_seconds,
    serialization_duration_seconds,
    produce_call_duration_seconds,
)

logger = logging.getLogger("producer")

TOPIC = "trade_streams_avro_dev"
FLUSH_TIMEOUT_SEC = 30
BUFFER_FULL_POLL_SEC = 1.0


def delivery_report(err, msg, start_time):
    """Delivery callback. The send time arrives as an argument (via partial),
    so there is no shared dict that can collide between symbols or leak."""
    if err is not None:
        kafka_delivery_errors_total.inc()
        logger.error("Delivery failed for record: %s", err)
    else:
        kafka_delivered_total.inc()
        logger.debug(
            "Delivered: topic=%s, partition=%s, offset=%s",
            msg.topic(), msg.partition(), msg.offset(),
        )
    kafka_produce_latency_seconds.observe(time.monotonic() - start_time)


def _produce(producer, key, value, callback):
    """Produces one message. If the local queue is full, serves delivery
    callbacks for a moment to free space and retries once; a second
    BufferError propagates to the caller."""
    try:
        producer.produce(topic=TOPIC, key=key, value=value, callback=callback)
    except BufferError:
        logger.warning("Producer queue is full, waiting %.1fs and retrying", BUFFER_FULL_POLL_SEC)
        producer.poll(BUFFER_FULL_POLL_SEC)
        producer.produce(topic=TOPIC, key=key, value=value, callback=callback)


def on_trade_message(data, avro_serializer, producer):
    logger.debug(f"On trade message data {data}")

    # Level 1: validation
    validation_start = time.perf_counter()
    try:
        trade = Trade.model_validate(data.to_dict())
    except Exception as e:
        validation_errors_total.inc()
        logger.error(f"Validation ERROR: {e}")
        return
    finally:
        validation_duration_seconds.observe(time.perf_counter() - validation_start)

    # Level 2: serialization
    context = SerializationContext(TOPIC, MessageField.VALUE)
    serialization_start = time.perf_counter()
    try:
        serialized_value = avro_serializer(trade.model_dump(), context)
    except Exception as e:
        serialization_errors_total.inc()
        logger.error(f"Serialisation ERROR: {e}")
        return
    finally:
        serialization_duration_seconds.observe(time.perf_counter() - serialization_start)

    # Level 3: transport
    callback = functools.partial(delivery_report, start_time=time.monotonic())
    produce_start = time.perf_counter()
    try:
        _produce(producer, str(trade.a), serialized_value, callback)
        producer.poll(0)
    except Exception as e:
        produce_errors_total.inc()
        logger.error(f"Produce ERROR: {e}")
    finally:
        produce_call_duration_seconds.observe(time.perf_counter() - produce_start)


async def main():
    setup_logging("producer")
    producer = get_producer()
    avro_serializer = get_avro_serializer()
    symbols = ["bnbusdt", "btcusdt", "ethusdt"]
    callback = functools.partial(on_trade_message, avro_serializer=avro_serializer, producer=producer)
    try:
        await stream_agg_trades(symbols, callback)
    finally:
        logger.info("Flushing the queue and closing the producer...")
        remaining = producer.flush(FLUSH_TIMEOUT_SEC)
        if remaining:
            logger.error("%s messages were not delivered before shutdown", remaining)


if __name__ == "__main__":
    start_http_server(8003, addr="0.0.0.0")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Script is stopped by customer.")

        # just for CI image rebuild trigger