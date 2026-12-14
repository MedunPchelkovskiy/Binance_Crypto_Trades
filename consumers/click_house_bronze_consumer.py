# ingestion/clickhouse_consumer.py
"""
ClickHouse consumer.

Reads trade messages from Kafka (Avro, wire format with Schema Registry),
buffers them into batches, and inserts them into ClickHouse for fast
analytical queries and dashboarding (e.g. Grafana).

This consumer runs independently from minio_bronze_consumer.py (fan-out from
the same Kafka topic, separate consumer group) — MinIO remains the
source-of-truth raw archive, ClickHouse is a query-optimized sink.

Manual offset commit — only after a successful insert into ClickHouse.
If the insert fails, messages are re-consumed on next start (at-least-once).
"""
import logging
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import start_http_server

from clients.kafka_clients import get_avro_deserializer, get_consumer
from clients.clickhouse_clients import get_clickhouse_client
from consumers.dedup import drop_existing
from consumers.dlq import send_to_dlq
from monitoring.logging_config import setup_logging
from monitoring.metrics_measurement import measure_batch
from monitoring.metrics_to_clickhouse import write_pipeline_metrics
from monitoring.prometheus_metrics import (
    batch_clickhouse_insert_duration, clickhouse_records_counter,
    deserialization_errors_total, duplicates_dropped_total, last_flush_timestamp,
)

logger = logging.getLogger("clickhouse_bronze_consumer")

# --- Configuration ---

TOPIC = "trade_streams_avro_dev"
CONSUMER_GROUP = "clickhouse-consumer-group"

BATCH_SIZE = 500  # number of records before a forced flush
BATCH_TIMEOUT_SEC = 30  # max wait before flush, even if batch is not full

CLICKHOUSE_TABLE = "binance_agg_trades_bronze"

# Column order must match the INSERT below and the table schema
COLUMN_NAMES = ["e", "E", "s", "a", "p", "q", "f", "l", "T", "m", "M"]

# Used by the duplicate check; T is part of the primary key (s, T).
TIME_FILTER = "T BETWEEN {t_min:Int64} AND {t_max:Int64}"

def record_to_row(record):
    """Maps a deserialized Avro record (dict) to a row tuple matching COLUMN_NAMES."""
    return tuple(record[col] for col in COLUMN_NAMES)


def write_batch_to_clickhouse(clickhouse_client, records):
    """Inserts a batch of records into ClickHouse."""
    batch_insert_start = time.monotonic()
    batch = [r for r, _ in records]
    new_records = drop_existing(
        clickhouse_client, CLICKHOUSE_TABLE, batch,
        symbol_col="s", id_col="a", time_filter=TIME_FILTER,
    )
    dropped = len(batch) - len(new_records)
    if dropped:
        duplicates_dropped_total.inc(dropped)
        logger.warning("Dropped %s duplicate trades before insert", dropped)
    rows = [record_to_row(r) for r in new_records]
    clickhouse_client.insert(CLICKHOUSE_TABLE, rows, column_names=COLUMN_NAMES)
    clickhouse_records_counter.inc(len(rows))
    batch_clickhouse_insert_duration.observe(time.monotonic() - batch_insert_start)
    logger.info(f"Inserted batch into ClickHouse: {len(rows)} rows")


def main():
    setup_logging("clickhouse_bronze_consumer")
    clickhouse_client = get_clickhouse_client()
    consumer = get_consumer(CONSUMER_GROUP)
    consumer.subscribe([TOPIC])
    avro_deserializer = get_avro_deserializer()

    buffer_records = []
    last_offsets = {}
    last_flush_time = time.monotonic()

    logger.info(f"ClickHouse consumer started, listening on topic '{TOPIC}'...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            timed_out = time.monotonic() - last_flush_time >= BATCH_TIMEOUT_SEC

            if msg is None:
                if buffer_records and timed_out:
                    batch_id = str(uuid.uuid4())
                    result, metrics = measure_batch(
                        clickhouse_client,
                        batch_id,
                        write_batch_to_clickhouse,
                        buffer_records,
                        extract_event_time_ms=lambda r: r["E"]  # bronze event time от Binance
                    )
                    try:
                        write_pipeline_metrics(
                            clickhouse_client,
                            layer="bronze",
                            batch_id=batch_id,
                            batch_timestamp=datetime.now(timezone.utc),
                            metrics=metrics,
                        )
                    except Exception as e:
                        logger.warning("Write pipeline metrics failed: %s", e, exc_info=True)

                    # write_batch_to_clickhouse(buffer_records)
                    consumer.commit(offsets=list(last_offsets.values()), asynchronous=False)
                    last_flush_timestamp.set(time.time())
                    buffer_records.clear()
                    last_offsets.clear()
                    last_flush_time = time.monotonic()
                continue

            if msg.error():
                raise KafkaException(msg.error())

            try:
                record = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC, MessageField.VALUE),
                )
            except Exception as e:
                logger.error(f"Deserialization ERROR (skip record): {e}")
                deserialization_errors_total.inc()
                send_to_dlq(
                    msg,
                    e,
                    "avro_deserialization",
                    CONSUMER_GROUP
                )
                continue

            if record is not None:
                receipt_time_ms = int(time.time() * 1000)
                buffer_records.append((record, receipt_time_ms))
                last_offsets[msg.partition()] = TopicPartition(
                    msg.topic(), msg.partition(), msg.offset() + 1
                )

            if len(buffer_records) >= BATCH_SIZE or timed_out:
                if buffer_records:
                    batch_id = str(uuid.uuid4())
                    result, metrics = measure_batch(
                        clickhouse_client,
                        batch_id,
                        write_batch_to_clickhouse,
                        buffer_records,
                        extract_event_time_ms=lambda r: r["E"]  # bronze event time от Binance
                    )
                    try:
                        write_pipeline_metrics(
                            clickhouse_client,
                            layer="bronze",
                            batch_id=batch_id,
                            batch_timestamp=datetime.now(timezone.utc),
                            metrics=metrics,
                        )
                    except Exception as e:
                        logger.warning("Write pipeline metrics failed: %s", e, exc_info=True)

                    # write_batch_to_clickhouse(buffer_records)
                    consumer.commit(offsets=list(last_offsets.values()), asynchronous=False)
                    last_flush_timestamp.set(time.time())
                    buffer_records.clear()
                    last_offsets.clear()
                    last_flush_time = time.monotonic()

    except KeyboardInterrupt:
        logging.warning("\nClickHouse consumer stopped by user.")
    finally:
        try:
            if buffer_records:
                batch_id = str(uuid.uuid4())
                result, metrics = measure_batch(
                    clickhouse_client,
                    batch_id,
                    write_batch_to_clickhouse,
                    buffer_records,
                    extract_event_time_ms=lambda r: r["E"]  # bronze event time от Binance
                )
                try:
                    write_pipeline_metrics(
                        clickhouse_client,
                        layer="bronze",
                        batch_id=batch_id,
                        batch_timestamp=datetime.now(timezone.utc),
                        metrics=metrics,
                    )
                except Exception as e:
                    logger.warning("Write pipeline metrics failed: %s", e, exc_info=True)

                # write_batch_to_clickhouse(buffer_records)
                # Commit only up to the last buffered message, not the consumer
                # position, which may already be past a message that failed DLQ.
                consumer.commit(offsets=list(last_offsets.values()), asynchronous=False)
        finally:
            consumer.close()


if __name__ == "__main__":
    start_http_server(8006, addr="0.0.0.0")
    main()
