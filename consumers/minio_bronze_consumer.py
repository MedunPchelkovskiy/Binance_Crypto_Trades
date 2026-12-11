# ingestion/minio_bronze_consumer.py
"""
Bronze layer consumer.

Reads trade messages from Kafka (Avro, wire format with Schema Registry),
buffers them into batches, and writes them to MinIO as standard
Avro Object Container Files (self-describing - the schema is embedded
in the file; downstream readers do not need the Schema Registry).

Partitioning by date/hour: bronze/dt=YYYY-MM-DD/hour=HH/<uuid>.avro

Manual offset commit - only after a successful write to MinIO. If the write
fails, the messages are re-consumed on the next startup (at-least-once).
"""

import io
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone

import fastavro
from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import start_http_server

from clients.kafka_clients import get_avro_deserializer, get_consumer
from clients.s3_clients import get_s3_client
from consumers.dlq import send_to_dlq
from monitoring.logging_config import setup_logging
from monitoring.prometheus_metrics import batch_to_minio_counter, last_batch_timestamp, records_counter, \
    batch_wait_seconds, batch_duration_seconds
from schemas.trade_schema import AVRO_TRADE_SCHEMA

logger = logging.getLogger("bronze_minio_consumer")

# --- Configuration ---

TOPIC = "trade_streams_avro_dev"
CONSUMER_GROUP = "bronze-consumer-group"

BATCH_SIZE = 500  # number of records before a forced flush
BATCH_TIMEOUT_SEC = 30  # max wait (from the first record of a batch) before flush

BUCKET_NAME = "trades-bronze-avro"

_raw_schema = json.loads(AVRO_TRADE_SCHEMA)
parsed_schema = fastavro.parse_schema(_raw_schema)


def write_batch_to_minio(s3_client, records):
    """Serializes the batch as an Avro OCF in memory and uploads it to MinIO."""
    buffer = io.BytesIO()
    fastavro.writer(buffer, parsed_schema, records)
    buffer.seek(0)

    now = datetime.now(timezone.utc)
    key = (
        f"bronze/dt={now.strftime('%Y-%m-%d')}/hour={now.strftime('%H')}/"
        f"{uuid.uuid4()}.avro"
    )

    s3_client.put_object(Bucket=BUCKET_NAME, Key=key, Body=buffer.getvalue())

    batch_to_minio_counter.inc()
    last_batch_timestamp.set(now.timestamp())
    records_counter.inc(len(records))

    logger.info("Bronze batch uploaded: %s (%s records)", key, len(records))


def commit_offsets(consumer, last_offsets):
    """Commits the next-to-read offset per partition and clears the tracker."""
    if not last_offsets:
        return
    consumer.commit(offsets=list(last_offsets.values()), asynchronous=False)
    last_offsets.clear()


def flush_batch(consumer, s3_client, buffer_records, last_offsets, batch_start_time):
    """Writes the buffered batch to MinIO, then commits offsets and clears state.

    Offsets are committed only after a successful write. If the write or the
    commit raises, buffer and offsets stay untouched (nothing is lost).
    Single place for all flush paths: size, timeout and shutdown.
    """
    if not buffer_records:
        return

    if batch_start_time is not None:
        batch_wait_seconds.observe(time.monotonic() - batch_start_time)

    write_start = time.monotonic()
    write_batch_to_minio(s3_client, buffer_records)
    batch_duration_seconds.observe(time.monotonic() - write_start)

    commit_offsets(consumer, last_offsets)
    buffer_records.clear()


def main(stop_event=None):
    stop_event = stop_event or threading.Event()
    setup_logging("bronze-minio-consumer")
    consumer = get_consumer(CONSUMER_GROUP)
    consumer.subscribe([TOPIC])
    avro_deserializer = get_avro_deserializer()
    s3_client = get_s3_client()

    buffer_records = []
    # partition -> TopicPartition(offset + 1) of the last message handled
    last_offsets = {}
    # Start of the current batch; None while the buffer is empty. The timeout
    # is measured from here, so a long silence never causes a 1-record flush.
    batch_start_time = None

    logger.info(f"Bronze minio consumer starting, listening topic {TOPIC} ...")

    def batch_timed_out():
        return (
            batch_start_time is not None
            and time.monotonic() - batch_start_time >= BATCH_TIMEOUT_SEC
        )

    try:
        while not stop_event.is_set():
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                if buffer_records and batch_timed_out():
                    flush_batch(consumer, s3_client, buffer_records, last_offsets, batch_start_time)
                    batch_start_time = None
                continue

            if msg.error():
                logger.error(f"Message error: {msg.error()}")
                raise KafkaException(msg.error())

            try:
                record = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC, MessageField.VALUE),
                )
            except Exception as e:
                logger.error(f"Deserialization ERROR (skip record, send to DLQ): {e}")
                # If this raises, last_offsets is not updated, so the final
                # commit never goes past a message that failed to reach the DLQ.
                send_to_dlq(msg, e, "avro_deserialization", CONSUMER_GROUP)
                last_offsets[msg.partition()] = TopicPartition(
                    msg.topic(), msg.partition(), msg.offset() + 1
                )
                # Buffered records are not yet in MinIO: their flush will commit
                # this offset too (it is higher). With an empty buffer, commit now.
                if not buffer_records:
                    commit_offsets(consumer, last_offsets)
                continue

            # Tracked for every successfully deserialized message, also when
            # record is None, so the offset is never stuck behind it.
            last_offsets[msg.partition()] = TopicPartition(
                msg.topic(), msg.partition(), msg.offset() + 1
            )

            if record is not None:
                if not buffer_records:  # first record of a new batch
                    batch_start_time = time.monotonic()
                buffer_records.append(record)
            elif not buffer_records:
                # Nothing buffered, nothing to write: commit the skipped message.
                commit_offsets(consumer, last_offsets)

            if buffer_records and (len(buffer_records) >= BATCH_SIZE or batch_timed_out()):
                flush_batch(consumer, s3_client, buffer_records, last_offsets, batch_start_time)
                batch_start_time = None

    except KeyboardInterrupt:
        logger.warning("Bronze consumer stopped by user.")
    finally:
        try:
            if buffer_records:
                flush_batch(consumer, s3_client, buffer_records, last_offsets, batch_start_time)
        except Exception:
            # Logged here so it is not lost if another error is already propagating.
            # The records stay uncommitted and are re-consumed on the next start.
            logger.exception("Final flush failed, %s records will be re-consumed", len(buffer_records))
            raise
        finally:
            consumer.close()


if __name__ == "__main__":
    start_http_server(8004, addr="0.0.0.0")
    logger.info("start_http_server(port: 8004, addr='0.0.0.0')")
    main()