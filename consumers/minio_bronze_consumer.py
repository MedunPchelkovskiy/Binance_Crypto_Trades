# ingestion/minio_bronze_consumer.py
"""
Bronze layer consumer.

Reads trade messages from Kafka (Avro, wire format with Schema Registry),
buffers them into batches, and writes them to MinIO as standard
Avro Object Container Files (self-describing—the schema is embedded
in the file; downstream readers do not need the Schema Registry).

Partitioning by date/time: bronze/dt=YYYY-MM-DD/hour=HH/<uuid>.avro

Manual offset commit—only after a successful write to MinIO. If the write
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
from confluent_kafka import KafkaException
from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import start_http_server

from clients.kafka_clients import get_avro_deserializer, get_consumer
from clients.s3_clients import get_s3_client
from consumers.dlq import send_to_dlq
from monitoring.logging_config import setup_logging
from monitoring.prometheus_metrics import batch_to_minio_counter, last_batch_timestamp, records_counter, \
    batch_wait_seconds, batch_duration_seconds
from schemas.trade_schema import AVRO_TRADE_SCHEMA

logger = logging.getLogger(__name__)

# --- Configuration ---

TOPIC = "trade_streams_avro_dev"
CONSUMER_GROUP = "bronze-consumer-group"

BATCH_SIZE = 500  # брой записи преди принудителен flush
BATCH_TIMEOUT_SEC = 30  # максимално чакане преди flush, дори при непълен batch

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


def main(stop_event=None):
    stop_event = stop_event or threading.Event()
    setup_logging("bronze-minio-consumer")
    consumer = get_consumer(CONSUMER_GROUP)
    consumer.subscribe([TOPIC])
    avro_deserializer = get_avro_deserializer()
    s3_client = get_s3_client()
    buffer_records = []
    last_flush_time = time.monotonic()
    batch_start_time = None

    logger.info(f"Bronze minio consumer starting, listening topic {TOPIC} ...")
    last_offsets = {}
    try:
        while not stop_event.is_set():
            msg = consumer.poll(timeout=1.0)

            timed_out = time.monotonic() - last_flush_time >= BATCH_TIMEOUT_SEC

            if msg is None:
                if buffer_records and timed_out:
                    write_batch_to_minio(s3_client, buffer_records)
                    consumer.commit(asynchronous=False, last_offsets=last_offsets)
                    buffer_records.clear()
                    last_flush_time = time.monotonic()
                continue

            if msg.error():
                logger.error(f"Message error: {msg.error()}")
                raise KafkaException(msg.error())

            try:
                record = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC, MessageField.VALUE),
                )
                last_offsets[msg.partition()] = msg.offset() + 1

            except Exception as e:
                logger.error(f"Deserialization ERROR (skip record and send it to dlq): {e}")
                send_to_dlq(
                    msg,
                    e,
                    "avro_deserialization",
                    CONSUMER_GROUP
                )
                last_offsets[msg.partition()] = msg.offset() + 1
                consumer.commit(asynchronous=False, last_offsets=last_offsets)
                continue

            if record is not None:
                if not buffer_records:  # first record of a new batch
                    batch_start_time = time.monotonic()
                buffer_records.append(record)

            if len(buffer_records) >= BATCH_SIZE or timed_out:
                if buffer_records:
                    batch_wait_seconds.observe(
                        time.monotonic() - batch_start_time
                    )

                    start = time.monotonic()
                    write_batch_to_minio(s3_client, buffer_records)
                    batch_duration_seconds.observe(
                        time.monotonic() - start
                    )
                    consumer.commit(asynchronous=False, last_offsets=last_offsets)
                    buffer_records.clear()
                    last_flush_time = time.monotonic()

    except KeyboardInterrupt:
        logger.error("\nBronze consumer stopped from customer.")
    finally:
        if buffer_records:
            write_batch_to_minio(s3_client, buffer_records)
            consumer.commit(asynchronous=False, last_offsets=last_offsets)
        consumer.close()


if __name__ == "__main__":
    start_http_server(8004, addr="0.0.0.0")
    logger.info("start_http_server(port: 8004, addr='0.0.0.0'")
    main()

