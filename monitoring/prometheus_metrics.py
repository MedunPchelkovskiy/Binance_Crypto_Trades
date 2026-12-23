from prometheus_client import Counter, Histogram, Gauge

# ingestion metrics

validation_errors_total = Counter(
    "validation_errors_total",
    "Total number of trade validation errors"
)

validation_duration_seconds = Histogram(
    "validation_duration_seconds",
    "Time spent validating trade messages"
)

serialization_errors_total = Counter(
    "serialization_errors_total",
    "Total number of trade serialization errors"
)

serialization_duration_seconds = Histogram(
    "serialization_duration_seconds",
    "Time spent serializing trade messages"
)

kafka_delivery_errors_total = Counter(
    "kafka_delivery_errors_total",
    "Total number of trade delivery errors"
)

# Producer performance metrics

produce_call_duration_seconds = Histogram(
    "produce_call_duration_seconds",
    "Time spent producing messages to Kafka"
)

kafka_delivered_total = Counter(
    "kafka_delivered_total",
    "Total number of trades delivered"
)

kafka_produce_latency_seconds = Histogram(
    "kafka_produce_latency_seconds",
    "kafka delivery health"
)

binance_messages_received_total = Counter(
    "trades_received_total",
    "Total number of trades received"
)

binance_reconnects_total = Counter(
    "binance_reconnects_total",
    "Total number of real Binance WebSocket reconnects (the first connection is not counted)"
)

binance_connection_attempts_total = Counter(
    "binance_connection_attempts_total",
    "Total number of Binance WebSocket connection attempts, including the first and failed ones"
)

binance_connection_errors = Counter(
    "binance_connection_errors",
    "Total number of Binance WebSocket connection errors"
)

binance_callback_errors_total = Counter(
    "binance_callback_errors_total",
    "Unexpected exceptions raised by the message callback (not validation/serialization errors)"
)

produce_errors_total = Counter(
    "produce_errors_total",
    "Total number of Kafka producer errors"
)

binance_stream_healthy = Gauge(
    "binance_stream_healthy",
    "1 while messages flow on the current connection, 0 on silence, error or disconnect"
)

binance_message_rate = Gauge(
    "binance_message_rate",
    "Binance messages per second over the last 10 s window, 0 while disconnected"
)

binance_last_message_timestamp_seconds = Gauge(
    "binance_last_message_timestamp_seconds",
    "Unix time of the last message received from Binance"
)

# consumers metrics:

# bronze minio consumer

batch_to_minio_counter = Counter(
    "batch_to_minio_counter",
    "Total number of Minio batch transactions"
)

records_counter = Counter(
    "records_to_minio_total",
    "Total records written to MinIO"
)

last_batch_timestamp = Gauge(
    "last_batch_to_minio_timestamp_seconds",
    "Unix timestamp of the last batch written to MinIO"
)

batch_wait_seconds = Histogram(
    "batch_wait_seconds",
    "Time a batch waits in the buffer before being flushed"
)

batch_duration_seconds = Histogram(
    "batch_duration_seconds",
    "Time spent writing a batch to MinIO"
)

# clickhouse silver consumer

batch_clickhouse_insert_duration = Histogram(
    "batch_clickhouse_insert_duration",
    "Time spent writing a batch to ClickHouse"
)

dlq_messages_total = Counter(
    "dlq_messages_total",
    "Total number of DLQ messages"
)

clickhouse_records_counter = Counter(
    "records_to_clickhouse_total",
    "Total records written to clickhouse"
)

deserialization_errors_total = Counter(
    "deserialization_errors_total",
    "Count of Avro deserialization failures in silver consumer"
)

silver_buffer_size = Gauge(
    "silver_buffer_size",
    "Current number of records waiting in buffer before flush"
)
duplicates_dropped_total = Counter(
    "clickhouse_duplicates_dropped_total",
    "Trades dropped by drop_existing before insert",
)
last_flush_timestamp = Gauge(
    "clickhouse_last_flush_timestamp_seconds",
    "Unix time of the last successful batch flush",
)
