CREATE TABLE trades.gap_ledger
(
    symbol          LowCardinality(String),
    layer           LowCardinality(String),
    from_id         Int64,
    to_id           Int64,
    status          LowCardinality(String),
    retry_count     UInt16 DEFAULT 0,
    failure_reason  String DEFAULT '',
    run_id          String,
    found_at        DateTime64(6),
    updated_at      DateTime64(6) DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (symbol, layer, from_id, to_id);