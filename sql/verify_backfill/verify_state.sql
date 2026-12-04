CREATE TABLE trades.verify_state
(
    symbol              LowCardinality(String),
    run_id              String,
    from_id             Int64,
    to_id               Int64,
    verified_up_to_id   Int64,
    bronze_uniq         UInt64,
    bronze_expected     UInt64,
    silver_uniq         UInt64,
    silver_expected     UInt64,
    bronze_gap_ranges   UInt32,
    silver_gap_ranges   UInt32,
    ranges_closed       UInt32,
    ranges_reopened     UInt32,
    updated_at          DateTime64(6) DEFAULT now64(6)
)
ENGINE = MergeTree
ORDER BY (symbol, updated_at);