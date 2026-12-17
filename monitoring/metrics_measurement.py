import time


def measure_batch(client, batch_id, process_func, batch, extract_event_time_ms):
    """Runs process_func on the batch and measures duration and latency.

    An empty batch has no latencies to average, so it is skipped:
    process_func is not called and (None, None) is returned. Callers pass
    the None metrics on to write_pipeline_metrics, which ignores them.
    """
    if not batch:
        return None, None

    start = time.perf_counter()
    result = process_func(client, batch)
    batch_duration_ms = int((time.perf_counter() - start) * 1000)

    latencies = [
        receipt_time_ms - extract_event_time_ms(record)
        for record, receipt_time_ms in batch
    ]

    metrics = {
        "batch_duration_ms": batch_duration_ms,
        "records_processed": len(batch),
        "avg_latency_ms": sum(latencies) / len(latencies),
        "max_latency_ms": max(latencies),
        "p95_latency_ms": sorted(latencies)[int(0.95 * (len(latencies) - 1))],
    }
    return result, metrics
