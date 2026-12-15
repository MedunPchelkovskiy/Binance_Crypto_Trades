# tests/unit/test_on_trade_message.py
from unittest.mock import MagicMock, patch

from ingestion import producer as producer_module


class FakeTradeData:
    """Mimics the raw data object passed into on_trade_message (has .to_dict())."""
    def __init__(self, data_dict):
        self._data = data_dict

    def to_dict(self):
        return self._data


def valid_trade_dict():
    return {
        "e": "aggTrade",
        "E": 1789215829640,
        "s": "BNBUSDT",
        "a": 857488061,
        "p": "736.01000000",
        "q": "0.52400000",
        "f": 1584058807,
        "l": 1584058807,
        "T": 1789215829639,
        "m": False,
        "M": True,
    }


def send(producer=None, serializer=None, data=None):
    producer = producer or MagicMock()
    serializer = serializer or MagicMock(return_value=b"fake-bytes")
    producer_module.on_trade_message(
        FakeTradeData(data if data is not None else valid_trade_dict()),
        avro_serializer=serializer,
        producer=producer,
    )
    return producer, serializer


# --- Normal case: valid trade goes through validation + produce ---
def test_valid_trade_calls_produce_with_topic_key_value_and_callback():
    producer, _ = send()

    producer.produce.assert_called_once()
    kwargs = producer.produce.call_args.kwargs
    assert kwargs["topic"] == "trade_streams_avro_dev"
    assert kwargs["key"] == "857488061"
    assert kwargs["value"] == b"fake-bytes"
    assert callable(kwargs["callback"])
    producer.poll.assert_called_with(0)


# --- Invalid trade: validation error counted, nothing serialized or produced ---
def test_invalid_trade_skips_serialization_and_produce():
    with patch.object(producer_module, "validation_errors_total") as mock_counter:
        producer, serializer = send(data={"s": "BNBUSDT"})  # missing required fields

        producer.produce.assert_not_called()
        serializer.assert_not_called()
        mock_counter.inc.assert_called_once()


# --- Serialization failure: counted as serialization error only ---
def test_serialization_error_is_counted_separately_and_skips_produce():
    with patch.object(producer_module, "serialization_errors_total") as mock_ser, \
         patch.object(producer_module, "produce_errors_total") as mock_prod:
        producer, _ = send(serializer=MagicMock(side_effect=Exception("boom")))

        producer.produce.assert_not_called()
        mock_ser.inc.assert_called_once()
        mock_prod.inc.assert_not_called()


# --- Produce failure: counted as produce error, not as serialization error ---
def test_produce_error_is_counted_as_produce_error_not_serialization():
    producer = MagicMock()
    producer.produce.side_effect = Exception("broker down")
    with patch.object(producer_module, "serialization_errors_total") as mock_ser, \
         patch.object(producer_module, "produce_errors_total") as mock_prod:
        send(producer=producer)

        mock_prod.inc.assert_called_once()
        mock_ser.inc.assert_not_called()


# --- Full local queue: one retry after poll, trade is not lost ---
def test_buffer_error_is_retried_once_after_poll():
    producer = MagicMock()
    producer.produce.side_effect = [BufferError(), None]
    with patch.object(producer_module, "produce_errors_total") as mock_prod:
        send(producer=producer)

        assert producer.produce.call_count == 2
        producer.poll.assert_any_call(producer_module.BUFFER_FULL_POLL_SEC)
        mock_prod.inc.assert_not_called()


# --- Queue still full after the retry: counted as produce error, no crash ---
def test_buffer_error_twice_is_counted_as_produce_error():
    producer = MagicMock()
    producer.produce.side_effect = [BufferError(), BufferError()]
    with patch.object(producer_module, "produce_errors_total") as mock_prod:
        send(producer=producer)

        assert producer.produce.call_count == 2
        mock_prod.inc.assert_called_once()


# --- The callback carries its own start time and records latency ---
def test_callback_passed_to_produce_records_latency():
    producer, _ = send()
    callback = producer.produce.call_args.kwargs["callback"]

    with patch.object(producer_module, "kafka_delivered_total") as mock_delivered, \
         patch.object(producer_module, "kafka_produce_latency_seconds") as mock_latency:
        callback(None, MagicMock())

        mock_delivered.inc.assert_called_once()
        mock_latency.observe.assert_called_once()


# --- Each message gets its own callback (no shared state between trades) ---
def test_each_message_gets_its_own_callback():
    producer = MagicMock()
    send(producer=producer)
    send(producer=producer)

    callbacks = [c.kwargs["callback"] for c in producer.produce.call_args_list]
    assert callbacks[0] is not callbacks[1]


# --- Duration metrics are observed once per stage on the happy path ---
def test_duration_metrics_are_observed_once_each():
    with patch.object(producer_module, "validation_duration_seconds") as mock_val, \
         patch.object(producer_module, "serialization_duration_seconds") as mock_ser, \
         patch.object(producer_module, "produce_call_duration_seconds") as mock_prod:
        send()

        mock_val.observe.assert_called_once()
        mock_ser.observe.assert_called_once()
        mock_prod.observe.assert_called_once()


# --- Duration is observed even when the stage fails ---
def test_validation_duration_is_observed_on_failure():
    with patch.object(producer_module, "validation_duration_seconds") as mock_val:
        send(data={"s": "BNBUSDT"})

        mock_val.observe.assert_called_once()


# --- Same id for different symbols no longer interferes (no shared dict) ---
def test_same_agg_trade_id_for_two_symbols_both_produced():
    producer = MagicMock()
    btc = valid_trade_dict()
    eth = valid_trade_dict()
    btc["s"], eth["s"] = "BTCUSDT", "ETHUSDT"

    send(producer=producer, data=btc)
    send(producer=producer, data=eth)

    assert producer.produce.call_count == 2
