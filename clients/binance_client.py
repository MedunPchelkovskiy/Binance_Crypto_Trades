import asyncio
import logging
import time

from binance_sdk_spot.spot import (
    Spot,
    SPOT_WS_STREAMS_PROD_URL,
    ConfigurationWebSocketStreams,
)
from decouple import config

from monitoring.prometheus_metrics import (
    binance_callback_errors_total,
    binance_connection_attempts_total,
    binance_connection_errors,
    binance_last_message_timestamp_seconds,
    binance_message_rate,
    binance_messages_received_total,
    binance_reconnects_total,
    binance_stream_healthy,
)

logger = logging.getLogger("binance_client")

STREAM_TIMEOUT_SEC = 30
RECONNECT_DELAY_SEC = 5
MESSAGE_RATE_LOG_INTERVAL_SEC = 10

configuration_ws_streams = ConfigurationWebSocketStreams(
    stream_url=config("STREAM_URL", SPOT_WS_STREAMS_PROD_URL),
    reconnect_delay=5000,
    reconnect_attempts=3,
)

client = Spot(config_ws_streams=configuration_ws_streams)


def _mark_stream_down():
    """Health and rate must never keep their last value after the stream is gone."""
    binance_stream_healthy.set(0)
    binance_message_rate.set(0)


async def stream_agg_trades(symbols, on_message):
    # binance_reconnects_total counts only real reconnects: a successful
    # connection after an earlier successful one. Attempts have their own metric.
    has_connected = False

    while True:

        connection = None
        last_message_received = time.monotonic()
        message_count = 0  # messages in the current rate window
        messages_in_connection = 0  # messages since this connection was opened
        rate_window_start = time.monotonic()

        def tracked_message(data):
            nonlocal last_message_received
            nonlocal message_count
            nonlocal messages_in_connection

            last_message_received = time.monotonic()
            message_count += 1
            messages_in_connection += 1

            binance_messages_received_total.inc()
            binance_last_message_timestamp_seconds.set(time.time())

            # An exception here would escape into the SDK callback machinery,
            # so it is contained, logged and counted instead.
            try:
                on_message(data)
            except Exception:
                binance_callback_errors_total.inc()
                logger.exception("on_message failed, message skipped")

        try:
            binance_connection_attempts_total.inc()
            logger.info("Connecting to Binance WebSocket... has_connected=%s", has_connected)

            connection = await client.websocket_streams.create_connection()

            if has_connected:
                binance_reconnects_total.inc()
            has_connected = True

            for symbol in symbols:
                stream = await connection.agg_trade(symbol=symbol)
                stream.on("message", tracked_message)

            logger.info("Binance WebSocket connected. Streams: %s", ", ".join(symbols))

            # The silence timer starts after the subscriptions are in place.
            last_message_received = time.monotonic()
            rate_window_start = time.monotonic()

            while True:

                await asyncio.sleep(1)

                now = time.monotonic()
                silence_duration = now - last_message_received

                if silence_duration >= STREAM_TIMEOUT_SEC:
                    _mark_stream_down()
                    logger.warning(
                        "Binance WebSocket unhealthy: no messages for %.1f seconds. Reconnecting...",
                        silence_duration,
                    )
                    break  # the connection is closed in finally

                # Healthy = messages really flow on this connection, not just "connected".
                binance_stream_healthy.set(1 if messages_in_connection else 0)

                if now - rate_window_start >= MESSAGE_RATE_LOG_INTERVAL_SEC:
                    elapsed = now - rate_window_start
                    message_rate = message_count / elapsed
                    binance_message_rate.set(message_rate)
                    logger.info(
                        "BINANCE STREAM: %.1f messages/sec (%s messages)",
                        message_rate,
                        message_count,
                    )

                    message_count = 0
                    rate_window_start = now

        except asyncio.CancelledError:
            raise

        except Exception as e:
            binance_connection_errors.inc()
            logger.error("Binance WebSocket error: %s", e, exc_info=True)

        finally:
            # Every way out of the connection (silence, error, cancel) ends here.
            _mark_stream_down()

            if connection:
                try:
                    await connection.close_connection(close_session=False)
                except Exception as e:
                    logger.debug("Error while closing Binance WebSocket: %s", e)

        logger.info("Reconnecting to Binance WebSocket in %s seconds...", RECONNECT_DELAY_SEC)

        await asyncio.sleep(RECONNECT_DELAY_SEC)