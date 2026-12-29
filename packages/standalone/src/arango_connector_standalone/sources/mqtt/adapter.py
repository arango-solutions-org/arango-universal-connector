"""MQTT source: receives messages from a broker and acknowledges each once it is saved."""

from __future__ import annotations

import logging
import queue
import threading

from arango_connector.envelope import Envelope
from arango_connector.sources.mqtt.client import MqttClient, MqttError, MqttMessage
from arango_connector.sources.mqtt.normalize import NormalizeOptions, normalize
from arango_connector_standalone.sources.base import EmitFn, SourceAdapter

logger = logging.getLogger(__name__)

# Waits are sliced so signal handlers on the main thread get a chance to run.
_WAIT_SLICE_SECONDS = 0.5
_DROP_LOG_EVERY = 1000


class MqttAdapter(SourceAdapter):
    """Saves messages in the order they arrive, acknowledging each only afterwards.

    The client's network thread puts messages on a queue and :meth:`start` takes them off,
    so a slow write never delays the keep-alive pings. Unacknowledged messages are sent
    again by the broker, which makes delivery at-least-once for QoS 1. The broker's session
    is the cursor, so the state store is not used.

    TODO(future): batch writes; see "Speed" in docs/design/mqtt.md.
    """

    name = "mqtt"

    def __init__(
        self, client: MqttClient, options: NormalizeOptions, *, queue_limit: int = 1000
    ) -> None:
        self._client = client
        self._options = options
        # Applies to QoS 0 only: the broker already limits unacknowledged QoS 1 messages.
        self._queue_limit = queue_limit
        # ``None`` only wakes the loop up.
        self._queue: queue.SimpleQueue[MqttMessage | None] = queue.SimpleQueue()
        self._stopped = threading.Event()
        self._error: MqttError | None = None
        # QoS 1 messages from connections before this one will be sent again.
        self._resent_before = 0
        self._received = self._saved = self._dropped = 0

    # -- client callbacks (network thread) -----------------------------------

    def _on_message(self, message: MqttMessage) -> None:
        self._received += 1
        if message.qos == 0 and self._queue.qsize() >= self._queue_limit:
            self._dropped += 1
            if self._dropped % _DROP_LOG_EVERY == 1:
                logger.warning(
                    "mqtt_messages_dropped reason=too_fast qos=0 total=%s", self._dropped
                )
            return
        self._queue.put(message)

    def _on_connected(self, connection: int, session_present: bool) -> None:
        # Without a session the broker has forgotten them, so what is queued must be saved.
        if session_present:
            self._resent_before = connection

    def _on_failure(self, error: MqttError) -> None:
        self._error = error
        self._queue.put(None)

    # -- main loop -----------------------------------------------------------

    def start(self, emit: EmitFn) -> None:
        """Receive until :meth:`stop`. Raises ``MqttError`` if the broker turns us away."""
        if self._stopped.is_set():
            return
        logger.info(
            "mqtt_adapter_starting topics=%s", ",".join(str(t) for t in self._options.topics)
        )
        try:
            self._client.start(self._on_message, self._on_connected, self._on_failure)
            while not self._stopped.is_set():
                if self._error is not None:
                    logger.error("mqtt_adapter_failed error=%s", self._error)
                    raise self._error
                try:
                    message = self._queue.get(timeout=_WAIT_SLICE_SECONDS)
                except queue.Empty:
                    continue
                if message is not None:
                    self._process(message, emit)
        finally:
            self._client.stop()
            logger.info(
                "mqtt_adapter_stopped received=%s saved=%s dropped=%s",
                self._received,
                self._saved,
                self._dropped,
            )

    def _process(self, message: MqttMessage, emit: EmitFn) -> None:
        if message.qos > 0 and message.connection < self._resent_before:
            logger.debug("mqtt_message_superseded topic=%s", message.topic)
            return
        for envelope in self._normalize(message):
            # Returns once the envelope is written or dead-lettered. If it ever raised, the
            # connector would stop with the message unacknowledged, and get it again.
            emit(envelope)
        self._saved += 1
        self._client.ack(message)

    def _normalize(self, message: MqttMessage) -> list[Envelope]:
        try:
            return normalize(message, self._options)
        except Exception:
            # One bad message never stops the connector. Its body is not logged.
            logger.exception("mqtt_message_failed topic=%s", message.topic)
            return []

    def stop(self) -> None:
        """Unblock :meth:`start`. Safe to call more than once, and from a signal handler."""
        self._stopped.set()
