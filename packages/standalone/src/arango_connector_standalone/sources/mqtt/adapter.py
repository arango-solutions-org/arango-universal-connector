"""MQTT source: receives messages from a broker and acknowledges each once it is saved."""

from __future__ import annotations

import logging
import queue
import threading
import time

from arango_connector.envelope import Envelope
from arango_connector.keys import key_part
from arango_connector.sources.mqtt.client import MqttClient, MqttError, MqttMessage
from arango_connector.sources.mqtt.normalize import NormalizeOptions, normalize
from arango_connector_standalone.sources.base import EmitFn, SourceAdapter
from arango_connector_standalone.state.base import StateStore

logger = logging.getLogger(__name__)

# Waits are sliced so signal handlers on the main thread get a chance to run.
_WAIT_SLICE_SECONDS = 0.5
# How often dropped messages are reported while they keep being dropped.
_REPORT_SECONDS = 10.0
# A broker that has a count of dropped messages sends it at once.
_DROP_COUNT_WAIT_SECONDS = 30.0
STATE_NAMESPACE = "mqtt"

# What went wrong and what to do about it, for people who read only the log. Another
# connector with the same topics would get every message again, hence "split".
_SPLIT_TOPICS = (
    "run more connectors and split the topics between them, each with its own MQTT_CLIENT_ID "
    "and a different part of MQTT_TOPICS"
)
_TOO_BUSY = (
    "queue overrun: messages arrive faster than a client can save them, so the broker's queue "
    "for that client filled up",
    f"if this connector is falling behind, {_SPLIT_TOPICS}; for short bursts, raise the "
    "broker's queue limit (max_queued_messages in Mosquitto). The count covers all clients of "
    "the broker, so it can also be another client that is behind",
)
_AWAY = (
    "queue overrun while this connector was disconnected: more messages arrived than the "
    "broker holds for a client",
    "raise the broker's queue limit (max_queued_messages in Mosquitto) to cover the longest "
    "time the connector may be away. The count covers all clients of the broker, so it can "
    "also be another client's queue",
)
_QOS_0 = (
    "queue overrun: QoS 0 messages arrive faster than this connector can save them",
    f"{_SPLIT_TOPICS}; or publish with QoS 1 and set MQTT_QOS=1, so that the broker queues "
    "bursts instead",
)
_SESSION_LOST = (
    "the broker no longer had this connector's session, so messages published while it was "
    "disconnected were not kept",
    "raise MQTT_SESSION_EXPIRY above the longest time the connector may be away, and check "
    "that the broker keeps sessions when it restarts (persistence in Mosquitto)",
)
_NO_COUNT = (
    "the broker does not share its count of dropped messages, so messages it drops cannot be "
    "reported",
    "let this account read MQTT_DROPPED_TOPIC, set it to the topic where your broker publishes "
    "the count, or leave it empty to turn these reports off",
)


class MqttAdapter(SourceAdapter):
    """Saves messages in the order they arrive, acknowledging each only afterwards.

    The client's network thread puts messages on a queue and :meth:`start` takes them off,
    so a slow write never delays the keep-alive pings. Unacknowledged messages are sent
    again by the broker, which makes delivery at-least-once for QoS 1.

    The broker's session is the cursor. The state store only remembers that there was one,
    and the broker's last count of dropped messages, so that messages lost while the
    connector was away are reported too. Every message known to be lost is logged as
    ``mqtt_messages_dropped`` or ``mqtt_session_lost``.

    TODO(future): batch writes; see "Speed" in docs/design/mqtt.md.
    """

    name = "mqtt"

    def __init__(
        self,
        client: MqttClient,
        options: NormalizeOptions,
        state: StateStore,
        *,
        client_id: str,
        watch_drops: bool = True,
        queue_limit: int = 1000,
        report_seconds: float = _REPORT_SECONDS,
    ) -> None:
        self._client = client
        self._options = options
        self._state = state
        self._state_key = key_part([options.broker, client_id])
        # Applies to QoS 0 only: the broker already limits unacknowledged QoS 1 messages.
        self._queue_limit = queue_limit
        # ``None`` only wakes the loop up.
        self._queue: queue.SimpleQueue[MqttMessage | None] = queue.SimpleQueue()
        self._stopped = threading.Event()
        self._error: MqttError | None = None
        # QoS 1 messages from connections before this one will be sent again.
        self._resent_before = 0
        self._received = self._saved = self._dropped = 0
        # Reporting. The network thread sets these; the main loop logs them.
        self._report_seconds = report_seconds
        self._reported_dropped = 0
        self._last_report = float("-inf")
        self._session_lost = False
        self._known = False  # a session existed before, in this run or an earlier one
        self._remembered = False
        self._broker_total: int | None = None
        self._broker_reported: int | None = None
        self._count_is_first = False  # since connecting, so it includes the time before
        self._away_total: int | None = None
        self._drop_count_due: float | None = None
        self._drop_count_missing = not watch_drops

    # -- client callbacks (network thread) -----------------------------------

    def _on_message(self, message: MqttMessage) -> None:
        self._received += 1
        if message.qos == 0 and self._queue.qsize() >= self._queue_limit:
            self._dropped += 1
            return
        self._queue.put(message)

    def _on_connected(self, connection: int, session_present: bool) -> None:
        # Without a session the broker has forgotten them, so what is queued must be saved.
        if session_present:
            self._resent_before = connection
        elif self._known:
            self._session_lost = True
        self._known = True
        self._count_is_first = True
        if self._drop_count_due is None:
            self._drop_count_due = time.monotonic() + _DROP_COUNT_WAIT_SECONDS

    def _on_failure(self, error: MqttError) -> None:
        self._error = error
        self._queue.put(None)

    def _on_broker_drops(self, total: int | None) -> None:
        if total is None:
            self._drop_count_due = float("-inf")  # it will not come
        else:
            if self._count_is_first:
                self._count_is_first = False
                self._away_total = total
            self._broker_total = total

    # -- reporting what was lost ---------------------------------------------

    def _recall(self) -> None:
        remembered = self._state.get(STATE_NAMESPACE, self._state_key)
        if remembered is not None:
            self._known = self._remembered = True
            self._broker_reported = remembered.get("broker_dropped_total")

    def _remember(self) -> None:
        try:
            self._state.put(
                STATE_NAMESPACE, self._state_key, {"broker_dropped_total": self._broker_reported}
            )
            self._remembered = True
        except Exception as error:
            self._remembered = False  # try again at the next report
            # Only the next start's report is at stake, not messages.
            logger.warning("mqtt_state_not_saved error=%s", error)

    def _report(self, *, final: bool = False) -> None:
        now = time.monotonic()
        if self._session_lost:
            self._session_lost = False
            logger.warning('mqtt_session_lost count=unknown cause="%s" fix="%s"', *_SESSION_LOST)
        if not final and now - self._last_report < self._report_seconds:
            return
        if (dropped := self._dropped) > self._reported_dropped:
            self._last_report = now
            logger.error(
                'mqtt_messages_dropped by=connector count=%s total=%s cause="%s" fix="%s"',
                dropped - self._reported_dropped,
                dropped,
                *_QOS_0,
            )
            self._reported_dropped = dropped
        total = self._broker_total
        if total is not None and total != self._broker_reported:
            self._last_report = now
            before = self._broker_reported
            # The first time there is nothing to compare with. A lower total means the
            # broker restarted and counts from zero again.
            new = 0 if before is None else total - before if total > before else total
            if new:
                logger.warning(
                    'mqtt_messages_dropped by=broker count=%s total=%s cause="%s" fix="%s"',
                    new,
                    total,
                    *(_AWAY if total == self._away_total else _TOO_BUSY),
                )
            self._broker_reported = total
            self._remember()
        elif not self._remembered and self._drop_count_due is not None:
            self._last_report = now
            self._remember()
        if (
            total is None
            and not self._drop_count_missing
            and self._drop_count_due is not None
            and now >= self._drop_count_due
        ):
            self._drop_count_missing = True
            logger.warning('mqtt_drop_reports_unavailable cause="%s" fix="%s"', *_NO_COUNT)

    # -- main loop -----------------------------------------------------------

    def start(self, emit: EmitFn) -> None:
        """Receive until :meth:`stop`. Raises ``MqttError`` if the broker turns us away."""
        if self._stopped.is_set():
            return
        logger.info(
            "mqtt_adapter_starting topics=%s", ",".join(str(t) for t in self._options.topics)
        )
        try:
            self._recall()
            self._client.start(
                self._on_message, self._on_connected, self._on_failure, self._on_broker_drops
            )
            while not self._stopped.is_set():
                self._report()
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
            self._report(final=True)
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
