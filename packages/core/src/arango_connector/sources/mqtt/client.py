"""The MQTT connection behind a small protocol, so the adapter can be tested with a fake.

The only module allowed to import ``paho.mqtt`` (a test enforces this).
"""

from __future__ import annotations

import logging
import ssl
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from paho.mqtt.subscribeoptions import SubscribeOptions

from arango_connector.sources.mqtt.topics import TopicPattern

logger = logging.getLogger(__name__)

# Reasons for refusing a connection that trying again will not fix (MQTT 5 codes; paho
# translates the 3.1.1 ones).
_PERMANENT_REFUSALS = frozenset(
    {
        132,  # unsupported protocol version
        133,  # client identifier not valid
        134,  # bad user name or password
        135,  # not authorized
        138,  # banned
        140,  # bad authentication method
    }
)
_SESSION_TAKEN_OVER = 142
_RECONNECT_MAX_SECONDS = 60


class MqttError(Exception):
    """The connector cannot carry on, and reconnecting would not help."""


@dataclass(frozen=True)
class MqttMessage:
    topic: str
    body: bytes
    qos: int = 1
    retain: bool = False
    dup: bool = False
    content_type: str | None = None
    user_properties: dict[str, str] = field(default_factory=dict)
    received_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    # For acknowledging: the packet id, and which connection the message arrived on.
    mid: int = 0
    connection: int = 0


OnMessage = Callable[[MqttMessage], None]
# (connection number, whether the broker kept our session)
OnConnected = Callable[[int, bool], None]
OnFailure = Callable[[MqttError], None]
# The broker's running total of dropped messages, or ``None`` if it will not tell us.
OnBrokerDrops = Callable[[int | None], None]


class MqttClient(Protocol):
    """A subscription to a broker. Callbacks run on the client's own thread."""

    def start(
        self,
        on_message: OnMessage,
        on_connected: OnConnected,
        on_failure: OnFailure,
        on_broker_drops: OnBrokerDrops,
    ) -> None:
        """Connect in the background, and keep reconnecting until :meth:`stop`."""

    def ack(self, message: MqttMessage) -> None:
        """Tell the broker ``message`` is saved, so it is not sent again."""

    def stop(self) -> None:
        """Disconnect, keeping the session on the broker. Safe to call more than once."""


class PahoMqttClient:
    """``MqttClient`` on paho-mqtt."""

    def __init__(
        self,
        host: str,
        port: int,
        client_id: str,
        topics: Sequence[TopicPattern],
        *,
        protocol: str = "5",
        qos: int = 1,
        session_expiry_seconds: int = 86400,
        receive_maximum: int = 100,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        ca_file: Path | None = None,
        cert_file: Path | None = None,
        key_file: Path | None = None,
        dropped_topic: str | None = None,
        reconnect_min_seconds: int = 1,
    ) -> None:
        self._host = host
        self._port = port
        self._client_id = client_id
        self._topics = list(topics)
        self._qos = qos
        self._v5 = protocol == "5"
        self._connection = 0
        self._ready = False  # connected and subscribed at least once
        self._stopping = False
        self._on_message: OnMessage | None = None
        self._on_connected: OnConnected | None = None
        self._on_failure: OnFailure | None = None
        self._on_broker_drops: OnBrokerDrops | None = None
        self._dropped_topic = dropped_topic
        self._dropped_mid: int | None = None  # its subscription, until the broker answers
        self._dropped_seen = False

        self._client = mqtt.Client(
            CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv5 if self._v5 else mqtt.MQTTv311,
            # MQTT 5 passes the equivalent clean_start when connecting.
            clean_session=None if self._v5 else False,
            manual_ack=True,
        )
        self._properties: Properties | None = None
        if self._v5:
            self._properties = Properties(PacketTypes.CONNECT)
            self._properties.SessionExpiryInterval = session_expiry_seconds
            self._properties.ReceiveMaximum = receive_maximum
        if username is not None:
            self._client.username_pw_set(username, password)
        if tls:
            self._client.tls_set(
                ca_certs=str(ca_file) if ca_file else None,
                certfile=str(cert_file) if cert_file else None,
                keyfile=str(key_file) if key_file else None,
            )
        self._client.reconnect_delay_set(reconnect_min_seconds, _RECONNECT_MAX_SECONDS)
        self._client.on_connect = self._handle_connect
        self._client.on_connect_fail = self._handle_connect_fail
        self._client.on_disconnect = self._handle_disconnect
        self._client.on_subscribe = self._handle_subscribe
        self._client.on_message = self._handle_message

    def start(
        self,
        on_message: OnMessage,
        on_connected: OnConnected,
        on_failure: OnFailure,
        on_broker_drops: OnBrokerDrops,
    ) -> None:
        self._on_message = on_message
        self._on_connected = on_connected
        self._on_failure = on_failure
        self._on_broker_drops = on_broker_drops
        self._client.connect_async(
            self._host,
            self._port,
            clean_start=False if self._v5 else mqtt.MQTT_CLEAN_START_FIRST_ONLY,
            properties=self._properties,
        )
        self._client.loop_start()

    def ack(self, message: MqttMessage) -> None:
        # After a reconnect the broker sends unacknowledged messages again, so the old
        # delivery needs no acknowledgement.
        if message.qos > 0 and message.connection == self._connection:
            self._client.ack(message.mid, message.qos)

    def stop(self) -> None:
        self._stopping = True
        self._client.disconnect()
        self._client.loop_stop()

    # -- paho callbacks (network thread) -------------------------------------

    def _watch_drops(self) -> None:
        """Ask for the broker's count of dropped messages. Never worth failing for."""
        if self._dropped_topic is not None:
            # The count is retained, so this also brings the current value.
            _, self._dropped_mid = self._client.subscribe(self._dropped_topic, 0)

    def _no_drop_count(self) -> None:
        self._dropped_topic = None
        if self._on_broker_drops is not None:
            self._on_broker_drops(None)

    def _fail(self, message: str) -> None:
        self._stopping = True
        self._client.disconnect()  # also stops paho from reconnecting
        if self._on_failure is not None:
            self._on_failure(MqttError(message))

    def _handle_connect(
        self, client: mqtt.Client, _userdata: Any, flags: Any, reason: Any, _properties: Any
    ) -> None:
        if reason.is_failure:
            if reason.value in _PERMANENT_REFUSALS and not self._ready:
                self._fail(f"the broker refused the connection: {reason}")
            else:
                logger.warning("mqtt_connection_refused reason=%s retrying=true", reason)
            return
        self._connection += 1
        session_present = bool(flags.session_present)
        logger.info(
            "mqtt_connected host=%s port=%s client_id=%s session_present=%s",
            self._host,
            self._port,
            self._client_id,
            session_present,
        )
        if self._on_connected is not None:
            self._on_connected(self._connection, session_present)
        if self._v5:
            options = SubscribeOptions(
                qos=self._qos,
                retainAsPublished=True,
                # Retained messages only when the subscription is new, not on every connection.
                retainHandling=SubscribeOptions.RETAIN_SEND_IF_NEW_SUB,
            )
            client.subscribe([(t.filter, options) for t in self._topics])
        else:
            client.subscribe([(t.filter, self._qos) for t in self._topics])

    def _handle_connect_fail(self, _client: mqtt.Client, _userdata: Any) -> None:
        # paho calls this while handling the OSError, which it does not pass on.
        error = sys.exc_info()[1]
        if isinstance(error, ssl.SSLCertVerificationError) and not self._ready:
            self._fail(f"the broker's certificate is not trusted: {error.verify_message}")
            return
        logger.warning(
            "mqtt_connect_failed host=%s port=%s error=%s retrying=true",
            self._host,
            self._port,
            error,
        )

    def _handle_disconnect(
        self, _client: mqtt.Client, _userdata: Any, flags: Any, reason: Any, _properties: Any
    ) -> None:
        if self._stopping:
            return
        if self._dropped_mid is not None:
            # Some brokers hang up on clients that ask for a topic they may not read.
            self._dropped_mid = None
            if not self._dropped_seen:
                self._no_drop_count()
        if flags.is_disconnect_packet_from_server and reason.value == _SESSION_TAKEN_OVER:
            self._fail(
                f"another client connected as {self._client_id!r}; give each connector its own "
                "MQTT_CLIENT_ID"
            )
            return
        logger.warning("mqtt_disconnected reason=%s reconnecting=true", reason)

    def _handle_subscribe(
        self, _client: mqtt.Client, _userdata: Any, mid: int, reasons: Any, _properties: Any
    ) -> None:
        if mid == self._dropped_mid:
            self._dropped_mid = None
            if any(reason.is_failure for reason in reasons):
                self._no_drop_count()
            return
        refused = [
            f"{topic} ({reason})"
            for topic, reason in zip(self._topics, reasons, strict=False)
            if reason.is_failure
        ]
        if refused and not self._ready:
            self._fail(f"the broker refused to subscribe to {', '.join(refused)}")
        elif refused:
            logger.error("mqtt_subscription_refused topics=%s", ", ".join(refused))
        else:
            self._ready = True
            logger.info("mqtt_subscribed topics=%s", ",".join(str(t) for t in self._topics))
            self._watch_drops()

    def _handle_message(
        self, client: mqtt.Client, _userdata: Any, message: mqtt.MQTTMessage
    ) -> None:
        try:
            topic = message.topic
        except UnicodeDecodeError:
            logger.warning("mqtt_message_skipped reason=topic_not_utf8")
            client.ack(message.mid, message.qos)
            return
        if topic == self._dropped_topic:
            if self._on_broker_drops is not None and message.payload.strip().isdigit():
                self._dropped_seen = True
                self._on_broker_drops(int(message.payload))
            if all(t.match(topic) is None for t in self._topics):
                return
        properties = message.properties
        if self._on_message is not None:
            self._on_message(
                MqttMessage(
                    topic=topic,
                    body=bytes(message.payload),
                    qos=message.qos,
                    retain=message.retain,
                    dup=message.dup,
                    content_type=getattr(properties, "ContentType", None),
                    user_properties=dict(getattr(properties, "UserProperty", None) or []),
                    mid=message.mid,
                    connection=self._connection,
                )
            )
