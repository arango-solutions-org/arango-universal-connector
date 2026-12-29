"""A fake MqttClient, and the settings of the sample fleet."""

from __future__ import annotations

from typing import Any

from arango_connector.sources.databricks.config import parse_table_spec
from arango_connector.sources.mqtt.client import (
    MqttError,
    MqttMessage,
    OnBrokerDrops,
    OnConnected,
    OnFailure,
    OnMessage,
)
from arango_connector.sources.mqtt.normalize import NormalizeOptions
from arango_connector.sources.mqtt.topics import parse_topic

FLEET_TOPIC = "{company}/{depot}/{truck}/telemetry"
FLEET_TABLES = (
    "fleet.mqtt.depots:company+depot,fleet.mqtt.trucks:company+truck,"
    "fleet.mqtt.drivers:driver_id,fleet.mqtt.readings:message_key"
)


def options(*, topics: str = FLEET_TOPIC, graph: bool = False, **changes: Any) -> NormalizeOptions:
    tables = [parse_table_spec(t) for t in FLEET_TABLES.split(",")] if graph else None
    defaults: dict[str, Any] = {
        "broker": "test-broker",
        "topics": [parse_topic(t) for t in topics.split(",")],
        "tables": tables,
    }
    return NormalizeOptions(**{**defaults, **changes})


class FakeMqttClient:
    """Delivers what the test tells it to, on the test's own thread."""

    def __init__(self) -> None:
        self.acked: list[MqttMessage] = []
        self.started = False
        self.stops = 0

    def start(
        self,
        on_message: OnMessage,
        on_connected: OnConnected,
        on_failure: OnFailure,
        on_broker_drops: OnBrokerDrops,
    ) -> None:
        self.on_broker_drops = on_broker_drops
        self.on_message, self.on_connected, self.on_failure = on_message, on_connected, on_failure
        self.started = True

    def ack(self, message: MqttMessage) -> None:
        self.acked.append(message)

    def stop(self) -> None:
        self.stops += 1

    def fail(self, text: str) -> None:
        self.on_failure(MqttError(text))
