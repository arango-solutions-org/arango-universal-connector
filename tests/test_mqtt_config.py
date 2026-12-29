"""MqttSettings and topic filters."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

from arango_connector.config import ConfigError, load_settings
from arango_connector.sources.mqtt.config import MqttSettings
from arango_connector.sources.mqtt.topics import parse_topic
from arango_connector_standalone.config import CoreSettings
from arango_connector_standalone.registry import build_source
from arango_connector_standalone.sources.mqtt.adapter import MqttAdapter
from arango_connector_standalone.state.memory import InMemoryStateStore
from mqtt_fakes import FLEET_TABLES, FLEET_TOPIC


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)  # no stray .env
    for name in MqttSettings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)


def load(**overrides: object) -> MqttSettings:
    return load_settings(MqttSettings, **{"mqtt_host": "broker", "mqtt_topics": "a/#", **overrides})


def test_defaults() -> None:
    s = load()
    assert (s.mqtt_port, s.mqtt_client_id, s.mqtt_qos) == (1883, "Arango-MQTT-Connector", 1)
    assert (s.mqtt_key_type, s.mqtt_session_expiry) == ("uuid7", timedelta(hours=24))
    assert s.broker_name == "broker"
    assert s.mqtt_dropped_topic == "$SYS/broker/publish/messages/dropped"
    assert load(mqtt_dropped_topic="").mqtt_dropped_topic is None


def test_reads_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in {
        "MQTT_HOST": "h",
        "MQTT_TOPICS": f"{FLEET_TOPIC}, plain/+/#",
        "MQTT_TABLES": FLEET_TABLES,
        "MQTT_KEY_TYPE": "DataField",
        "MQTT_KEY_FIELDS": "truck, ts",
        "MQTT_SESSION_EXPIRY": "7d",
        "MQTT_QOS": "0",
        "MQTT_USERNAME": "",
        "MQTT_PASSWORD": "",
    }.items():
        monkeypatch.setenv(name, value)
    s = load_settings(MqttSettings)
    assert [t.filter for t in s.mqtt_topics] == ["+/+/+/telemetry", "plain/+/#"]
    assert s.mqtt_topics[0].names == ("company", "depot", "truck", None)
    assert s.mqtt_tables[1].primary_key == ("company", "truck")
    assert (s.mqtt_key_type, s.mqtt_key_fields) == ("datafield", ["truck", "ts"])
    assert (s.mqtt_session_expiry, s.mqtt_qos) == (timedelta(days=7), 0)
    assert s.mqtt_username is None and s.mqtt_password is None


def test_broker_name_is_safe_in_keys() -> None:
    assert load(mqtt_host="::1").broker_name == "--1"
    assert load(mqtt_host="::1", mqtt_broker_name="plant").broker_name == "plant"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"mqtt_topics": ""}, "MQTT_TOPICS"),
        ({"mqtt_topics": "a/b+"}, "[+] must be a whole level"),
        ({"mqtt_topics": "a/#/b"}, "# must be the whole last level"),
        ({"mqtt_topics": "a/x{b}"}, "a name must be a whole level"),
        ({"mqtt_topics": "{a}/{a}"}, "used twice"),
        ({"mqtt_topics": "{created_at}/x"}, "reserved level name created_at"),
        ({"mqtt_topics": "$share/g/a"}, "shared subscriptions are not supported"),
        ({"mqtt_topics": "{a}/x,+/x"}, "listed twice"),
        ({"mqtt_qos": "2"}, "QoS 2 is not supported"),
        ({"mqtt_username": "u"}, "MQTT_USERNAME and MQTT_PASSWORD must be set together"),
        ({"mqtt_password": "hunter2"}, "MQTT_USERNAME and MQTT_PASSWORD must be set together"),
        ({"mqtt_ca_file": "/nope"}, "MQTT_CA_FILE: no such file"),
        ({"mqtt_ca_file": __file__}, "need MQTT_TLS=true"),
        ({"mqtt_tls": True, "mqtt_cert_file": __file__}, "MQTT_KEY_FILE must be set together"),
        ({"mqtt_key_type": "datafield"}, "MQTT_KEY_FIELDS is required"),
        ({"mqtt_key_type": "auto"}, "MQTT_KEY_TYPE"),
        ({"mqtt_tables": "a.b:id"}, "not a catalog.schema.table name"),
        ({"mqtt_tables": "a.b.c:id,a.b.c:x"}, "duplicate tables"),
        ({"mqtt_broker_name": "a/b"}, "MQTT_BROKER_NAME"),
        ({"mqtt_port": 0}, "MQTT_PORT"),
    ],
)
def test_rejects(overrides: dict[str, object], message: str) -> None:
    with pytest.raises(ConfigError, match=message) as error:
        load(**overrides)
    assert "hunter2" not in str(error.value)


@pytest.mark.parametrize(
    ("pattern", "topic", "expected"),
    [
        ("a/b", "a/b", {}),
        ("a/b", "a/c", None),
        ("a/b", "a/b/c", None),
        ("a/+", "a/", {}),
        ("a/#", "a", {}),  # the spec: # also matches the level above it
        ("a/#", "a/b/c", {}),
        ("a/#", "ab", None),
        ("{x}/{y}", "1/2", {"x": "1", "y": "2"}),
        ("{x}/#", "1/2/3", {"x": "1"}),
        ("#", "$SYS/x", None),
        ("+/x", "$SYS/x", None),
        ("$SYS/#", "$SYS/x", {}),
        ("/a", "/a", {}),
    ],
)
def test_topic_matching(pattern: str, topic: str, expected: dict[str, str] | None) -> None:
    assert parse_topic(pattern).match(topic) == expected


def core(sink: str) -> CoreSettings:
    return load_settings(CoreSettings, source="mqtt", sink=sink, arango_password="x")


def test_registry_builds_rows_only_for_the_graph_sink(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MQTT_HOST", "h")
    monkeypatch.setenv("MQTT_TOPICS", FLEET_TOPIC)
    with pytest.raises(ConfigError, match="MQTT_TABLES is required when SINK=arango_graph"):
        build_source(core("arango_graph"), InMemoryStateStore())
    monkeypatch.setenv("MQTT_TABLES", FLEET_TABLES)
    graph = build_source(core("arango_graph"), InMemoryStateStore())
    documents = build_source(core("arango"), InMemoryStateStore())
    assert isinstance(graph, MqttAdapter) and isinstance(documents, MqttAdapter)
    assert graph._options.tables is not None and documents._options.tables is None
