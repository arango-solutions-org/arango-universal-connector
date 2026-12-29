"""MQTT message -> envelopes, and the sample fleet graph they project to."""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from arango_connector.graph.mapping import load_mapping
from arango_connector.graph.project import ProjectionError, project
from arango_connector.sources.mqtt.client import MqttMessage
from arango_connector.sources.mqtt.normalize import normalize, parse_body, parse_time, uuid7
from mqtt_fakes import options

NOW = datetime(2026, 12, 28, 9, 0, 0, 214000, tzinfo=UTC)
TOPIC = "acme/denver/truck17/telemetry"
BODY = {"driver_id": "D42", "speed": 88, "ts": "2026-12-28T09:00:00Z"}
FLEET = load_mapping(Path(__file__).resolve().parents[1] / "examples/graph/fleet.yaml")


def message(body: Any = BODY, topic: str = TOPIC, **changes: Any) -> MqttMessage:
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    return MqttMessage(topic=topic, body=raw, received_at=NOW, **changes)


def test_document_shape() -> None:
    sent = message(content_type="application/json", user_properties={"fw": "1.2"}, retain=True)
    [envelope] = normalize(sent, options(time_field="ts"))
    doc = envelope.to_document()
    assert uuid.UUID(doc["source_id"]).version == 7
    assert doc["_key"] == f"mqtt_test-broker_{doc['source_id']}"
    assert (doc["source"], doc["kind"]) == ("mqtt", "event")
    assert doc["scope"] == {
        "tenant_id": "test-broker",
        "container_id": "acme",
        "path": ["denver", "truck17", "telemetry"],
    }
    assert doc["created_at"] == "2026-12-28T09:00:00Z"
    assert doc["ingested_at"] == "2026-12-28T09:00:00.214000Z"
    assert doc["payload"] == {
        "kind": "event",
        "topic": TOPIC,
        "data": BODY,
        "text": None,
        "data_base64": None,
        "content_type": "application/json",
    }
    assert doc["raw"] == {"qos": 1, "retain": True, "dup": False, "user_properties": {"fw": "1.2"}}


def test_a_leading_slash_keeps_the_whole_topic() -> None:
    [envelope] = normalize(message(topic="/a/b"), options(topics="#"))
    assert (envelope.scope.container_id, envelope.scope.path) == ("/a/b", [])


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b'{"a": 1}', ({"a": 1}, None, None)),
        (b"21.5", (21.5, None, None)),
        (b"null", (None, None, None)),
        (b"on", (None, "on", None)),
        (b'{"a": 1', (None, '{"a": 1', None)),
        (b"\xff\x00", (None, None, "/wA=")),
        (b"", (None, None, None)),
        (b'{"a": NaN}', (None, '{"a": NaN}', None)),  # Python reads it; Arango refuses it
        (b'{"a": 1e999}', (None, '{"a": 1e999}', None)),
        (b'{"a": "\\ud800"}', (None, '{"a": "\\ud800"}', None)),  # half a character
    ],
)
def test_bodies(body: bytes, expected: tuple[Any, ...]) -> None:
    parsed = parse_body(body)
    assert (parsed.data, parsed.text, parsed.data_base64) == expected


@pytest.mark.parametrize("depth", [101, 100_000])
def test_very_deep_json_is_kept_as_text(depth: int) -> None:
    body = b"[" * depth + b"]" * depth
    assert parse_body(body).text == body.decode()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-12-28T09:00:00Z", datetime(2026, 12, 28, 9, tzinfo=UTC)),
        ("2026-12-28T09:00:00", datetime(2026, 12, 28, 9, tzinfo=UTC)),
        ("2026-12-28T10:00:00+01:00", datetime(2026, 12, 28, 9, tzinfo=UTC)),
        (1_000_000_000, datetime(2001, 9, 9, 1, 46, 40, tzinfo=UTC)),
        ("1000000000", datetime(2001, 9, 9, 1, 46, 40, tzinfo=UTC)),
        (1_000_000_000_500, datetime(2001, 9, 9, 1, 46, 40, 500000, tzinfo=UTC)),
        ("yesterday", None),
        (None, None),
        (True, None),
        (1e300, None),
        ([], None),
    ],
)
def test_times(value: Any, expected: datetime | None) -> None:
    assert parse_time(value) == expected


def test_unusable_time_falls_back_to_received(caplog: pytest.LogCaptureFixture) -> None:
    [envelope] = normalize(message({"ts": "soon"}), options(time_field="ts"))
    assert envelope.created_at == NOW
    assert "mqtt_time_field_unusable" in caplog.text and "soon" not in caplog.text


def test_uuid7_sorts_by_time_and_is_unique() -> None:
    keys = [uuid7(NOW + timedelta(microseconds=i * 7)) for i in range(500)]
    assert keys == sorted(keys)
    assert all(uuid.UUID(k).version == 7 for k in keys)
    assert uuid.UUID(keys[0]).variant == uuid.RFC_4122
    assert uuid.UUID(keys[0]).int >> 80 == int(NOW.timestamp() * 1000)
    assert len({uuid7(NOW) for _ in range(1000)}) == 1000


def key(sent: MqttMessage, **changes: Any) -> str:
    [envelope] = normalize(sent, options(**changes))
    return envelope.source_id


def test_datafield_keys_repeat_only_for_the_same_fields_and_topic() -> None:
    fields = {"key_type": "datafield", "key_fields": ["driver_id", "ts"]}
    first = key(message(), **fields)
    assert re.fullmatch(r"h-[0-9a-f]{40}", first)
    assert key(message({**BODY, "speed": 1}), **fields) == first
    assert key(message({**BODY, "driver_id": "D43"}), **fields) != first
    assert key(message(topic="acme/denver/truck18/telemetry"), **fields) != first


def test_datafield_values_of_any_type_and_depth() -> None:
    fields = {"key_type": "datafield", "key_fields": ["m.id"]}
    keys = {key(message({"m": {"id": v}}), **fields) for v in (1.5, 2, True, "x", [1])}
    assert len(keys) == 5


def test_missing_key_field_falls_back_to_uuid7(caplog: pytest.LogCaptureFixture) -> None:
    fields = {"key_type": "datafield", "key_fields": ["nope"]}
    assert uuid.UUID(key(message(), **fields)).version == 7
    assert "mqtt_key_fields_missing" in caplog.text


def test_other_key_types() -> None:
    other = message({**BODY, "speed": 1})
    assert key(message(), key_type="hash") == key(message(), key_type="hash")
    assert key(message(), key_type="hash") != key(other, key_type="hash")
    assert key(message(), key_type="topic") == key(other, key_type="topic")
    assert uuid.UUID(key(message(), key_type="uuid4")).version == 4


def test_empty_body_is_stored_only_with_topic_keys() -> None:
    assert normalize(message(b""), options()) == []
    [envelope] = normalize(message(b""), options(key_type="topic"))
    assert envelope.payload.data is None
    assert normalize(message(b""), options(key_type="topic", graph=True)) == []


def test_unconfigured_topic_is_skipped(caplog: pytest.LogCaptureFixture) -> None:
    assert normalize(message(topic="old/topic"), options()) == []
    assert "topic_not_configured" in caplog.text


# -- rows and the graph ------------------------------------------------------------


def test_one_row_per_table() -> None:
    rows = normalize(message(), options(graph=True, time_field="ts"))
    assert [r.payload.table.rsplit(".", 1)[1] for r in rows] == [
        "depots", "trucks", "drivers", "readings"
    ]  # fmt: skip
    assert len({r.key for r in rows}) == 4 and len({r.source_id for r in rows}) == 1
    assert rows[1].payload.primary_key == {"company": "acme", "truck": "truck17"}
    assert rows[0].payload.columns == {
        **BODY,
        "company": "acme",
        "depot": "denver",
        "truck": "truck17",
        "message_key": rows[0].source_id,
        "created_at": "2026-12-28T09:00:00.000000Z",
    }


def test_nested_fields_and_topic_names_win() -> None:
    [row, *_] = normalize(
        message({"truck": "liar", "motor": {"temp": 1, "x": {}}, "tags": [1]}), options(graph=True)
    )
    assert row.payload.columns["truck"] == "truck17"
    assert row.payload.columns["motor.temp"] == 1
    assert row.payload.columns["motor.x"] == {} and row.payload.columns["tags"] == [1]


@pytest.mark.parametrize(("body", "value"), [(b"21.5", 21.5), (b"on", "on"), (b"\xff", "/w==")])
def test_bodies_that_are_not_objects_become_a_value_column(body: bytes, value: Any) -> None:
    [row, *_] = normalize(message(body), options(graph=True))
    assert row.payload.columns["value"] == value


def graph(body: Any) -> dict[str, list[str]]:
    """Collection -> documents, as ``key`` or ``key from>to``, for one message."""
    out: dict[str, list[str]] = {}
    for row in normalize(message(body), options(graph=True, key_type="topic")):
        batch = project(row, FLEET)
        for doc in (*batch.vertices, *batch.edges):
            d = doc.document
            link = f" {d['_from']}>{d['_to']}" if "_from" in d else ""
            out.setdefault(doc.collection, []).append(d["_key"] + link)
    return out


def test_the_sample_fleet_graph() -> None:
    built = graph(BODY)
    reading = built["Reading"][0]
    truck = "Truck/acme:truck17"
    assert built == {
        "Depot": ["acme:denver"],
        "Truck": ["acme:truck17"],
        "Driver": ["D42"],
        "Reading": [reading],
        "BASED_AT": [f"acme:truck17 {truck}>Depot/acme:denver"],
        "DRIVEN_BY": [f"acme:truck17 {truck}>Driver/D42"],
        "REPORTED": [f"{reading} {truck}>Reading/{reading}"],
        "DRIVEN_BY_HISTORY": [f"{reading} {truck}>Driver/D42"],
    }


def test_a_null_key_column_skips_that_table_and_its_edges() -> None:
    built = graph({**BODY, "driver_id": None})
    assert "Driver" not in built and "DRIVEN_BY" not in built
    assert {"Depot", "Truck", "Reading", "REPORTED"} <= set(built)


@pytest.mark.parametrize("body", [{"driver_id": "D42"}, {**BODY, "driver_id": 1.5}])
def test_unusable_columns_are_errors_for_the_dead_letter_file(body: dict[str, Any]) -> None:
    with pytest.raises(ProjectionError):
        graph(body)


def test_no_matching_table(caplog: pytest.LogCaptureFixture) -> None:
    drivers = options(graph=True).tables[2:3]  # type: ignore[index]
    assert normalize(message({"speed": 1}), options(tables=drivers)) == []
    assert "no_table_matches" in caplog.text
