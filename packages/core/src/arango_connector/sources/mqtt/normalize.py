"""Mapping from one MQTT message to Envelopes: an ``event``, or one ``row`` per table. No I/O."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from arango_connector.envelope import Envelope, Scope, make_key
from arango_connector.keys import key_part
from arango_connector.payloads import RowPayload
from arango_connector.sources.databricks.config import TableSpec
from arango_connector.sources.mqtt.client import MqttMessage
from arango_connector.sources.mqtt.config import KeyType
from arango_connector.sources.mqtt.payload import EventPayload
from arango_connector.sources.mqtt.topics import TopicPattern

logger = logging.getLogger(__name__)

SOURCE = "mqtt"
# The column holding a body that is not a JSON object, e.g. a bare ``21.5``.
VALUE_COLUMN = "value"
# Deeper JSON is kept as text; ArangoDB refuses documents nested much further than this.
_MAX_DEPTH = 100
# Epoch numbers from here on are milliseconds: as seconds, this is the year 5138.
_EPOCH_MILLIS_FROM = 1e11
_EPOCH_RE = re.compile(r"^\d{9,}(\.\d+)?$")
_HASH_LENGTH = 40


@dataclass(frozen=True)
class NormalizeOptions:
    broker: str
    topics: Sequence[TopicPattern]
    key_type: KeyType = "uuid7"
    key_fields: Sequence[str] = ()
    time_field: str | None = None
    # ``None``: one ``event`` per message. Otherwise one ``row`` for each of these tables.
    tables: Sequence[TableSpec] | None = None


@dataclass(frozen=True)
class _Body:
    data: Any = None
    text: str | None = None
    data_base64: str | None = None
    is_json: bool = False


def uuid7(at: datetime) -> str:
    """An RFC 9562 UUIDv7: sorts by ``at``, to the microsecond (Python gains one in 3.14)."""
    micros = int(at.timestamp() * 1_000_000)
    millis, rest = divmod(micros, 1000)
    # rand_a (12 bits) carries the sub-millisecond part, as the RFC allows.
    value = (millis & (2**48 - 1)) << 80 | 0x7 << 76 | (rest * 4096 // 1000) << 64
    value |= 0b10 << 62 | int.from_bytes(os.urandom(8), "big") >> 2
    return str(uuid.UUID(int=value))


def _too_deep(value: Any) -> bool:
    level, depth = [value], 0
    while level:
        depth += 1
        if depth > _MAX_DEPTH:
            return True
        level = [
            child
            for item in level
            if isinstance(item, dict | list)
            for child in (item.values() if isinstance(item, dict) else item)
        ]
    return False


def _reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not JSON")


def parse_body(body: bytes) -> _Body:
    """The body as JSON if it is valid JSON that Arango can store, else as text or base64."""
    if not body:
        return _Body()
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        return _Body(data_base64=base64.b64encode(body).decode("ascii"))
    try:
        data = json.loads(text, parse_constant=_reject_constant)
        # A lone surrogate escape ("\\ud800") parses, but cannot be stored or written out.
        json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, RecursionError):
        return _Body(text=text)
    if _too_deep(data):
        return _Body(text=text)
    return _Body(data=data, is_json=True)


def flatten(data: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Nested objects as dotted columns: ``{"motor": {"temp": 1}}`` is ``{"motor.temp": 1}``."""
    columns: dict[str, Any] = {}
    for name, value in data.items():
        if isinstance(value, dict) and value:
            columns.update(flatten(value, f"{prefix}{name}."))
        else:
            columns[f"{prefix}{name}"] = value
    return columns


def parse_time(value: Any) -> datetime | None:
    """ISO 8601 (UTC if it has no zone), or epoch seconds or milliseconds; else ``None``."""
    if isinstance(value, str) and _EPOCH_RE.match(value.strip()):
        value = float(value)
    try:
        if isinstance(value, bool):
            return None
        if isinstance(value, int | float):
            seconds = value / 1000 if abs(value) >= _EPOCH_MILLIS_FROM else value
            return datetime.fromtimestamp(seconds, UTC)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.strip())
            return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)
    except (ValueError, OverflowError, OSError):
        return None
    return None


def _created_at(
    message: MqttMessage, fields: dict[str, Any], options: NormalizeOptions
) -> datetime:
    if options.time_field is None:
        return message.received_at
    created_at = parse_time(fields.get(options.time_field))
    if created_at is None:
        logger.warning(
            "mqtt_time_field_unusable topic=%s field=%s using=received_at",
            message.topic,
            options.time_field,
        )
        return message.received_at
    return created_at


def _digest(*parts: bytes) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(len(part).to_bytes(8, "big") + part)
    return "h-" + digest.hexdigest()[:_HASH_LENGTH]


def message_key(message: MqttMessage, fields: dict[str, Any], options: NormalizeOptions) -> str:
    """The part of a message's key that identifies it, as ``MQTT_KEY_TYPE`` dictates."""
    if options.key_type == "topic":
        return key_part([message.topic])
    if options.key_type == "hash":
        return _digest(message.topic.encode("utf-8"), message.body)
    if options.key_type == "uuid4":
        return str(uuid.uuid4())
    if options.key_type == "datafield":
        values = [fields.get(name) for name in options.key_fields]
        if all(v is not None and v != "" for v in values):
            texts = [v if isinstance(v, str) else json.dumps(v, sort_keys=True) for v in values]
            return key_part([message.topic, *texts])
        logger.warning(
            "mqtt_key_fields_missing topic=%s fields=%s using=uuid7",
            message.topic,
            ",".join(options.key_fields),
        )
    return uuid7(message.received_at)


def _scope(topic: str, broker: str) -> Scope:
    first, *rest = topic.split("/")
    if not first:  # a leading slash
        return Scope(tenant_id=broker, container_id=topic)
    return Scope(tenant_id=broker, container_id=first, path=rest)


def _raw(message: MqttMessage) -> dict[str, Any]:
    return {
        "qos": message.qos,
        "retain": message.retain,
        "dup": message.dup,
        "user_properties": message.user_properties,
    }


def normalize(message: MqttMessage, options: NormalizeOptions) -> list[Envelope[Any]]:
    """The envelopes for one message; empty if there is nothing to store (logged)."""
    names = next((n for t in options.topics if (n := t.match(message.topic)) is not None), None)
    if names is None:
        # The broker still holds a subscription from an earlier MQTT_TOPICS.
        logger.warning("mqtt_message_skipped reason=topic_not_configured topic=%s", message.topic)
        return []
    if not message.body and (options.tables is not None or options.key_type != "topic"):
        logger.info("mqtt_message_skipped reason=empty_body topic=%s", message.topic)
        return []

    body = parse_body(message.body)
    fields = flatten(body.data) if isinstance(body.data, dict) else {}
    key = message_key(message, fields, options)
    created_at = _created_at(message, fields, options)

    if options.tables is None:
        return [
            Envelope[EventPayload](
                key=make_key(SOURCE, options.broker, key),
                source=SOURCE,
                source_id=key,
                scope=_scope(message.topic, options.broker),
                created_at=created_at,
                ingested_at=message.received_at,
                payload=EventPayload(
                    topic=message.topic,
                    data=body.data,
                    text=body.text,
                    data_base64=body.data_base64,
                    content_type=message.content_type,
                ),
                raw=_raw(message),
            )
        ]

    if not isinstance(body.data, dict):
        value = body.data if body.is_json else body.text or body.data_base64
        fields = {VALUE_COLUMN: value}
    columns = {
        **fields,
        **names,
        "message_key": key,
        # Always with microseconds, so that the text sorts in time order.
        "created_at": created_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
    }
    rows = [
        _row(message, table, columns, key, created_at, options.broker)
        for table in options.tables
        if all(columns.get(c) is not None for c in table.primary_key)
    ]
    if not rows:
        logger.warning("mqtt_message_skipped reason=no_table_matches topic=%s", message.topic)
    return rows


def _row(
    message: MqttMessage,
    table: TableSpec,
    columns: dict[str, Any],
    key: str,
    created_at: datetime,
    broker: str,
) -> Envelope[RowPayload]:
    # Keyed by message, not by row: the graph sink keys its documents itself, and a
    # dead-lettered row can then be traced to its message whatever its columns hold.
    return Envelope[RowPayload](
        key=make_key(SOURCE, broker, table.name, key),
        source=SOURCE,
        source_id=key,
        scope=Scope(tenant_id=broker, container_id=table.catalog, path=[table.schema, table.table]),
        created_at=created_at,
        ingested_at=message.received_at,
        payload=RowPayload(
            table=table.name,
            primary_key={c: columns[c] for c in table.primary_key},
            columns=columns,
        ),
        raw={"topic": message.topic, **_raw(message)},
    )
