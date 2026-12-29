"""The payload of an MQTT message stored as a document."""

from __future__ import annotations

from typing import Any, Literal

from arango_connector.payloads import Payload


class EventPayload(Payload):
    """A message published to a topic.

    The body is in exactly one of ``data`` (JSON), ``text`` (other UTF-8) or
    ``data_base64`` (anything else); all three are ``None`` when it was empty.
    """

    kind: Literal["event"] = "event"
    topic: str
    data: Any = None
    text: str | None = None
    data_base64: str | None = None
    # Set by MQTT 5 publishers that declare one.
    content_type: str | None = None
