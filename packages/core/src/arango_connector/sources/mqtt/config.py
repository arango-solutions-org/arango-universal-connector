"""Settings for the MQTT source. Loaded only when ``SOURCE=mqtt``."""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import NoDecode

from arango_connector.config import ConnectorSettings, parse_duration, split_csv
from arango_connector.sources.databricks.config import TableSpec, parse_table_spec
from arango_connector.sources.mqtt.topics import TopicPattern, parse_topic

KeyType = Literal["datafield", "uuid7", "uuid4", "hash", "topic"]

# MQTT sends the session expiry as a 32-bit number of seconds; the top value means "never".
_MAX_SESSION_EXPIRY = timedelta(seconds=2**32 - 2)


class MqttSettings(ConnectorSettings):
    mqtt_host: str = Field(min_length=1, description="The broker's host name or address.")
    mqtt_port: int = Field(
        default=1883, ge=1, le=65535, description="The broker's port. Usually 8883 with TLS."
    )
    mqtt_topics: Annotated[list[TopicPattern], NoDecode] = Field(
        min_length=1,
        description="Topic filters to subscribe to, comma-separated. `+` matches one level and "
        "`#` everything below. `{name}` is a `+` with a name, for use in a graph: "
        "`{site}/{line}/{device}/telemetry`.",
    )
    mqtt_client_id: str = Field(
        default="Arango-MQTT-Connector",
        min_length=1,
        description="The connector's name on the broker. Keep it the same between restarts, so "
        "the broker holds messages while the connector is away. Each connector on a broker "
        "needs its own.",
    )
    mqtt_broker_name: str | None = Field(
        default=None,
        pattern=r"^[A-Za-z0-9_.\-]{1,100}$",
        description="Label for the broker, used in keys and `scope.tenant_id`. Defaults to "
        "`MQTT_HOST`; set it so keys survive a change of address.",
    )
    mqtt_username: str | None = Field(default=None, description="Login, if the broker needs one.")
    mqtt_password: SecretStr | None = Field(
        default=None, description="Password for `MQTT_USERNAME`. Never logged."
    )
    mqtt_tls: bool = Field(default=False, description="Encrypt the connection with TLS.")
    mqtt_ca_file: Path | None = Field(
        default=None,
        description="CA certificate that signed the broker's, if it is not publicly trusted.",
    )
    mqtt_cert_file: Path | None = Field(
        default=None, description="Client certificate, if the broker asks for one."
    )
    mqtt_key_file: Path | None = Field(
        default=None, description="Private key for `MQTT_CERT_FILE`."
    )
    mqtt_protocol: Literal["5", "3.1.1"] = Field(
        default="5", description="MQTT version. Use `3.1.1` for brokers without MQTT 5."
    )
    mqtt_qos: int = Field(
        default=1,
        ge=0,
        le=1,
        description="Delivery guarantee to ask for. `1`: messages are resent until saved. "
        "`0`: messages can be lost. QoS 2 is not offered, because it can lose a message if "
        "the connector crashes before saving it.",
    )
    mqtt_session_expiry: timedelta = Field(
        default=timedelta(hours=24),
        ge=timedelta(0),
        le=_MAX_SESSION_EXPIRY,
        description="How long the broker holds messages while the connector is disconnected, "
        "e.g. `24h` or `7d`. MQTT 5 only; with 3.1.1 the broker decides.",
    )
    mqtt_receive_maximum: int = Field(
        default=100,
        ge=1,
        le=65535,
        description="Unacknowledged messages the broker may send at once; the rest wait on the "
        "broker. MQTT 5 only.",
    )
    mqtt_dropped_topic: str | None = Field(
        default="$SYS/broker/publish/messages/dropped",
        description="Topic where the broker publishes how many messages it has dropped, so the "
        "connector can report them. The default is Mosquitto's. Leave empty to turn this off.",
    )
    mqtt_key_type: KeyType = Field(
        default="uuid7",
        description="What a message's key is built from. `datafield`: the topic and "
        "`MQTT_KEY_FIELDS`, so a repeat overwrites. `uuid7` or `uuid4`: a new id each time. "
        "`hash`: the topic and body. `topic`: the topic, keeping only its latest message.",
    )
    mqtt_key_fields: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="`datafield` only: JSON fields that identify a message, comma-separated, "
        "e.g. `device_id,ts`. Dots reach nested fields: `motor.id`.",
    )
    mqtt_time_field: str | None = Field(
        default=None,
        description="JSON field holding when the message was created: ISO 8601, or epoch "
        "seconds or milliseconds. Defaults to the time the message was received.",
    )
    mqtt_tables: Annotated[list[TableSpec], NoDecode] = Field(
        default_factory=list,
        description="`SINK=arango_graph` only, and required there: the tables each message "
        "becomes a row of, as `catalog.schema.table:column` entries, with composite keys as "
        "`column1+column2`.",
    )

    @field_validator("mqtt_topics", mode="before")
    @classmethod
    def _parse_topics(cls, value: Any) -> Any:
        value = split_csv(value)
        if not isinstance(value, list):
            return value
        topics = [v if isinstance(v, TopicPattern) else parse_topic(str(v)) for v in value]
        filters = [t.filter for t in topics]
        if duplicates := sorted({f for f in filters if filters.count(f) > 1}):
            raise ValueError(f"the same filter is listed twice: {', '.join(duplicates)}")
        return topics

    @field_validator("mqtt_tables", mode="before")
    @classmethod
    def _parse_tables(cls, value: Any) -> Any:
        value = split_csv(value)
        if not isinstance(value, list):
            return value
        specs = [v if isinstance(v, TableSpec) else parse_table_spec(str(v)) for v in value]
        names = [s.name for s in specs]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"duplicate tables: {', '.join(duplicates)}")
        return specs

    @field_validator("mqtt_key_fields", mode="before")
    @classmethod
    def _parse_csv(cls, value: Any) -> Any:
        return split_csv(value)

    @field_validator("mqtt_session_expiry", mode="before")
    @classmethod
    def _parse_duration(cls, value: Any) -> Any:
        return parse_duration(value)

    @field_validator("mqtt_key_type", mode="before")
    @classmethod
    def _lower(cls, value: Any) -> Any:
        return value.lower() if isinstance(value, str) else value

    @field_validator("mqtt_qos", mode="before")
    @classmethod
    def _explain_qos_2(cls, value: Any) -> Any:
        if str(value).strip() == "2":
            raise ValueError(
                "QoS 2 is not supported: a message could be lost if the connector crashed "
                "before saving it. Use 1, with MQTT_KEY_TYPE=datafield to avoid duplicates"
            )
        return value

    @field_validator(
        "mqtt_username",
        "mqtt_password",
        "mqtt_broker_name",
        "mqtt_time_field",
        "mqtt_dropped_topic",
        mode="before",
    )
    @classmethod
    def _blank_is_unset(cls, value: Any) -> Any:
        return None if value == "" else value

    @field_validator("mqtt_ca_file", "mqtt_cert_file", "mqtt_key_file", mode="before")
    @classmethod
    def _existing_file(cls, value: Any) -> Any:
        if value in (None, ""):
            return None
        if not Path(value).is_file():
            raise ValueError(f"no such file: {value}")
        return value

    @model_validator(mode="after")
    def _check_combinations(self) -> MqttSettings:
        if (self.mqtt_username is None) != (self.mqtt_password is None):
            raise ValueError("MQTT_USERNAME and MQTT_PASSWORD must be set together")
        if (self.mqtt_cert_file is None) != (self.mqtt_key_file is None):
            raise ValueError("MQTT_CERT_FILE and MQTT_KEY_FILE must be set together")
        if not self.mqtt_tls and (self.mqtt_ca_file or self.mqtt_cert_file):
            raise ValueError("MQTT_CA_FILE and MQTT_CERT_FILE need MQTT_TLS=true")
        if self.mqtt_key_type == "datafield" and not self.mqtt_key_fields:
            raise ValueError("MQTT_KEY_FIELDS is required when MQTT_KEY_TYPE=datafield")
        return self

    @property
    def broker_name(self) -> str:
        """The label used in keys and scopes."""
        if self.mqtt_broker_name:
            return self.mqtt_broker_name
        # A host may hold characters keys cannot, such as the colons of an IPv6 address.
        return re.sub(r"[^A-Za-z0-9_.\-]", "-", self.mqtt_host)[:100]
