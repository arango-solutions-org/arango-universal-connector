# MQTT source

`SOURCE=mqtt`. Subscribes to topics on an MQTT broker and stores each message as it is
published, usually within a fraction of a second. New to MQTT? Start with
[MQTT in five minutes](../design/mqtt.md#mqtt-in-five-minutes).

| | |
|---|---|
| Kind | `event` with `SINK=arango`; `row` with `SINK=arango_graph` |
| Delivery | push (broker subscription) |
| Keys | `mqtt_{broker name}_{message key}`; you choose the [message key](#keys-and-duplicates) |
| Cursor | the broker holds unsaved messages for the connector's client ID; `connector_state` holds only what is needed to report losses |
| Access | subscribe only; the connector never publishes |

## Setup

1. **Get the broker's address**, and a login if it needs one. Ask for an account that may
   subscribe to your topics and nothing else.
2. **Choose the topics.** `+` stands for one level and `#` for everything below, as in
   `plant1/+/telemetry` or `plant1/#`. For a graph, name the levels instead:
   `{site}/{device}/telemetry`.
3. **Choose a client ID.** Each connector on a broker needs its own, and it should not
   change: the broker holds messages under that name while the connector is away.
4. **Ask how the broker is set up.** Its limit on held messages (`max_queued_messages` in
   Mosquitto, 1,000 by default) must cover your longest outage, and persistence should be on.
   Messages beyond the limit are lost. The connector [reports this](#lost-messages-are-reported)
   if the broker lets it read its count of dropped messages.

For a broker to try things on, run `make mqtt-up`.

## Configuration

<!-- BEGIN GENERATED: config:mqtt -->
| Variable | Default | Values | Description |
|---|---|---|---|
| `MQTT_HOST` | **required** | text | The broker's host name or address. |
| `MQTT_PORT` | `1883` | integer ≥ 1, ≤ 65535 | The broker's port. Usually 8883 with TLS. |
| `MQTT_TOPICS` | **required** | comma-separated | Topic filters to subscribe to, comma-separated. `+` matches one level and `#` everything below. `{name}` is a `+` with a name, for use in a graph: `{site}/{line}/{device}/telemetry`. |
| `MQTT_CLIENT_ID` | `Arango-MQTT-Connector` | text | The connector's name on the broker. Keep it the same between restarts, so the broker holds messages while the connector is away. Each connector on a broker needs its own. |
| `MQTT_BROKER_NAME` | — | text | Label for the broker, used in keys and `scope.tenant_id`. Defaults to `MQTT_HOST`; set it so keys survive a change of address. |
| `MQTT_USERNAME` | — | text | Login, if the broker needs one. |
| `MQTT_PASSWORD` | — | secret | Password for `MQTT_USERNAME`. Never logged. |
| `MQTT_TLS` | `false` | `true` \| `false` | Encrypt the connection with TLS. |
| `MQTT_CA_FILE` | — | path | CA certificate that signed the broker's, if it is not publicly trusted. |
| `MQTT_CERT_FILE` | — | path | Client certificate, if the broker asks for one. |
| `MQTT_KEY_FILE` | — | path | Private key for `MQTT_CERT_FILE`. |
| `MQTT_PROTOCOL` | `5` | `5` \| `3.1.1` | MQTT version. Use `3.1.1` for brokers without MQTT 5. |
| `MQTT_QOS` | `1` | integer ≥ 0, ≤ 1 | Delivery guarantee to ask for. `1`: messages are resent until saved. `0`: messages can be lost. QoS 2 is not offered, because it can lose a message if the connector crashes before saving it. |
| `MQTT_SESSION_EXPIRY` | `24h` | duration | How long the broker holds messages while the connector is disconnected, e.g. `24h` or `7d`. MQTT 5 only; with 3.1.1 the broker decides. |
| `MQTT_RECEIVE_MAXIMUM` | `100` | integer ≥ 1, ≤ 65535 | Unacknowledged messages the broker may send at once; the rest wait on the broker. MQTT 5 only. |
| `MQTT_DROPPED_TOPIC` | `$SYS/broker/publish/messages/dropped` | text | Topic where the broker publishes how many messages it has dropped, so the connector can report them. The default is Mosquitto's. Leave empty to turn this off. |
| `MQTT_KEY_TYPE` | `uuid7` | `datafield` \| `uuid7` \| `uuid4` \| `hash` \| `topic` | What a message's key is built from. `datafield`: the topic and `MQTT_KEY_FIELDS`, so a repeat overwrites. `uuid7` or `uuid4`: a new id each time. `hash`: the topic and body. `topic`: the topic, keeping only its latest message. |
| `MQTT_KEY_FIELDS` | `` | comma-separated | `datafield` only: JSON fields that identify a message, comma-separated, e.g. `device_id,ts`. Dots reach nested fields: `motor.id`. |
| `MQTT_TIME_FIELD` | — | text | JSON field holding when the message was created: ISO 8601, or epoch seconds or milliseconds. Defaults to the time the message was received. |
| `MQTT_TABLES` | `` | comma-separated | `SINK=arango_graph` only, and required there: the tables each message becomes a row of, as `catalog.schema.table:column` entries, with composite keys as `column1+column2`. |
<!-- END GENERATED: config:mqtt -->

The connector refuses to start if a topic filter is not valid, `MQTT_USERNAME` or
`MQTT_CERT_FILE` is set without its partner, a certificate is given without `MQTT_TLS=true`,
a certificate file does not exist, `datafield` is chosen without `MQTT_KEY_FIELDS`, or
`SINK=arango_graph` is used without `MQTT_TABLES`.

Avoid filters that overlap, such as `a/#,a/b`: a broker may deliver a message once for each.

## Running

**Locally**, with the test broker and an Arango from `docker compose up -d arangodb`:

```bash
make mqtt-up
SOURCE=mqtt MQTT_HOST=localhost 'MQTT_TOPICS=acme/#' ARANGO_COLLECTION=mqtt make run
```

Then publish something from another terminal:

```bash
docker exec arango-connector-mqtt mosquitto_pub -q 1 \
  -t acme/denver/truck17/telemetry -m '{"driver_id": "D42", "speed": 88}'
```

**In Docker**, set the `MQTT_*` variables in `.env` and run
`docker compose --profile mqtt up -d --build`. `MQTT_HOST` must be an address containers can
reach: not `localhost`, but for the test broker on Docker Desktop, `host.docker.internal`.
Put any certificates in `./secrets/mqtt`, readable by uid 10001, and refer to them as
`/secrets/mqtt/…`.

**As a graph**, also set `MQTT_SINK=arango_graph`, `MQTT_RETENTION_DAYS=0`, `MQTT_TABLES`
and `MQTT_HOST_GRAPH_MAPPING_FILE` (by default the sample
[`examples/graph/fleet.yaml`](../../examples/graph/fleet.yaml)). The design page walks
through [that example](../design/mqtt.md#example-arango_graph-configuration) from message to
finished graph.

## How sync works

- **Resume:** a message is acknowledged only once it is in Arango, or in the dead-letter
  file. Until then the broker keeps it, and sends it again after a crash or lost connection.
  Delivery is therefore at-least-once with `MQTT_QOS=1`; with `0`, messages can be lost.
- **First start:** begins with messages published from then on, plus the retained message of
  each topic. Earlier messages are gone: MQTT keeps no history.
- **After downtime:** the broker delivers what it held, up to its limit and
  `MQTT_SESSION_EXPIRY`.
- **Updates and deletes:** MQTT has neither. A message whose key exists overwrites the
  stored one. An empty message is skipped, except with `MQTT_KEY_TYPE=topic`, where it
  overwrites the topic's document with one that has no data.
- **Changing the topics:** the broker remembers the old subscription for the same client ID,
  and may go on sending its messages. They are skipped, with a warning.
- **Failures:** lost connections are retried, waiting up to a minute between attempts. A
  refused login, a refused subscription or an untrusted certificate at startup stops the
  connector, as does another client using its ID. If Arango is unavailable, each write is
  tried three times, then the message goes to the
  [dead-letter file](../../README.md#dead-letter-file).

### Lost messages are reported

MQTT can lose messages before the connector ever sees them. They cannot go to the dead-letter
file, but the connector logs how many there were, the cause and the fix:

| Log event | Level | Cause | Fix |
|---|---|---|---|
| `mqtt_messages_dropped by=broker count=X` | WARNING | Queue overrun: messages arrive faster than a client can save them, so the broker's queue for it filled up | Run more connectors and [split the topics](#keeping-up-with-more-messages) between them. For short bursts, raise the broker's queue limit |
| The same, with `while this connector was disconnected` | WARNING | More messages arrived in that time than the broker holds | Raise the broker's queue limit |
| `mqtt_messages_dropped by=connector count=X` | ERROR | Queue overrun in the connector: QoS 0 messages arrive faster than it can save them | Split the topics, or use QoS 1 for both publishing and `MQTT_QOS` |
| `mqtt_session_lost` | WARNING | The connector was away longer than `MQTT_SESSION_EXPIRY`, or the broker lost its data. The number of messages is unknown | Raise `MQTT_SESSION_EXPIRY`; turn on persistence in the broker |
| `mqtt_drop_reports_unavailable` | WARNING | The broker does not share its count, so its drops **cannot** be reported | Let the account read `MQTT_DROPPED_TOPIC`, or set it to your broker's topic |

To be told, have your log monitoring alert on these names. Some things to know:

- The broker counts drops for **all** its clients together, so `by=broker` can be about another
  client. A message for two clients can count twice.
- The count comes from `MQTT_DROPPED_TOPIC`. The default is Mosquitto's. For another broker, set
  the topic where it publishes a running total, or leave it empty. The account must be allowed to
  read it.
- After a broker restart the count starts again, so drops just before the restart can be missed.
- If a broker crashes, the messages it held are lost and nothing counts them.

`MQTT_QOS=1` prevents losses in a crash or an outage only up to the broker's limit. QoS 2 has
the same limit.

### Keeping up with more messages

One connector saves one message at a time. To save more, run several, each with its own
`MQTT_CLIENT_ID` and **different** topics, for example `MQTT_TOPICS=acme/#` for one and
`MQTT_TOPICS=globex/#` for the other. Connectors with the same topics do not share the work:
each gets every message.

### Keys and duplicates

`MQTT_KEY_TYPE` decides which messages count as the same one:

| Value | Key is built from | A message delivered twice |
|---|---|---|
| `datafield` | the topic and `MQTT_KEY_FIELDS` | is stored once |
| `uuid7`, `uuid4` | a new id | is stored twice |
| `hash` | the topic and body | is stored once, but so are two genuine, identical readings |
| `topic` | the topic | is stored once; only the latest message per topic is kept |

Use `datafield` whenever messages contain something unique, such as a device ID and a
timestamp.

## Document shape

`scope`: `tenant_id` = the broker name, `container_id` = the first topic level, `path` = the
other levels. For a topic starting with `/`, `container_id` is the whole topic.

```json
{
  "_key": "mqtt_fleet-broker_019b6603-5f3a-7c21-9d4e-2b8a6f10c357",
  "schema_version": 4,
  "source": "mqtt",
  "kind": "event",
  "source_id": "019b6603-5f3a-7c21-9d4e-2b8a6f10c357",
  "scope": {
    "tenant_id": "fleet-broker",
    "container_id": "acme",
    "path": ["denver", "truck17", "telemetry"]
  },
  "created_at": "2026-12-28T09:00:00Z",
  "updated_at": null,
  "ingested_at": "2026-12-28T09:00:00.214000Z",
  "expires_at": "2027-01-27T09:00:00Z",
  "payload": {
    "kind": "event",
    "topic": "acme/denver/truck17/telemetry",
    "data": { "driver_id": "D42", "speed": 88, "ts": "2026-12-28T09:00:00Z" },
    "text": null,
    "data_base64": null,
    "content_type": null
  },
  "raw": { "qos": 1, "retain": false, "dup": false, "user_properties": {} }
}
```

- The body is in `data` if it is JSON, `text` if it is any other text, or `data_base64` if it
  is binary. JSON that Arango cannot store (`NaN`, or nested over 100 levels) is kept as text.
- `created_at` is `MQTT_TIME_FIELD`, or the time of arrival if that is unset or unusable.
  Retention counts from it, so a device with a wrong clock can make documents expire early.

With `SINK=arango_graph`, each message becomes one row for each table in `MQTT_TABLES`; see
[Storing messages as a graph](../design/mqtt.md#storing-messages-as-a-graph).

## Privacy and security

Messages are stored whole, so subscribe only to topics whose content may live in Arango. Use
`MQTT_TLS=true` with a login: without TLS, both the password and the messages cross the
network in the clear. The password is never logged, and neither are message bodies, but the
dead-letter file holds failed messages in full. Anyone who can use the connector's client ID
on the broker can receive its messages, so protect that with the broker's access rules.

## Testing

Both commands need only Docker (or Podman) and, for the first, `uv`:

```bash
make mqtt-test-integration                    # crashes, outages, TLS, retained messages, ...
dev/test_msg.sh                               # 5 messages a second for a minute, both sinks
dev/test_msg.sh --rate 100 --duration 30
```

`dev/test_msg.sh` sends 95% normal messages, 4% edge cases (repeats, missing values, plain
text) and 1% errors, half to each sink. It shows throughput and totals as it goes, then
compares what is in Arango and the dead-letter files with what it sent, and exits with 1 if
they differ. `dev/test_msg.sh --help` lists the options.

## Troubleshooting

| Symptom / log event | Cause | Fix |
|---|---|---|
| `mqtt_connect_failed ... retrying=true` | Broker unreachable | Check `MQTT_HOST` and `MQTT_PORT`; in Docker, `localhost` is the container itself |
| `the broker refused the connection` | Wrong login, or client ID not allowed | Check `MQTT_USERNAME`, `MQTT_PASSWORD` and the broker's rules |
| `the broker's certificate is not trusted` | Private CA, or the name does not match | Set `MQTT_CA_FILE`; use the host name in the certificate |
| `another client connected as ...` | Two connectors share a client ID | Give each its own `MQTT_CLIENT_ID` |
| `mqtt_disconnected` every few seconds | The same, on MQTT 3.1.1, which gives no reason | As above |
| Connected, but nothing arrives | The topics do not match, or the broker's rules hide them | Watch with `mosquitto_sub -v -t '#'` using the same login |
| `mqtt_key_fields_missing` | A message lacks a field in `MQTT_KEY_FIELDS`; it was stored under a `uuid7` key | Fix the publisher or the setting |
| `mqtt_time_field_unusable` | `MQTT_TIME_FIELD` is missing, or not a time; the time of arrival was used | As above |
| `mqtt_message_skipped reason=topic_not_configured` | A subscription from an earlier `MQTT_TOPICS` | Use a new `MQTT_CLIENT_ID` |
| `mqtt_message_skipped reason=no_table_matches` | No table in `MQTT_TABLES` has all its key columns in the message | Check the key columns and topic names |
| `envelope_write_failed ... column '…' is not in the row` | The graph mapping names a field the message lacks | Send `null`, or give those messages their own table |
| `mqtt_messages_dropped`, `mqtt_session_lost`, `mqtt_drop_reports_unavailable` | Messages were lost, or could be without a report | See [Lost messages are reported](#lost-messages-are-reported) |

## Not supported yet

- Batched writes: messages are written one at a time, which
  [limits throughput](../design/mqtt.md#risks).
- Publishing to MQTT, shared subscriptions, and QoS 2
  ([why](../design/mqtt.md#why-qos-2-is-not-offered)).
- Binary formats such as Sparkplug B: stored as base64, not decoded.
- Choosing what happens to a repeated key: see the
  [proposed enhancement](../design/mqtt.md#future-enhancement-choosing-what-happens-to-duplicates).
- An ArangoDB Platform Link: MQTT has no history to query.
