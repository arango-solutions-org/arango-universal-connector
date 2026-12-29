# Design: MQTT source

Status: **built**. This page explains the design; [the source page](../sources/mqtt.md) is
the guide to setting it up. Points to settle for a real deployment are under
[Open questions](#open-questions).

## Goal

Receive messages from an MQTT system as they are published, and store them in Arango in
one of two ways:

- **As documents:** each message becomes one document in a collection you name.
- **As a graph:** each message creates or updates nodes and edges, following rules you
  write in a file.

The connector only reads. It never publishes messages to MQTT.

## MQTT in five minutes

MQTT is a lightweight messaging system, common with sensors and factory equipment. The
programs involved never talk to each other directly. They all connect to a central
server, the **broker**, which passes messages along:

```
press7 (sensor) ── publishes ──►  MQTT broker  ── delivers a copy to ──►  a dashboard
                                               ── delivers a copy to ──►  Arango connector ──► Arango
```

1. A temperature sensor on a machine called `press7` connects to the broker.
2. It publishes the message `{"temp": 71.5}` to the **topic**
   `plant1/line4/press7/telemetry`. A topic is an address, written like a folder path.
3. The broker delivers a copy to every program that **subscribed** to that topic.

MQTT is not a database. The broker normally forgets a message once it is delivered, so
there is no history to go back and read. The connector has to be listening, or have asked
the broker to hold messages for it while it is away.

### MQTT terms

| Term | Meaning |
|---|---|
| **Broker** | The central MQTT server that receives and delivers messages. Our test broker is a product called Mosquitto. |
| **Client** | Any program connected to a broker: a sensor, a dashboard, or our connector. |
| **Client ID** | The name a client gives when it connects. The broker uses it to recognise a returning client. |
| **Publish / subscribe** | To send a message to a topic / to ask for messages from topics. |
| **Topic** | A message's address, with levels separated by `/`, such as `plant1/line4/press7/telemetry`. |
| **Topic filter** | A pattern to subscribe with. `+` matches one level and `#` matches everything below: `plant1/+/+/telemetry`, or `plant1/#`. |
| **Body** | The content of a message. MQTT allows any bytes; JSON is common. |
| **QoS** (Quality of Service) | How hard MQTT tries to deliver a message. **0:** send once, may be lost. **1:** resend until confirmed, so it may arrive twice. **2:** exactly once between client and broker, but slower. |
| **Acknowledgement** | The confirmation a client's software sends the broker to say "I have this message". Used with QoS 1 and 2. |
| **Session** | The broker's record of one client: its subscriptions, and the messages waiting for it. |
| **Retained message** | A message the broker keeps as the latest value of its topic, and gives to each new subscriber. The publisher chooses this. |

### Connector terms

These belong to this project, not to MQTT.

| Term | Meaning |
|---|---|
| **Source** | Where data comes from: Slack, Gmail, Jira, Databricks, and now MQTT. Chosen with `SOURCE=`. |
| **Sink** | Where data drains to, as water does from a tap (the source). Here that is always Arango, so `SINK=` chooses the form: `arango` for documents, `arango_graph` for nodes and edges. Every source uses these same two. |
| **Envelope** | The standard wrapper every source puts its data in, so that a sink need not know where it came from. |
| **Mapping file** | A YAML file telling the graph sink which table rows become which nodes and edges. |
| **Dead-letter file** | A local file for items that could not be written to Arango, so they are not lost. |

## How messages are received

### Staying connected

When a client disconnects, a broker can forget it or hold its messages until it returns.
We ask it to hold them, using three standard MQTT settings:

- **The same client ID every time,** so the broker recognises the connector when it
  comes back.
- **"Clean start" turned off.** Clean start tells the broker to discard the client's old
  session and begin again. Turned off, the connector picks up where it left off.
- **A session expiry:** how long the broker keeps the connector's MQTT session, with its
  waiting messages, after a disconnect. This has nothing to do with Arango.

In tests with our broker, messages published while the client was away arrived in order
when it came back, even after the broker itself restarted.

**There is a limit.** The broker holds only so many messages per client; Mosquitto's
default is 1,000. We published 1,200 while disconnected, and 1,000 arrived. The broker sends
no error, so the connector watches the broker's own count of dropped messages and
[logs a warning](../sources/mqtt.md#lost-messages-are-reported) when it rises. Whoever runs
the broker should size this limit for the longest outage they want to survive.

### Confirming only after saving

Most MQTT software acknowledges a message the moment it arrives. If the connector then
crashed before saving, that message would be gone. So the connector's code acknowledges a
message only **after** it is written to Arango, or to the dead-letter file if Arango
refuses it. This is automatic; no person is involved.

If the connector crashes first, the broker sends the message again. The trade-off is that
a crash between saving and acknowledging delivers the same message twice, which is what
[Keys and duplicates](#keys-and-duplicates) deals with.

QoS 0 messages have no acknowledgement, so they can be lost in a crash or a surge.

### Why QoS 2 is not offered

QoS 2 sounds safest, but here it is not. Its "exactly once" covers only the journey from
broker to client: the client library confirms receipt before our code has saved anything. We
tested a crash at that point. The QoS 1 message was sent again; the QoS 2 message was lost.
QoS 1 with `MQTT_KEY_TYPE=datafield` gives the result people want from QoS 2: every message
stored once.

### Does reading remove messages?

Not for anyone else. Every subscriber gets its own copy, so the connector never takes a
message away from another program. Acknowledging only clears the connector's own copy.

### Retained messages

The connector subscribes each time it connects: at startup, and after any network drop.
By default, the broker would send every retained message again each time, storing the same
values repeatedly. MQTT 5 lets us ask for them only when the subscription is new, so we do.
The older MQTT 3.1.1 has no such option, so there they arrive again on every connection.

## Settings

### Connection

| Variable | Default | Purpose |
|---|---|---|
| `MQTT_HOST`, `MQTT_PORT` | required, `1883` | The broker's address |
| `MQTT_TOPICS` | required | Topic filters to subscribe to, comma-separated. A level can be named instead of using `+`: `{site}/{line}/{device}/telemetry` subscribes to `+/+/+/telemetry` and gives each level a name for use in a graph |
| `MQTT_CLIENT_ID` | `Arango-MQTT-Connector` | The connector's name on the broker. Keep it the same between restarts. The default suits a single connector. If several use the same broker, give each its own: when two share an ID, the broker disconnects the first as the second connects |
| `MQTT_BROKER_NAME` | the host | Your label for this broker, stored with each message. Setting it means keys do not change if the broker moves to a new address |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | none | Login, if the broker needs one |
| `MQTT_TLS`, `MQTT_CA_FILE`, `MQTT_CERT_FILE`, `MQTT_KEY_FILE` | off | Encryption and certificates |
| `MQTT_PROTOCOL` | `5` | MQTT version: `5`, or `3.1.1` for older brokers |

### Delivery

| Variable | Default | Purpose |
|---|---|---|
| `MQTT_QOS` | `1` | The highest delivery guarantee to ask for: `0` or `1`, as defined [above](#mqtt-terms). A message published at a lower level keeps that lower level; one published at 2 arrives at 1. See [why not 2](#why-qos-2-is-not-offered) |
| `MQTT_SESSION_EXPIRY` | `24h` | How long the broker holds messages while the Arango MQTT connector is disconnected. MQTT 5 only; with 3.1.1 the broker decides |
| `MQTT_DROPPED_TOPIC` | Mosquitto's | Where the broker publishes how many messages it has dropped, so the connector can report them |
| `MQTT_RECEIVE_MAXIMUM` | `100` | How many unacknowledged messages the broker may send at once. The rest wait on the broker and follow as earlier ones are saved. They are lost only if the broker's own limit is reached. Messages are still saved one at a time, in order. MQTT 5 only |

### Storage

| Variable | Default | Purpose |
|---|---|---|
| `MQTT_KEY_TYPE` | `uuid7` | How each message gets its key; see [Keys and duplicates](#keys-and-duplicates) |
| `MQTT_KEY_FIELDS` | none | JSON fields that identify a message, such as `device_id,ts`. Required for, and only used by, `MQTT_KEY_TYPE=datafield` |
| `MQTT_TIME_FIELD` | none | JSON field holding when the message was created. If unset, or missing from a message, the time the connector received it is used |
| `MQTT_TABLES` | none | Required for, and only used by, `SINK=arango_graph`: the tables each message is turned into; see [Storing messages as a graph](#storing-messages-as-a-graph) |

Where data goes is set by variables every connector already shares:

| Variable | Purpose |
|---|---|
| `SINK` | `arango` for documents, `arango_graph` for nodes and edges |
| `ARANGO_COLLECTION` | With `SINK=arango`: the collection to write to, such as `ARANGO_COLLECTION=mqtt`. This does what an `MQTT_COLLECTION` would, so we do not add one |
| `GRAPH_MAPPING_FILE` | With `SINK=arango_graph`: the file naming the graph, its collections and its edges; see [Storing messages as a graph](#storing-messages-as-a-graph) |
| `RETENTION_DAYS` | Days to keep documents, 30 by default, counted from `created_at`. A device with a wrong clock can therefore cause early deletion. Does not apply to graphs |

The connector refuses to start, and says why, if a topic filter is invalid, only half of a
login or certificate pair is set, `datafield` is chosen without `MQTT_KEY_FIELDS`, or
`SINK=arango_graph` is chosen without `MQTT_TABLES`.

## Keys and duplicates

Every Arango document has a `_key` that is unique in its collection. MQTT messages carry
no ID, so the connector has to create one. If a sensor sends `21.5` twice, MQTT cannot tell
us whether that is two readings or one reading delivered twice. **Only something unique
inside the message can settle that,** so you choose the approach that suits your data.

### Choosing a key: `MQTT_KEY_TYPE`

| Value | Key is built from | Use it when |
|---|---|---|
| `datafield` | The topic plus `MQTT_KEY_FIELDS` | Messages contain something unique, such as a device ID and timestamp. **Best choice when possible:** repeats are recognised |
| `uuid7` (default) | A new ID that sorts by arrival time | Nothing unique is available. Nothing is lost, but a repeated delivery is stored twice |
| `uuid4` | A new random ID | As `uuid7`, when keys must not reveal arrival time |
| `hash` | A fingerprint of the topic and body | Identical messages really are the same thing. Two genuine but identical readings share a key |
| `topic` | The topic alone | You want only the latest value for each topic, not a history |

If a `datafield` message lacks one of its fields, the connector logs a warning and uses a
`uuid7` key, so that the message is still stored.

Letting Arango assign the key (`auto`) is possible but left out. An insert returns the new
key, so edges could still be connected by saving the node first. The problem is a lost
reply: if Arango saves the message but the connection drops before it answers, the
connector does not know the key and has to try again, which stores a second copy. With
`uuid7`, the connector picks the key before the first attempt, so trying again overwrites
the same document. It also lets nodes and edges be prepared together, which would make
writing in batches simpler.

### When the key already exists

The new message replaces the stored one, as with every other source. If the broker repeats
a message, a `datafield` key makes the repeat overwrite the original, so there is no
duplicate. Other behaviours are a
[recommended future enhancement](#future-enhancement-choosing-what-happens-to-duplicates).

### Empty messages

In MQTT, publishing an empty retained message to a topic clears its retained value. Could
that remove data from Arango? Only if we can tell which document it refers to, and an empty
message has no fields to identify one:

- **With `MQTT_KEY_TYPE=topic`,** the topic identifies the document, so
  the empty message replaces it with one whose `data` is empty. The document remains, as a
  record that the value was cleared.
- **With any other key type,** there is no matching document, so the message is logged and
  skipped.

Actually deleting documents is not supported by any connector yet.

## Storing messages as documents

With `SINK=arango`, `{"temp": 71.5}` published to `plant1/line4/press7/telemetry` is stored
as one document. The outer fields are the envelope, the same for every connector, so one
query can cover Slack messages, Jira issues and sensor readings alike.

```json
{
  "_key": "mqtt_factory-broker_019b6603-5f3a-7c21-9d4e-2b8a6f10c357",
  "schema_version": 4,
  "source": "mqtt",
  "kind": "event",
  "source_id": "019b6603-5f3a-7c21-9d4e-2b8a6f10c357",
  "scope": {
    "tenant_id": "factory-broker",
    "container_id": "plant1",
    "path": ["line4", "press7", "telemetry"]
  },
  "created_at": "2026-12-28T14:15:03.123456Z",
  "updated_at": null,
  "ingested_at": "2026-12-28T14:15:03.123456Z",
  "expires_at": "2027-01-27T14:15:03.123456Z",
  "payload": {
    "kind": "event",
    "topic": "plant1/line4/press7/telemetry",
    "data": { "temp": 71.5 },
    "text": null,
    "data_base64": null,
    "content_type": null
  },
  "raw": { "qos": 1, "retain": false, "dup": false, "user_properties": {} }
}
```

| Field | Meaning |
|---|---|
| `source`, `kind` | Which connector stored this, and what sort of thing it is. MQTT messages are `event`s |
| `source_id` | The part of the key that identifies this message |
| `scope` | Where it came from, from widest to narrowest. Each connector fills the same three fields: for Slack they hold the workspace and channel; for MQTT, the broker name (`tenant_id`), first topic level (`container_id`) and remaining levels (`path`) |
| `created_at` | When the message was created: `MQTT_TIME_FIELD`, or else when it was received |
| `ingested_at` | When the connector received it, by the connector's clock |
| `expires_at` | When `RETENTION_DAYS` will delete it |
| `payload` | The message. The body goes in `data` if it is JSON, `text` if it is other readable text, or `data_base64` if it is binary |
| `raw` | Delivery details from MQTT, for troubleshooting |

## Storing messages as a graph

One message often describes several things. The example contains a reading, the device
that sent it, and the line that device is on:

```
(Line: line4) ◄── ON_LINE ── (Device: press7) ── REPORTED ──► (Reading: 71.5)
```

The existing `arango_graph` sink can store this without any changes. It was built for
Databricks, so it expects **rows from tables**: a mapping file says which table's rows
become which nodes and edges. The MQTT source therefore presents each message as rows.

### Step 1: turn a message into rows

`MQTT_TOPICS` names the topic levels, and `MQTT_TABLES` lists the tables, in the same
format as `DATABRICKS_TABLES`: a three-part name, then the columns that identify a row.

```bash
MQTT_TOPICS={site}/{line}/{device}/telemetry
MQTT_TABLES=factory.mqtt.lines:site+line,factory.mqtt.devices:site+device,factory.mqtt.readings:message_key
```

These tables exist only as labels linking the source to the mapping file; no such tables
are created. Our example message becomes one row for each. All the rows have the same
columns, and differ only in which of them identify the row:

| `site` | `line` | `device` | `temp` | `message_key` | `created_at` |
|---|---|---|---|---|---|
| `plant1` | `line4` | `press7` | `71.5` | `019b6603-…` | `2026-12-28T14:15:03.123456Z` |

- `site`, `line` and `device` are the named topic levels.
- `temp` comes from the JSON body. A nested field gets a dotted name, such as `motor.temp`.
- `message_key` is the key chosen with `MQTT_KEY_TYPE`, and `created_at` is the message time.
- If a body field has the same name as one of the others, the others win.
- A body that is not a JSON object, such as a bare `21.5`, becomes a column named `value`.

A table is skipped for messages that lack one of its identifying columns, so different
topics can feed different tables.

### Step 2: map the rows to nodes and edges

```yaml
version: 1
graph: factory

vertices:                                 # nodes
  - collection: Line                      # one per site + line
    source: mqtt
    table: factory.mqtt.lines
    attributes: {site: site, name: line}
  - collection: Device                    # one per site + device
    source: mqtt
    table: factory.mqtt.devices
    attributes: {name: device}
  - collection: Reading                   # one per message
    source: mqtt
    table: factory.mqtt.readings
    attributes: {temp: temp, at: created_at}

edges:
  - collection: ON_LINE                   # one per device, so it moves with it
    source: mqtt
    table: factory.mqtt.devices
    from: {collection: Device, columns: [site, device]}
    to: {collection: Line, columns: [site, line]}
  - collection: REPORTED                  # one per reading
    source: mqtt
    table: factory.mqtt.readings
    from: {collection: Device, columns: [site, device]}
    to: {collection: Reading, columns: [message_key]}
```

We tested this file with hand-made rows, the unchanged sink and a real Arango: it created
this graph, and sending a message twice added nothing. The format is described in full in
[Graph sink](../graph-sink.md).

Two behaviours of the sink to know about:

- **Nodes are replaced, not merged.** `Device` is rewritten with every message, so any
  fields another program added to it are lost. Keep such data in a separate collection.
- **A missing column is an error, but `null` is not.** If a rule names `temp` and a message
  has no such field, that row goes to the dead-letter file. If the field is there but `null`,
  the row is stored, and any edge that depends on it is left out. Give messages of different
  shapes their own tables.

### Connecting to nodes that already exist

Suppose Arango already has an `Asset` collection from another system, where `press7` is a
`_key`. The sink only lets an edge point at a collection listed under `vertices`, so list
it with a table name that no message uses. The connector can then point at `Asset` but
never writes to it:

```yaml
vertices:
  - collection: Asset
    source: mqtt
    table: factory.existing.assets        # not in MQTT_TABLES, so never written

edges:
  - collection: INSTALLED_AS
    source: mqtt
    table: factory.mqtt.devices
    from: {collection: Device, columns: [site, device]}
    to: {collection: Asset, columns: [device]}    # finds Asset/press7
```

- **The message must contain the existing node's `_key`.** Finding a node by another
  field, such as a serial number, is not supported.
- Arango does not check that the node exists. If it does not, the edge is still saved and
  points at nothing until the node appears. A misspelled collection name is not caught
  either: the sink creates an empty collection.
- Give the MQTT graph its own name. The sink does not add new edge types to a graph that
  already exists. A collection can belong to several graphs, so `Asset` can stay in its
  current graph and also appear in `factory`.

## How the code is organised

Each connector is built from the same parts, in the same places. This is what each part
does and what MQTT needs.

| Part | What it is for | MQTT version |
|---|---|---|
| **Settings** | Reads and checks the connector's environment variables, and supplies the text for the generated documentation tables | `sources/mqtt/config.py` |
| **Client** | The only code that talks to the outside system. Keeping it in one file lets tests swap in a fake broker, and lets us change MQTT library without touching the rest | `sources/mqtt/client.py`, using the `paho-mqtt` library |
| **Normalize** | Converts one incoming message to an envelope, or for a graph, to one row envelope per table. It uses no network or database, so it is easy to test: message in, envelopes out | `sources/mqtt/normalize.py` |
| **Payload** | Defines the fields of the envelope's `payload`. These are named for the kind of data, not the product: Slack uses `message`, which Teams could share. A sensor event is not a chat message, so we add `event` for documents. It lives with the MQTT code, and could move to the shared file if another source needs it. For graphs we use the existing `row` | `EventPayload` in `sources/mqtt/payload.py` |
| **Adapter** | The part that keeps running. It connects, passes each message through *normalize*, hands it on to be saved, then acknowledges it. Slack's listens for messages like this one; the other three check for changes on a timer | `sources/mqtt/adapter.py`, class `MqttAdapter` |
| **Registration** | Lets `SOURCE=mqtt` find the adapter | A new entry in `registry.py` |
| **Documentation** | The source's entry in the catalogue, its own page, and sample settings | `catalog.py`, `docs/sources/mqtt.md`, `.env.example` |
| **Compose profile** | Lets Docker start this connector; see below | `docker-compose.yml` |

The adapter and registration live in `packages/standalone`; settings, client, normalize,
payload and catalogue live in `packages/core`. These locations match the other four
connectors, except that Slack has no separate client file and only MQTT has its own payload
file.

### Leaving existing connectors alone

No existing code changes. MQTT is a new source feeding the two existing sinks, and the
pipeline, sinks, graph mapping code and other four connectors stay as they are.

A few shared files gain **new entries**, because that is how the project finds and
documents a connector: `registry.py`, `catalog.py`, `docker-compose.yml`, `.env.example`,
the dependency list (for `paho-mqtt`) and the documentation. Nothing already in them is
altered.

### Compose profile and naming

A Compose profile is a named group of containers in `docker-compose.yml`. You see it only
there and on the command line: `docker compose --profile mqtt up`.

Existing profiles are named after their source (`slack`, `gmail`, `jira`, `databricks`),
and services are called `connector-gmail` and so on. "Arango" is missing from both, but
Docker prefixes container names with the project folder, giving
`arango-universal-connector-connector-mqtt-1`.

**Recommendation for all connectors:** keep this pattern, so MQTT uses the profile `mqtt`
and the service `connector-mqtt`. Setting a fixed project name in `docker-compose.yml`
would guarantee the prefix whatever the folder is called, but it would also rename the
data volumes, and existing users would appear to lose their data. If we want that, it
should be a separate change with migration steps.

### Receiving and saving separately

The connector does two jobs at once: one part receives messages into a short waiting line,
the other saves them in order. If one part did both, a slow write to Arango would stop the
connector answering the broker's regular "are you still there?" checks, and the broker
would disconnect it.

| If this happens | The connector |
|---|---|
| The connection drops | Reconnects, waiting longer after each failure. Unacknowledged messages are sent again |
| The login or a subscription is refused at startup | Stops with a clear message |
| Another client connects with the same client ID | Stops with a message naming `MQTT_CLIENT_ID`, rather than reconnecting and disconnecting the other in an endless loop. MQTT 3.1.1 does not give a reason for the disconnect, so there it can only log repeated disconnects |
| A message cannot be understood | Logs its topic (never its contents) and moves on |
| Arango refuses a write or is unavailable | Retries three times, then saves the message to the dead-letter file |
| The waiting line is full | QoS 1: the rest wait on the broker. QoS 0: drops them, and logs how many |

## Risks

- **Speed.** The connector makes one request to Arango per document. In a test with everything
  in containers on one laptop, a graph like the fleet example (eight requests per message)
  kept up to about 350 messages per second, and plain documents to at least 750. Measure
  your own with `dev/test_msg.sh --rate`. Going much faster would mean writing in batches,
  which would be a change to the shared code.
- **Graphs grow forever.** `RETENTION_DAYS` does not apply to graphs. That suits customer
  records but not sensor readings, so collections such as `Reading` probably need their own
  time limit.
- **Loss in a long outage,** once the broker's holding limit is reached. At 50
  messages per second, Mosquitto's default of 1,000 lasts 20 seconds.
- **Loss when messages arrive too fast.** The same limit applies while the connector is
  running but falling behind. In the test above, at 750 messages per second the graph's
  backlog reached the limit and the broker dropped the rest. The connector cannot prevent
  either kind of loss, but it [reports them](../sources/mqtt.md#lost-messages-are-reported).
- **Loss if the broker crashes.** Mosquitto holds waiting messages in memory. With its
  `persistence` setting on, it also saves them to disk, but by default only every 30
  minutes and on a clean shutdown. A crash or power cut loses any undelivered messages
  since the last save, and the connector cannot detect it. Whoever runs the broker should
  turn persistence on and consider a shorter `autosave_interval`. Other brokers differ.
- **One rule per collection.** The graph sink allows one rule for each collection and
  replaces whole nodes, so a `Device` cannot combine fields from two topics, such as
  `telemetry` and `status`.

## Testing

| Command | What it checks |
|---|---|
| `make test` | Settings, topics, conversion and the adapter's logic, with a fake broker |
| `make mqtt-test-integration` | A real broker and Arango: messages sent while the connector is down, a killed connector, a clean stop, a dropped connection, a broker restart, an Arango outage, retained messages, repeats, TLS and login, a duplicate client ID, MQTT 3.1.1 |
| `make mqtt-test` | Everything in containers: a steady stream of mostly normal messages, with some edge cases and errors, through both sinks. Counts what reached Arango and compares it with what was sent |

## Open questions

1. **Real examples:** what do your topics and message bodies look like? This decides the
   mapping, whether `datafield` keys will work, and whether binary formats matter.
2. **Volume:** roughly how many messages per second? The sinks write one item at a time, so
   a high rate may need a separate change to shared code.
3. **History:** should every reading become a node, or only the latest per device?

## Future enhancement: choosing what happens to duplicates

Recommended for **the sinks, and so for all connectors**, rather than for MQTT alone. It
needs its own design, because it changes code that every source uses.

Today a sink always replaces a document whose key already exists. A setting such as
`KEY_DUPE_BEHAVIOR` could offer a choice:

| Value | Stored document | New item |
|---|---|---|
| `overwrite` (default, as today) | Replaced | Stored |
| `ignore` | Kept | Skipped silently |
| `warn` | Kept | Skipped, with a warning in the log |
| `error` | Kept | Logged as an error and saved in the dead-letter file |
| `sequence` | Kept | Stored too, under the same key plus a timestamp and random digits |

Points for that design:

- Slack, Gmail, Jira and Databricks rely on overwriting to apply edits, so `overwrite` must
  stay the default, and the other values would make them miss updates.
- In a graph, nodes such as `Device` recur with every message by design. The setting would
  have to apply per collection, or every second message would count as a duplicate.
- A retry after a lost reply finds its own first attempt already stored, which must not be
  treated as a duplicate.
- `sequence` changes a key while saving, so edges would have to be adjusted to match.

## Out of scope

- **Publishing from Arango to MQTT.** No connector writes back to its source today. It
  would need a new mechanism, designed for all of them.
- **An MQTT version for ArangoDB Platform Links.** Links answer questions on demand, and
  MQTT has no history to search.
- **Several connectors sharing one subscription** to go faster, because messages could then
  be saved out of order.

## Test broker

```bash
make mqtt-up      # build and start the broker on localhost:1883, and 8883 with TLS
make mqtt-down    # stop it
```

This needs Docker or Podman, with Compose. If a port is taken, use
`make mqtt-up MQTT_PORT=11883 MQTT_TLS_PORT=18883`. To try it, watch every topic in one terminal:

```bash
docker exec -it arango-connector-mqtt mosquitto_sub -v -t '#'
```

and publish a message from another:

```bash
docker exec arango-connector-mqtt mosquitto_pub -q 1 \
  -t plant1/line4/press7/telemetry -m '{"temp": 71.5}'
```

Port 1883 has no login or encryption, and the login and certificates for port 8883 are in
the repository, so both accept connections only from your own machine.

## Example: arango_graph Configuration

A fictional delivery fleet, from MQTT message to finished graph. It uses only settings and
a mapping file; no custom code is involved.

### The messages

Each truck reports its speed and current driver. Truck 17 sends two messages, with a change
of driver in between:

```
Topic:   acme/denver/truck17/telemetry
Body 1:  {"driver_id": "D42", "speed": 88, "ts": "2026-12-28T09:00:00Z"}
Body 2:  {"driver_id": "D77", "speed": 64, "ts": "2026-12-28T13:00:00Z"}
```

### The settings

```bash
SOURCE=mqtt
SINK=arango_graph
GRAPH_MAPPING_FILE=fleet.yaml
RETENTION_DAYS=0

MQTT_HOST=localhost
MQTT_BROKER_NAME=fleet-broker
MQTT_TOPICS={company}/{depot}/{truck}/telemetry
MQTT_TIME_FIELD=ts
MQTT_TABLES=fleet.mqtt.depots:company+depot,fleet.mqtt.trucks:company+truck,fleet.mqtt.drivers:driver_id,fleet.mqtt.readings:message_key
```

### The rows

Each message becomes four rows, one per table. Every row has all the columns (`company`,
`depot`, `truck`, `driver_id`, `speed`, `ts`, `message_key`, `created_at`). What differs is
the columns that identify it:

| Table | Message 1 | Message 2 |
|---|---|---|
| `fleet.mqtt.depots` | `acme:denver` | `acme:denver` (same) |
| `fleet.mqtt.trucks` | `acme:truck17` | `acme:truck17` (same) |
| `fleet.mqtt.drivers` | `D42` | `D77` |
| `fleet.mqtt.readings` | `msg-001` | `msg-002` |

`msg-001` and `msg-002` stand in for generated message keys, which are really long UUIDs.

### The mapping file

`fleet.yaml`:

```yaml
version: 1
graph: fleet

vertices:
  - collection: Depot
    source: mqtt
    table: fleet.mqtt.depots
    attributes: {name: depot}
  - collection: Truck
    source: mqtt
    table: fleet.mqtt.trucks
    attributes: {name: truck}
  - collection: Driver
    source: mqtt
    table: fleet.mqtt.drivers
    attributes: {driver_id: driver_id}
  - collection: Reading
    source: mqtt
    table: fleet.mqtt.readings
    attributes: {speed: speed, driver_id: driver_id, at: created_at}

edges:
  - collection: BASED_AT
    source: mqtt
    table: fleet.mqtt.trucks
    from: {collection: Truck, columns: [company, truck]}
    to: {collection: Depot, columns: [company, depot]}
  - collection: DRIVEN_BY
    source: mqtt
    table: fleet.mqtt.trucks
    from: {collection: Truck, columns: [company, truck]}
    to: {collection: Driver, columns: [driver_id]}
  - collection: REPORTED
    source: mqtt
    table: fleet.mqtt.readings
    from: {collection: Truck, columns: [company, truck]}
    to: {collection: Reading, columns: [message_key]}
```

### The result in Arango

After both messages:

| Node | Fields |
|---|---|
| `Depot/acme:denver` | `name: denver` |
| `Truck/acme:truck17` | `name: truck17` |
| `Driver/D42` | `driver_id: D42` |
| `Driver/D77` | `driver_id: D77` |
| `Reading/msg-001` | `speed: 88`, `driver_id: D42`, `at: 2026-12-28T09:00:00.000000Z` |
| `Reading/msg-002` | `speed: 64`, `driver_id: D77`, `at: 2026-12-28T13:00:00.000000Z` |

| Edge | From | To |
|---|---|---|
| `BASED_AT/acme:truck17` | `Truck/acme:truck17` | `Depot/acme:denver` |
| `DRIVEN_BY/acme:truck17` | `Truck/acme:truck17` | `Driver/D77` |
| `REPORTED/msg-001` | `Truck/acme:truck17` | `Reading/msg-001` |
| `REPORTED/msg-002` | `Truck/acme:truck17` | `Reading/msg-002` |

```
(Depot denver) ◄── BASED_AT ── (Truck 17) ── DRIVEN_BY ──► (Driver D77)     (Driver D42)
                                   ├── REPORTED ──► (Reading 88)
                                   └── REPORTED ──► (Reading 64)
```

- **Repeats update and new things add.** Two messages gave one depot and one truck, but two
  readings, because the identifying columns decide what counts as the same thing.
- **An edge can move.** `DRIVEN_BY` comes from the `trucks` table, so each truck has one. It
  now points to D77, and D42 is no longer connected.

### Adding history: who was driving at a given time?

`DRIVEN_BY` shows only the current driver. To look back in time, add a second edge from the
`readings` table, which has a row for every message. Add this to `edges` in `fleet.yaml`:

```yaml
  - collection: DRIVEN_BY_HISTORY
    source: mqtt
    table: fleet.mqtt.readings
    from: {collection: Truck, columns: [company, truck]}
    to: {collection: Driver, columns: [driver_id]}
    attributes: {at: created_at}
```

Make this change before the first run. The sink does not add new edge types to a graph that
already exists.

There is now one history edge per message, and `DRIVEN_BY` still shows the current driver:

| Edge | From | To | `at` |
|---|---|---|---|
| `DRIVEN_BY_HISTORY/msg-001` | `Truck/acme:truck17` | `Driver/D42` | `2026-12-28T09:00:00.000000Z` |
| `DRIVEN_BY_HISTORY/msg-002` | `Truck/acme:truck17` | `Driver/D77` | `2026-12-28T13:00:00.000000Z` |

To find who was driving at 10:00, take the last edge at or before that time:

```aql
FOR driver, e IN 1..1 OUTBOUND "Truck/acme:truck17" DRIVEN_BY_HISTORY
  FILTER e.at <= "2026-12-28T10:00:00Z"
  SORT e.at DESC
  LIMIT 1
  RETURN driver.driver_id
```

This returns `D42`. The cost is volume: a truck reporting every second adds 86,400 history
edges a day, most of them repeating the same driver.

## Example: arango Configuration

The same two messages stored as plain documents. There is no mapping file, no tables and
no edges: each message becomes one document.

### The document settings

```bash
SOURCE=mqtt
SINK=arango
ARANGO_COLLECTION=mqtt
RETENTION_DAYS=30

MQTT_HOST=localhost
MQTT_BROKER_NAME=fleet-broker
MQTT_TOPICS=acme/+/+/telemetry
MQTT_TIME_FIELD=ts
```

### The documents in Arango

The first message, in the collection `mqtt`:

```json
{
  "_key": "mqtt_fleet-broker_msg-001",
  "schema_version": 4,
  "source": "mqtt",
  "kind": "event",
  "source_id": "msg-001",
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

The second is a separate document, `mqtt_fleet-broker_msg-002`, with its own `data` and
times. Every message is kept until it expires, so history needs no extra setup. The same
question, who was driving at 10:00:

```aql
FOR m IN mqtt
  FILTER m.payload.topic == "acme/denver/truck17/telemetry"
  FILTER m.created_at <= "2026-12-28T10:00:00Z"
  SORT m.created_at DESC
  LIMIT 1
  RETURN m.payload.data.driver_id
```

This also returns `D42`.

### Which to choose

| Choose | When |
|---|---|
| `SINK=arango` | You want a simple record of every message, want old ones to expire, or do not yet know how you will use the data |
| `SINK=arango_graph` | You want to follow connections, such as every truck based at a depot and who drives them |

A connector uses one sink. To have both, run two connectors, each with its own
`MQTT_CLIENT_ID`.
