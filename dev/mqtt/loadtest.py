"""Send a known mix of messages through both sinks, and report what reached ArangoDB.

Run by dev/test_msg.sh, in a container on the stack of dev/mqtt/compose.test.yaml.

Nothing in the report comes from the connectors themselves: it is counted from the
database and the dead-letter files, and compared with what was sent. Every run has its
own id, so runs never count each other's messages.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
from arango import ArangoClient

SINKS = ("documents", "graph")
TITLES = {"documents": "SINK=arango", "graph": "SINK=arango_graph"}
DEAD_LETTERS = Path("/dead-letters")

# Each hundred messages: 95 normal, 4 edge cases, 1 error.
EDGE_PER_100, ERROR_PER_100 = 4, 1
EDGES = {"documents": ("overwrite", "missing", "text"), "graph": ("overwrite", "missing")}
ERRORS = {"documents": ("bad_type",), "graph": ("no_speed", "bad_key")}

# Refuses a speed that is not a number, as a real deployment's rules might.
DOCUMENT_RULE = {
    "message": "speed must be a number",
    "level": "strict",
    "rule": {
        "properties": {
            "payload": {
                "properties": {
                    "data": {"properties": {"speed": {"type": "number"}}},
                }
            }
        }
    },
}

COUNT_DOCUMENTS = """
FOR d IN mqtt
  FILTER d.scope.container_id == "documents" AND d.scope.path[0] == @run
  COLLECT AGGREGATE
    new = COUNT(1),
    overwrites = SUM(d.payload.data.rev == 2 ? 1 : 0),
    missing = SUM(d.payload.data.driver_id == null ? 1 : 0)
  RETURN {new, overwrites, missing}
"""
COUNT_GRAPH = """
FOR r IN Reading
  FILTER r.run == @run
  COLLECT AGGREGATE
    new = COUNT(1),
    overwrites = SUM(r.rev == 2 ? 1 : 0),
    missing = SUM(r.driver_id == null ? 1 : 0)
  RETURN {new, overwrites, missing}
"""
GRAPH_SHAPE = """
LET trucks = (FOR t IN Truck FILTER t.run == @run RETURN t._id)
RETURN {
  "Truck nodes": LENGTH(trucks),
  "BASED_AT edges": LENGTH(FOR e IN BASED_AT FILTER e._from IN trucks RETURN 1),
  "Reading nodes": LENGTH(FOR r IN Reading FILTER r.run == @run RETURN 1),
  "REPORTED edges": LENGTH(FOR e IN REPORTED FILTER e._from IN trucks RETURN 1),
  "Readings without their truck": LENGTH(
    FOR r IN Reading
      FILTER r.run == @run
      FILTER LENGTH(FOR t IN 1..1 INBOUND r REPORTED FILTER t != null RETURN 1) != 1
      RETURN 1)
}
"""


@dataclass
class Counts:
    """What happened to the messages of one sink."""

    new: int = 0
    overwrites: int = 0
    missing: int = 0  # among the new ones: stored, without an optional value
    errors: int = 0

    @property
    def success(self) -> int:
        return self.new + self.overwrites

    @property
    def processed(self) -> int:
        return self.success + self.errors

    def __add__(self, other: Counts) -> Counts:
        return Counts(
            self.new + other.new,
            self.overwrites + other.overwrites,
            self.missing + other.missing,
            self.errors + other.errors,
        )


@dataclass
class Plan:
    """The messages for one run, and how each should end up."""

    run: str
    messages: list[tuple[str, bytes]] = field(default_factory=list)
    expected: dict[str, Counts] = field(default_factory=lambda: {s: Counts() for s in SINKS})
    cases: Counter[str] = field(default_factory=Counter)


def make_plan(run: str, total: int, rng: random.Random) -> Plan:
    plan = Plan(run)
    kinds: list[str] = []
    while len(kinds) < total:
        # The odd messages out are never first, so there is always one to overwrite.
        block = ["edge"] * EDGE_PER_100 + ["error"] * ERROR_PER_100
        block += ["normal"] * (90 - len(block))
        rng.shuffle(block)
        kinds += ["normal"] * 10 + block
    turn: Counter[tuple[str, str]] = Counter()
    originals: dict[str, list[tuple[str, dict[str, Any]]]] = {s: [] for s in SINKS}
    for number, kind in enumerate(kinds[:total]):
        # Each kind takes turns between the sinks, so both get their share of everything.
        sink = SINKS[turn[("sink", kind)] % 2]
        turn[("sink", kind)] += 1
        case = kind
        if kind != "normal":
            choices = (EDGES if kind == "edge" else ERRORS)[sink]
            case = choices[turn[(sink, kind)] % len(choices)]
            turn[(sink, kind)] += 1
        truck = rng.randrange(20)
        topic = f"{sink}/{run}/depot{truck % 4}/truck{truck}/telemetry"
        body: dict[str, Any] = {
            "msg_id": number,
            "rev": 1,
            "driver_id": f"D{rng.randrange(40)}",
            "speed": rng.randrange(130),
        }
        expected = plan.expected[sink]
        plan.cases[f"{sink}:{case}"] += 1
        if case == "overwrite":  # an earlier message again, with a new speed
            topic, original = originals[sink].pop(rng.randrange(len(originals[sink])))
            body = {**original, "rev": 2, "speed": 999}
            expected.overwrites += 1
        elif case == "missing":  # absent in a document; null in a graph row
            body.pop("driver_id")
            if sink == "graph":
                body["driver_id"] = None
            expected.new += 1
            expected.missing += 1
        elif case == "text":  # not JSON at all: stored as text
            plan.messages.append((topic, f"plain text {number}".encode()))
            expected.new += 1
            expected.missing += 1
            continue
        elif case in ("bad_type", "no_speed", "bad_key"):
            expected.errors += 1
            if case == "bad_type":  # the collection's rule refuses it
                body["speed"] = "fast"
            elif case == "no_speed":  # the mapping needs this column
                body.pop("speed")
            else:  # a node cannot be keyed by a decimal number
                body["driver_id"] = 1.5
        else:
            expected.new += 1
            originals[sink].append((topic, body))
        plan.messages.append((topic, json.dumps(body).encode()))
    return plan


class Results:
    """Reads what each connector did from ArangoDB and its dead-letter file."""

    def __init__(self, db: Any, run: str) -> None:
        self.db, self.run = db, run
        self._offsets = dict.fromkeys(SINKS, 0)
        self._failed: dict[str, set[str]] = {s: set() for s in SINKS}

    def _read_dead_letters(self, sink: str) -> int:
        """Messages (not lines: a graph message can fail as several rows) refused so far."""
        path = DEAD_LETTERS / sink / "dead_letter.jsonl"
        if path.exists():
            with path.open("rb") as lines:
                lines.seek(self._offsets[sink])
                for line in lines:
                    if not line.endswith(b"\n"):
                        break  # still being written
                    self._offsets[sink] += len(line)
                    entry = json.loads(line)
                    payload = entry["payload"]
                    topic = payload.get("topic") or entry["raw"].get("topic")
                    if topic.split("/")[1] == self.run:
                        self._failed[sink].add(entry["source_id"])
        return len(self._failed[sink])

    def read(self) -> dict[str, Counts]:
        counts = {}
        for sink, query in (("documents", COUNT_DOCUMENTS), ("graph", COUNT_GRAPH)):
            [row] = list(self.db.aql.execute(query, bind_vars={"run": self.run}))
            counts[sink] = Counts(
                int(row["new"] or 0),
                int(row["overwrites"] or 0),
                int(row["missing"] or 0),
                self._read_dead_letters(sink),
            )
        return counts


class BrokerDrops:
    """The broker's own count of messages it dropped, from when this was created."""

    def __init__(self, host: str) -> None:
        self.first: int | None = None
        self.last = 0
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.on_message = self._on_message
        self.client.connect(host)
        self.client.subscribe("$SYS/broker/publish/messages/dropped")
        self.client.loop_start()

    def _on_message(self, _client: Any, _userdata: Any, message: mqtt.MQTTMessage) -> None:
        self.last = int(message.payload)
        if self.first is None:
            self.first = self.last

    @property
    def count(self) -> int:
        return self.last - (self.first or 0)


class Publisher(threading.Thread):
    """Sends the planned messages at a steady rate, with QoS 1."""

    def __init__(self, plan: Plan, rate: float, host: str) -> None:
        super().__init__(daemon=True)
        self.plan, self.rate = plan, rate
        self.sent = 0
        self.seconds = 0.0
        self.error: Exception | None = None
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.max_queued_messages_set(0)
        self.client.connect(host)
        self.client.loop_start()

    def run(self) -> None:
        try:
            start = time.monotonic()
            pending = []
            for number, (topic, body) in enumerate(self.plan.messages):
                time.sleep(max(0.0, start + number / self.rate - time.monotonic()))
                if topic.startswith(("documents/", "graph/")) and body.startswith(b"{"):
                    now = datetime.now(UTC).isoformat()
                    body = json.dumps({**json.loads(body), "ts": now}).encode()
                pending.append(self.client.publish(topic, body, qos=1))
                self.sent += 1
            for info in pending:
                info.wait_for_publish(30)
            self.seconds = time.monotonic() - start
            self.client.disconnect()
        except Exception as error:
            self.error = error


def prepare(password: str) -> Any:
    """Wait for both connectors to set up the database, and add the document rule."""
    client = ArangoClient(hosts="http://arangodb:8529")
    deadline = time.monotonic() + 60
    while True:
        try:
            db = client.db("mqtt_test", username="root", password=password)
            if db.has_collection("mqtt") and db.has_graph("fleet_test"):
                break
        except Exception:  # the database is not there yet
            if time.monotonic() > deadline:
                raise
        if time.monotonic() > deadline:
            raise SystemExit("The connectors did not start; see their logs.")
        time.sleep(0.5)
    db.collection("mqtt").configure(schema=DOCUMENT_RULE)
    return db


HEAD = (
    f"{'time':>6} {'sent':>7} {'done':>7} {'TPS':>7} | {'success':>8} {'new':>7} "
    f"{'overwr.':>8} {'missing':>8} | {'errors':>7} {'waiting':>8}"
)


def progress(seconds: float, sent: int, tps: float, c: Counts) -> str:
    return (
        f"{seconds:>5.0f}s {sent:>7} {c.processed:>7} {tps:>7.1f} | {c.success:>8} {c.new:>7} "
        f"{c.overwrites:>8} {c.missing:>8} | {c.errors:>7} {max(0, sent - c.processed):>8}"
    )


def report(plan: Plan, counts: dict[str, Counts], shape: dict[str, int], timing: str) -> bool:
    total = counts["documents"] + counts["graph"]
    wanted = plan.expected["documents"] + plan.expected["graph"]
    columns = [
        *((TITLES[s], counts[s], plan.expected[s]) for s in SINKS),
        ("Total", total, wanted),
    ]
    rows = [
        ("Messages processed", "processed"),
        ("  Successful", "success"),
        ("    New", "new"),
        ("      of which missing values", "missing"),
        ("    Overwrites", "overwrites"),
        ("  Errors (dead-letter file)", "errors"),
    ]
    print(f"\n{'RESULT':<32}" + "".join(f"{title:>20}" for title, _, _ in columns))
    print("-" * 92)
    ok = True
    for label, attribute in rows:
        line = f"{label:<32}"
        for _, got, want in columns:
            g, w = getattr(got, attribute), getattr(want, attribute)
            ok &= g == w
            line += f"{g if g == w else f'{g} (want {w})':>20}"
        print(line)
    print("\nMessages sent, by case:")
    for case, count in sorted(plan.cases.items()):
        sink, name = case.split(":")
        print(f"  {TITLES[sink]:<18} {name:<10} {count:>7}")
    print("\nGraph: " + ", ".join(f"{count} {what}" for what, count in shape.items()))
    readings = plan.expected["graph"].new
    ok &= shape["Reading nodes"] == shape["REPORTED edges"] == readings
    ok &= shape["Readings without their truck"] == 0
    ok &= shape["Truck nodes"] == shape["BASED_AT edges"]
    print(timing)
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(prog="test_msg.sh", description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=float, default=5, help="messages per second (default 5)")
    parser.add_argument("--duration", type=float, default=60, help="seconds to send (default 60)")
    parser.add_argument("--interval", type=float, default=5, help="seconds between report lines")
    parser.add_argument("--seed", type=int, default=None, help="repeat an earlier run's messages")
    args = parser.parse_args()
    if args.rate <= 0 or args.duration <= 0 or args.interval <= 0:
        parser.error("--rate, --duration and --interval must be positive")
    total = max(1, round(args.rate * args.duration))
    seed = args.seed if args.seed is not None else random.randrange(10**6)
    run = f"run-{uuid.uuid4().hex[:8]}"
    plan = make_plan(run, total, random.Random(seed))

    db = prepare("test-password")
    results = Results(db, run)
    print(f"{run}: {total} messages at {args.rate:g}/s, split between both sinks (seed {seed})")
    print("95% normal, 4% edge cases, 1% errors\n")
    print(HEAD)
    drops = BrokerDrops("mqtt")
    publisher = Publisher(plan, args.rate, "mqtt")
    start = last_time = last_change = time.monotonic()
    last_done = seen = 0
    publisher.start()
    while True:
        time.sleep(0.25)
        if publisher.error is not None:
            raise SystemExit(f"Publishing failed: {publisher.error}")
        counts = results.read()
        now = time.monotonic()
        both = counts["documents"] + counts["graph"]
        finished = both.processed >= total and not publisher.is_alive()
        if both.processed != seen:
            seen, last_change = both.processed, now
        if now - last_time >= args.interval or finished:
            tps = (both.processed - last_done) / (now - last_time)
            print(progress(now - start, publisher.sent, tps, both))
            last_time, last_done = now, both.processed
        if finished:
            break
        if not publisher.is_alive() and now - last_change > 20:
            print("No progress for 20 seconds; giving up on the rest.")
            break
    elapsed = time.monotonic() - start
    time.sleep(1)  # anything that should not be there has a chance to turn up
    counts = results.read()
    [shape] = list(db.aql.execute(GRAPH_SHAPE, bind_vars={"run": run}))
    timing = (
        f"Sent in {publisher.seconds:.1f}s; all processed after {elapsed:.1f}s. Average TPS: "
        f"{(counts['documents'] + counts['graph']).processed / elapsed:.1f}"
    )
    ok = report(plan, counts, shape, timing)
    print(f"Dropped by the broker: {drops.count}")
    if ok:
        print("\nPASS: every message ended up as expected")
        return 0
    print("\nFAIL: see (want ...) above")
    if drops.count:
        print(
            f"{drops.count} messages dropped because of a queue overrun: --rate is more than a\n"
            "connector can save, so the broker's queue for it (1,000 messages) filled up.\n"
            "Here, use a lower --rate. In production, run more connectors and split the topics\n"
            "between them. What the connectors reported: dev/test_msg.sh logs"
        )
    return 1


if __name__ == "__main__":
    sys.exit(main())
