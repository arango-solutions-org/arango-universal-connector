"""End to end on a real broker and a real ArangoDB: ``make mqtt-test-integration``.

Needs MQTT_TEST_BROKER (``host:port`` of the dev/mqtt broker) and, for some tests,
MQTT_TEST_CONTAINER (its container, to restart it and read its CA certificate).
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from arango import ArangoClient
from paho.mqtt import client as mqtt

from arango_connector.config import load_settings
from arango_connector.sources.mqtt.client import MqttError
from arango_connector_standalone.config import CoreSettings
from arango_connector_standalone.pipeline import Pipeline
from arango_connector_standalone.registry import build_sink, build_source, build_state_store
from mqtt_fakes import FLEET_TABLES

if TYPE_CHECKING:
    from conftest import ArangoConn

BROKER = os.environ.get("MQTT_TEST_BROKER", "")
CONTAINER = os.environ.get("MQTT_TEST_CONTAINER", "")
TLS_PORT = os.environ.get("MQTT_TEST_TLS_PORT", "8883")
RUNTIME = os.environ.get("CONTAINER") or "docker"
HOST, _, PORT = BROKER.partition(":")
FLEET = Path(__file__).resolve().parents[1] / "examples/graph/fleet.yaml"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not BROKER, reason="MQTT_TEST_BROKER not set"),
]
needs_container = pytest.mark.skipif(not CONTAINER, reason="MQTT_TEST_CONTAINER not set")


def wait_for(check: Callable[[], bool], what: str, seconds: float = 20) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)


class Proxy:
    """A TCP relay whose connections a test can cut, standing in for a network failure."""

    def __init__(self, host: str, port: int) -> None:
        self.target = (host, port)
        self.up = True
        self.sockets: list[socket.socket] = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            if not self.up:
                near.close()
                continue
            far = socket.create_connection(self.target)
            self.sockets += [near, far]
            for a, b in ((near, far), (far, near)):
                threading.Thread(target=self._relay, args=(a, b), daemon=True).start()

    @staticmethod
    def _relay(source: socket.socket, sink: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while data := source.recv(65536):
                sink.sendall(data)
        for s in (source, sink):
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)

    def cut(self) -> None:
        sockets, self.sockets = self.sockets, []
        for s in sockets:
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        self.listener.close()
        self.cut()


@pytest.fixture
def proxy() -> Iterator[Callable[[str, int], Proxy]]:
    made: list[Proxy] = []

    def make(host: str, port: int) -> Proxy:
        made.append(Proxy(host, port))
        return made[-1]

    yield make
    for p in made:
        p.close()


class Harness:
    """One connector configuration on its own topic, client id and database."""

    def __init__(self, conn: ArangoConn, tmp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.conn, self.tmp, self.monkeypatch = conn, tmp, monkeypatch
        self.run = uuid.uuid4().hex[:8]
        self.dead_letter = tmp / "dead.jsonl"
        monkeypatch.chdir(tmp)  # no stray .env
        for name in list(os.environ):
            if name.startswith("MQTT_") and not name.startswith("MQTT_TEST_"):
                monkeypatch.delenv(name)
        self.env(
            SOURCE="mqtt",
            SINK="arango",
            ARANGO_HOSTS=conn.hosts,
            ARANGO_USERNAME=conn.username,
            ARANGO_PASSWORD=conn.password,
            ARANGO_DB=conn.db_name,
            ARANGO_COLLECTION="mqtt",
            RETENTION_DAYS="0",
            DEAD_LETTER_PATH=str(self.dead_letter),
            GRAPH_MAPPING_FILE=str(FLEET),
            MQTT_HOST=HOST,
            MQTT_PORT=PORT,
            MQTT_BROKER_NAME="test",
            MQTT_CLIENT_ID=f"test-{self.run}",
            MQTT_TOPICS=f"{self.run}/+/+/telemetry",
            MQTT_SESSION_EXPIRY="5m",
            MQTT_TABLES=FLEET_TABLES,
            MQTT_KEY_FIELDS="n",
        )

    def env(self, **values: str) -> None:
        for name, value in values.items():
            self.monkeypatch.setenv(name, value)

    def broker_drops(self) -> int:
        """How many messages the broker says it has dropped, for all its clients."""
        counts: list[int] = []
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        client.on_message = lambda _c, _u, message: counts.append(int(message.payload))
        client.connect(HOST, int(PORT))
        client.subscribe("$SYS/broker/publish/messages/dropped")
        client.loop_start()
        wait_for(lambda: bool(counts), "the broker's count")
        client.disconnect()
        client.loop_stop()
        return counts[-1]

    def end_session(self) -> None:
        """Have the broker forget this test's connector, and stop queueing for it."""
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id=f"test-{self.run}", protocol=mqtt.MQTTv5
        )
        client.connect(HOST, int(PORT), clean_start=True)
        client.loop_start()
        wait_for(client.is_connected, "a clean session")
        client.disconnect()
        client.loop_stop()

    def graph(self) -> None:
        # The company level is this run's own, so runs never see each other's messages.
        self.env(SINK="arango_graph", MQTT_TOPICS="{company}/{depot}/{truck}/telemetry")

    def pipeline(self) -> Pipeline:
        settings = load_settings(CoreSettings)
        state = build_state_store(settings)
        return Pipeline(
            build_source(settings, state),
            build_sink(settings),
            dead_letter_path=settings.dead_letter_path,
            retention=settings.retention_policy(),
            state=state,
        )

    @contextlib.contextmanager
    def running(self) -> Iterator[Pipeline]:
        """The connector on a thread, subscribed; stopped cleanly on the way out."""
        pipeline = self.pipeline()
        errors: list[BaseException] = []

        def run() -> None:
            try:
                pipeline.run()
            except BaseException as error:
                errors.append(error)

        thread = threading.Thread(target=run)
        thread.start()
        client = pipeline.source._client  # type: ignore[attr-defined]
        try:
            wait_for(lambda: client._ready or bool(errors), "the subscription")
            yield pipeline
        finally:
            pipeline.source.stop()
            thread.join(15)
            pipeline.shutdown()
        assert not thread.is_alive()
        if errors:
            raise errors[0]

    @contextlib.contextmanager
    def process(self) -> Iterator[subprocess.Popen[str]]:
        """The connector as its own process, as in Docker."""
        log = self.tmp / f"connector-{time.monotonic_ns()}.log"
        with log.open("w") as out:
            proc = subprocess.Popen(
                [sys.executable, "-m", "arango_connector_standalone.main"], stdout=out, text=True
            )
        try:
            wait_for(lambda: "mqtt_subscribed" in log.read_text(), "the connector process")
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(10)

    def publish(
        self, *bodies: Any, truck: str = "truck17", retain: bool = False, qos: int = 1
    ) -> None:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        client.max_queued_messages_set(0)
        client.connect(HOST, int(PORT))
        client.loop_start()
        topic = f"{self.run}/denver/{truck}/telemetry"
        sent = [
            client.publish(
                topic, b if isinstance(b, bytes) else json.dumps(b), qos=qos, retain=retain
            )
            for b in bodies
        ]
        for info in sent:
            info.wait_for_publish(15)
        client.disconnect()
        client.loop_stop()

    def docs(self, collection: str = "mqtt") -> list[dict[str, Any]]:
        client = ArangoClient(hosts=self.conn.hosts)
        db = client.db(self.conn.db_name, username=self.conn.username, password=self.conn.password)
        return list(db.collection(collection).all()) if db.has_collection(collection) else []

    def numbers(self) -> list[int]:
        return sorted(d["payload"]["data"]["n"] for d in self.docs())

    def wait_for_numbers(self, expected: list[int]) -> None:
        try:
            wait_for(lambda: self.numbers() == expected, "documents")
        except AssertionError:
            assert self.numbers() == expected

    def dead_letters(self) -> list[dict[str, Any]]:
        if not self.dead_letter.exists():
            return []
        return [json.loads(line) for line in self.dead_letter.read_text().splitlines()]


@pytest.fixture
def harness(
    arango_conn: ArangoConn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Harness]:
    harness = Harness(arango_conn, tmp_path, monkeypatch)
    yield harness
    harness.end_session()


def ns(*numbers: int) -> list[dict[str, int]]:
    return [{"n": n} for n in numbers]


# -- storing ---------------------------------------------------------------------


@pytest.mark.parametrize(("protocol", "qos"), [("5", "1"), ("5", "0"), ("3.1.1", "1")])
def test_documents(harness: Harness, protocol: str, qos: str) -> None:
    harness.env(MQTT_PROTOCOL=protocol, MQTT_QOS=qos)
    with harness.running():
        harness.publish(*ns(1, 2), b"plain text")
        wait_for(lambda: len(harness.docs()) == 3, "documents")
    assert sorted(str(d["payload"]["text"]) for d in harness.docs()) == [
        "None", "None", "plain text"
    ]  # fmt: skip
    assert {d["raw"]["qos"] for d in harness.docs()} == {int(qos)}


def test_a_repeated_message_overwrites_with_datafield_keys(harness: Harness) -> None:
    harness.env(MQTT_KEY_TYPE="datafield")
    with harness.running():
        harness.publish({"n": 1, "v": "old"}, {"n": 1, "v": "new"}, {"n": 2})
        harness.wait_for_numbers([1, 2])
    assert [d["payload"]["data"].get("v") for d in harness.docs() if d["source_id"]].count(
        "new"
    ) == 1


def test_the_fleet_graph(harness: Harness) -> None:
    harness.graph()
    harness.env(MQTT_TIME_FIELD="ts", MQTT_KEY_TYPE="datafield", MQTT_KEY_FIELDS="ts")
    first = {"driver_id": "D42", "speed": 88, "ts": "2026-12-28T09:00:00Z"}
    second = {"driver_id": "D77", "speed": 64, "ts": "2026-12-28T13:00:00Z"}
    with harness.running():
        harness.publish(first, second, second, {"driver_id": "D42", "ts": "x"})
        wait_for(lambda: len(harness.dead_letters()) == 1, "the bad message")

    truck = f"Truck/{harness.run}:truck17"
    company = {d["_id"] for d in harness.docs("Truck")}
    assert company == {truck}
    counts = {
        c: len(harness.docs(c))
        for c in ("Depot", "Driver", "Reading", "BASED_AT", "DRIVEN_BY", "REPORTED")
    }
    assert counts == {
        "Depot": 1, "Driver": 2, "Reading": 2, "BASED_AT": 1, "DRIVEN_BY": 1, "REPORTED": 2
    }  # fmt: skip
    history = sorted((e["at"], e["_to"]) for e in harness.docs("DRIVEN_BY_HISTORY"))
    assert history == [
        ("2026-12-28T09:00:00.000000Z", "Driver/D42"),
        ("2026-12-28T13:00:00.000000Z", "Driver/D77"),
    ]
    # The bad message had no speed: only its reading was refused.
    [dead] = harness.dead_letters()
    assert dead["payload"]["table"] == "fleet.mqtt.readings"


# -- nothing is lost -------------------------------------------------------------


def test_messages_sent_while_the_connector_is_down(harness: Harness) -> None:
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])
    harness.publish(*ns(2, 3))
    with harness.running():
        # uuid7 keys would show a message delivered twice as an extra document.
        harness.wait_for_numbers([1, 2, 3])


def test_a_killed_connector_loses_nothing(harness: Harness) -> None:
    harness.env(MQTT_KEY_TYPE="datafield")
    everything = list(range(600))
    with harness.process() as proc:
        publisher = threading.Thread(target=harness.publish, args=ns(*everything))
        publisher.start()
        wait_for(lambda: len(harness.docs()) >= 50, "some documents")
        proc.send_signal(signal.SIGKILL)
        proc.wait(10)
        publisher.join(20)
    saved = len(harness.docs())
    assert 0 < saved < 600, "the kill was meant to land mid-stream"
    with harness.process():
        harness.wait_for_numbers(everything)


def test_sigterm_stops_cleanly_and_repeats_nothing(harness: Harness) -> None:
    everything = list(range(400))
    with harness.process() as proc:
        publisher = threading.Thread(target=harness.publish, args=ns(*everything))
        publisher.start()
        wait_for(lambda: len(harness.docs()) >= 50, "some documents")
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(15) == 0
        publisher.join(20)
    with harness.process():
        harness.wait_for_numbers(everything)  # uuid7: a repeat would show


def test_a_dropped_connection(harness: Harness, proxy: Callable[[str, int], Proxy]) -> None:
    link = proxy(HOST, int(PORT))
    harness.env(MQTT_HOST="127.0.0.1", MQTT_PORT=str(link.port), MQTT_KEY_TYPE="datafield")
    everything = list(range(400))
    with harness.running():
        publisher = threading.Thread(target=harness.publish, args=ns(*everything))
        publisher.start()
        wait_for(lambda: len(harness.docs()) >= 50, "some documents")
        link.cut()
        publisher.join(20)
        harness.wait_for_numbers(everything)


def test_a_broker_that_is_not_up_yet(harness: Harness, proxy: Callable[[str, int], Proxy]) -> None:
    link = proxy(HOST, int(PORT))
    link.up = False
    harness.env(MQTT_HOST="127.0.0.1", MQTT_PORT=str(link.port))
    threading.Timer(1.5, lambda: setattr(link, "up", True)).start()
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])


@needs_container
def test_a_broker_restart(harness: Harness) -> None:
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])
    harness.publish(*ns(2))  # held by the broker across its restart
    subprocess.run([RUNTIME, "restart", CONTAINER], check=True, capture_output=True)

    def reachable() -> bool:
        with contextlib.suppress(OSError):
            harness.publish(*ns(3))
            return True
        return False

    wait_for(reachable, "the broker")
    with harness.running():
        harness.wait_for_numbers([1, 2, 3])


def test_an_arango_outage_goes_to_the_dead_letter_file(
    harness: Harness, proxy: Callable[[str, int], Proxy]
) -> None:
    host, _, port = harness.conn.hosts.removeprefix("http://").partition(":")
    link = proxy(host, int(port))
    harness.env(ARANGO_HOSTS=f"http://127.0.0.1:{link.port}")
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])
        link.up = False
        link.cut()
        harness.publish(*ns(2))
        wait_for(lambda: len(harness.dead_letters()) == 1, "the dead letter", 60)
        link.up = True
        harness.publish(*ns(3))
        harness.wait_for_numbers([1, 3])
    assert harness.dead_letters()[0]["payload"]["data"] == {"n": 2}


# -- nothing is lost silently ------------------------------------------------------


def test_messages_the_broker_dropped_are_reported(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    def reported() -> int:
        found = re.findall(r"dropped by=broker count=(\d+) .*cause=.queue overrun", caplog.text)
        return sum(int(n) for n in found)

    time.sleep(3)  # the broker updates its count every 2 seconds
    before = harness.broker_drops()
    with harness.running() as pipeline:
        wait_for(lambda: pipeline.source._broker_reported == before, "the count")  # type: ignore[attr-defined]
    caplog.clear()  # what earlier tests lost
    harness.publish(*ns(*range(1150)))  # the broker holds 1,000
    time.sleep(3)
    # At least ours. Other clients of this broker may have lost some too.
    dropped = harness.broker_drops() - before
    assert dropped >= 150
    with harness.running():
        wait_for(lambda: reported() == dropped, "the report")
        wait_for(lambda: len(harness.docs()) == 1000, "documents")
    assert "while this connector was disconnected" in caplog.text


def test_an_expired_session_is_reported(harness: Harness, caplog: pytest.LogCaptureFixture) -> None:
    harness.env(MQTT_SESSION_EXPIRY="1s")
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])
    time.sleep(2.5)
    harness.publish(*ns(2))
    assert "mqtt_session_lost" not in caplog.text
    with harness.running():
        harness.publish(*ns(3))
        harness.wait_for_numbers([1, 3])
    assert "mqtt_session_lost" in caplog.text


def test_a_broker_without_a_drop_count_still_works(harness: Harness) -> None:
    harness.env(MQTT_DROPPED_TOPIC="no/such/count")
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])


# -- retained messages -----------------------------------------------------------


@pytest.mark.parametrize(("protocol", "expected"), [("5", [1, 2]), ("3.1.1", [1, 1, 2])])
def test_retained_messages_across_restarts(
    harness: Harness, protocol: str, expected: list[int]
) -> None:
    harness.env(MQTT_PROTOCOL=protocol)
    harness.publish(*ns(1), retain=True)
    try:
        with harness.running():
            harness.wait_for_numbers([1])
        with harness.running():
            harness.publish(*ns(2), truck="truck18")
            harness.wait_for_numbers(expected)
    finally:
        harness.publish(b"", retain=True)


# -- being turned away -----------------------------------------------------------


def secured(harness: Harness, *, trust: bool = True, password: str = "test-password") -> None:
    harness.env(
        MQTT_HOST="localhost",
        MQTT_PORT=TLS_PORT,
        MQTT_TLS="true",
        MQTT_USERNAME="tester",
        MQTT_PASSWORD=password,
    )
    if trust:
        ca = harness.tmp / "ca.crt"
        source = f"{CONTAINER}:/mosquitto/secrets/ca.crt"
        subprocess.run([RUNTIME, "cp", source, str(ca)], check=True, capture_output=True)
        harness.env(MQTT_CA_FILE=str(ca))


@needs_container
def test_tls_and_login(harness: Harness) -> None:
    secured(harness)
    with harness.running():
        harness.publish(*ns(1))
        harness.wait_for_numbers([1])


@needs_container
@pytest.mark.parametrize("protocol", ["5", "3.1.1"])
def test_a_wrong_password_stops_the_connector(harness: Harness, protocol: str) -> None:
    secured(harness, password="wrong")
    harness.env(MQTT_PROTOCOL=protocol)
    with pytest.raises(MqttError, match="refused the connection: Not authorized"):
        harness.pipeline().run()


@needs_container
def test_an_untrusted_certificate_stops_the_connector(harness: Harness) -> None:
    secured(harness, trust=False)
    with pytest.raises(MqttError, match="certificate is not trusted"):
        harness.pipeline().run()


def test_a_second_connector_with_the_same_client_id(harness: Harness) -> None:
    with pytest.raises(MqttError, match="give each connector its own MQTT_CLIENT_ID"):  # noqa: SIM117
        with harness.running():
            with harness.running():  # takes over
                harness.publish(*ns(1))
                harness.wait_for_numbers([1])
