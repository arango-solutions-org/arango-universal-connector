"""MqttAdapter: ordering, acknowledging only after saving, reconnects, failures."""

from __future__ import annotations

import ast
import json
import logging
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from arango_connector.envelope import Envelope
from arango_connector.sources.mqtt.client import MqttError, MqttMessage
from arango_connector_standalone.pipeline import Pipeline
from arango_connector_standalone.sinks.base import Sink
from arango_connector_standalone.sources.mqtt.adapter import MqttAdapter
from arango_connector_standalone.state.memory import InMemoryStateStore
from mqtt_fakes import FakeMqttClient, options


def msg(n: int, **changes: Any) -> MqttMessage:
    return MqttMessage(
        topic="acme/denver/truck17/telemetry", body=json.dumps({"n": n}).encode(), mid=n, **changes
    )


def make_adapter(client: FakeMqttClient, opts: Any, **changes: Any) -> MqttAdapter:
    changes = {"state": InMemoryStateStore(), "client_id": "me", **changes}
    return MqttAdapter(client, opts, **changes)


def numbers(envelopes: list[Envelope[Any]]) -> list[int]:
    return [e.payload.data["n"] for e in envelopes]


def drain(adapter: MqttAdapter, emit: Callable[[Envelope[Any]], None], count: int) -> None:
    """Run the adapter on this thread until ``count`` envelopes were emitted."""
    seen = 0

    def counting(envelope: Envelope[Any]) -> None:
        nonlocal seen
        emit(envelope)
        seen += 1
        if seen == count:
            adapter.stop()

    guard = threading.Timer(5, adapter.stop)
    guard.start()
    adapter.start(counting)
    guard.cancel()
    assert seen == count


class Preloaded(FakeMqttClient):
    """Runs ``script`` as if the broker did it all while the first write was slow."""

    def __init__(self, script: Callable[[FakeMqttClient], None]) -> None:
        super().__init__()
        self.script = script

    def start(self, *callbacks: Any) -> None:
        super().start(*callbacks)
        self.script(self)


def test_saves_in_order_and_acknowledges_after_each() -> None:
    def script(c: FakeMqttClient) -> None:
        c.on_connected(1, False)
        for n in range(5):
            c.on_message(msg(n, connection=1))

    client = Preloaded(script)
    emitted: list[Envelope[Any]] = []
    acked_when_emitted: list[int] = []

    def emit(envelope: Envelope[Any]) -> None:
        acked_when_emitted.append(len(client.acked))
        emitted.append(envelope)

    drain(make_adapter(client, options()), emit, 5)
    assert numbers(emitted) == [0, 1, 2, 3, 4]
    assert acked_when_emitted == [0, 1, 2, 3, 4]
    assert [m.mid for m in client.acked] == [0, 1, 2, 3, 4]
    assert client.stops == 1


def test_a_reconnect_drops_only_what_will_be_sent_again() -> None:
    def script(c: FakeMqttClient) -> None:
        c.on_connected(1, False)
        c.on_message(msg(1, connection=1))
        c.on_message(msg(2, connection=1, qos=0))  # never sent again
        c.on_connected(2, True)
        c.on_message(msg(1, connection=2, dup=True))

    client = Preloaded(script)
    emitted: list[Envelope[Any]] = []
    drain(make_adapter(client, options()), emitted.append, 2)
    assert numbers(emitted) == [2, 1]
    assert client.acked[-1].connection == 2


def test_a_lost_session_keeps_queued_messages() -> None:
    def script(c: FakeMqttClient) -> None:
        c.on_connected(1, False)
        c.on_message(msg(1, connection=1))
        c.on_connected(2, False)  # the broker forgot us, and message 1

    emitted: list[Envelope[Any]] = []
    drain(make_adapter(Preloaded(script), options()), emitted.append, 1)
    assert numbers(emitted) == [1]


def test_qos_0_is_dropped_when_full_but_qos_1_is_not(caplog: pytest.LogCaptureFixture) -> None:
    def script(c: FakeMqttClient) -> None:
        for n in range(4):
            c.on_message(msg(n, qos=0))
        c.on_message(msg(9))

    emitted: list[Envelope[Any]] = []
    drain(make_adapter(Preloaded(script), options(), queue_limit=2), emitted.append, 3)
    assert numbers(emitted) == [0, 1, 9]
    assert (
        'mqtt_messages_dropped by=connector count=2 total=2 cause="queue overrun: QoS 0'
        in caplog.text
    )


def test_failure_stops_the_adapter_with_its_reason() -> None:
    client = Preloaded(lambda c: c.fail("not authorized"))
    with pytest.raises(MqttError, match="not authorized"):
        make_adapter(client, options()).start(lambda e: None)
    assert client.stops == 1


def test_a_message_that_cannot_be_converted_is_skipped(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from arango_connector_standalone.sources.mqtt import adapter as module

    real = module.normalize

    def flaky(message: MqttMessage, opts: Any) -> Any:
        if message.mid == 1:
            raise RuntimeError("boom")
        return real(message, opts)

    monkeypatch.setattr(module, "normalize", flaky)
    client = Preloaded(lambda c: [c.on_message(msg(n)) for n in (1, 2)])  # type: ignore[arg-type,return-value]
    emitted: list[Envelope[Any]] = []
    drain(make_adapter(client, options()), emitted.append, 1)
    assert numbers(emitted) == [2]
    assert [m.mid for m in client.acked] == [1, 2]
    assert "mqtt_message_failed" in caplog.text


def test_stop_before_start_and_twice() -> None:
    client = FakeMqttClient()
    adapter = make_adapter(client, options())
    adapter.stop()
    adapter.stop()
    adapter.start(lambda e: None)
    assert not client.started


# -- reporting what was lost -------------------------------------------------------


def reports(
    caplog: pytest.LogCaptureFixture, state: Any, script: Callable[[FakeMqttClient], None]
) -> str:
    """The warnings of one run in which ``script`` happens and one message is saved."""

    def then_a_message(c: FakeMqttClient) -> None:
        script(c)
        c.on_message(msg(1, connection=1))

    caplog.clear()
    adapter = make_adapter(Preloaded(then_a_message), options(), state=state, report_seconds=0)
    drain(adapter, lambda e: None, 1)
    return "\n".join(r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING)


def connected(session: bool, total: int | None = None) -> Callable[[FakeMqttClient], None]:
    def script(c: FakeMqttClient) -> None:
        c.on_connected(1, session)
        if total is not None:
            c.on_broker_drops(total)

    return script


def test_messages_the_broker_dropped(caplog: pytest.LogCaptureFixture) -> None:
    state = InMemoryStateStore()
    # The first time, the total may be from before the connector existed.
    assert reports(caplog, state, connected(False, 24)) == ""
    assert reports(caplog, state, connected(True, 24)) == ""
    away = reports(caplog, state, connected(True, 224))
    assert "mqtt_messages_dropped by=broker count=200 total=224 cause=" in away
    assert "while this connector was disconnected" in away and "raise the broker's queue" in away
    # The broker restarted, so it counts from zero.
    assert "by=broker count=5 total=5 " in reports(caplog, state, connected(True, 5))
    assert reports(caplog, state, connected(True, 0)) == ""


def test_messages_the_broker_dropped_while_connected(caplog: pytest.LogCaptureFixture) -> None:
    def falling_behind(c: FakeMqttClient) -> None:
        connected(True, 24)(c)
        c.on_broker_drops(30)

    state = InMemoryStateStore()
    reports(caplog, state, connected(False, 24))
    log = reports(caplog, state, falling_behind)
    assert "by=broker count=6 total=30 " in log
    assert "faster than a client can save" in log and "split the topics" in log


def test_a_session_the_broker_gave_up(caplog: pytest.LogCaptureFixture) -> None:
    state = InMemoryStateStore()
    assert reports(caplog, state, connected(False, 0)) == ""  # the first start ever
    assert "mqtt_session_lost" in reports(caplog, state, connected(False, 0))
    assert reports(caplog, state, connected(True, 0)) == ""


def test_a_session_is_remembered_without_a_drop_count(caplog: pytest.LogCaptureFixture) -> None:
    state = InMemoryStateStore()
    reports(caplog, state, connected(False))
    assert "mqtt_session_lost" in reports(caplog, state, connected(False))


def test_says_so_when_the_broker_shares_no_drop_count(caplog: pytest.LogCaptureFixture) -> None:
    def refused(c: FakeMqttClient) -> None:
        c.on_connected(1, False)
        c.on_broker_drops(None)

    log = reports(caplog, InMemoryStateStore(), refused)
    assert log.count("mqtt_drop_reports_unavailable") == 1


def test_state_that_cannot_be_saved_never_stops_messages(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Broken(InMemoryStateStore):
        def put(self, *_: Any) -> None:
            raise ConnectionError("arango is down")

    assert "mqtt_state_not_saved" in reports(caplog, Broken(), connected(False, 3))


class DownSink(Sink):
    def setup(self) -> None: ...

    def write(self, envelopes: list[Envelope[Any]]) -> None:
        raise ConnectionError("arango is down")

    def close(self) -> None: ...


@pytest.fixture
def quiet() -> Iterator[None]:
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


def test_a_failed_write_is_dead_lettered_then_acknowledged(tmp_path: Path, quiet: None) -> None:
    client = Preloaded(lambda c: c.on_message(msg(7)))
    adapter = make_adapter(client, options())
    dead_letter = tmp_path / "dead.jsonl"
    pipeline = Pipeline(adapter, DownSink(), dead_letter_path=dead_letter)
    ack = client.ack

    def ack_then_stop(message: MqttMessage) -> None:
        assert dead_letter.exists()  # saved before it is acknowledged
        ack(message)
        adapter.stop()

    client.ack = ack_then_stop  # type: ignore[method-assign]
    pipeline.run()
    [line] = dead_letter.read_text().splitlines()
    assert json.loads(line)["payload"]["data"] == {"n": 7}
    assert len(client.acked) == 1


def test_only_the_client_imports_paho() -> None:
    packages = Path(__file__).resolve().parents[1] / "packages"
    importers = {
        path.name
        for path in packages.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if (isinstance(node, ast.ImportFrom) and (node.module or "").startswith("paho"))
        or (isinstance(node, ast.Import) and any(a.name.startswith("paho") for a in node.names))
    }
    assert importers == {"client.py"}
