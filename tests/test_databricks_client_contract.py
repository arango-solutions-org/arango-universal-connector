"""The DeltaTableClient contract, as a suite any backend can run.

Each backend supplies a ``Backend`` in the ``backend`` fixture: a client factory over a
table history it has prepared and the names of its tables.

- ``local``: delta-rs tables under a temporary directory (see ``_local_backend``).
- ``sql``: a real Databricks SQL warehouse, skipped unless ``DATABRICKS_HOST``,
  ``DATABRICKS_HTTP_PATH`` and ``DATABRICKS_TOKEN`` are set. It creates a throwaway schema
  ``auc_contract_<random>`` in ``DATABRICKS_TEST_CATALOG`` (default ``main``) and drops it
  afterwards (see ``databricks_sql_backend``)::

      DATABRICKS_HOST=... DATABRICKS_HTTP_PATH=... DATABRICKS_TOKEN=... \
        uv run pytest tests/test_databricks_client_contract.py -k sql -rs
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from arango_connector.sources.databricks.client import (
    ChangeFeedUnavailable,
    DeltaTableClient,
    DeltaTableNotFound,
)
from arango_connector.sources.databricks.config import TableSpec, parse_table_spec
from arango_connector.sources.databricks.local_delta import LocalDeltaClient
from delta_tables import SEED, SPECS, append, delete, update

LOCAL_MISSING = parse_table_spec("main.retail.missing:id")
# The operations the sql backend's history of orders must show, versions 0 to 3.
EXPECTED_HISTORY = ("CREATE TABLE AS SELECT", "UPDATE", "DELETE", "WRITE")
# Operations workspace maintenance may add to the history. Names from Delta's
# DeltaOperations.scala (OPTIMIZE_OPERATION_NAME, VacuumStart/VacuumEnd OPERATION_NAME);
# auto compaction commits as OPTIMIZE (hooks/AutoCompact.scala). Predictive optimization
# runs OPTIMIZE, VACUUM and ANALYZE (Databricks "Predictive optimization" docs); ANALYZE
# is left out until a live run shows it adds a version and under which name.
MAINTENANCE_OPERATIONS = frozenset({"OPTIMIZE", "VACUUM START", "VACUUM END"})
SQL_ENV = ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN")
PLAIN_TYPES = (type(None), bool, int, float, str, Decimal, datetime, date, bytes, list, dict)


@dataclass
class Backend:
    """``main.retail.orders`` with CDF and versions 0 (seed), 1 (update order 101),
    2 (delete order 102), 3 (insert order 103); ``main.retail.customers`` without CDF.
    ``missing`` names a table that does not exist."""

    make_client: Callable[[int], DeltaTableClient]
    orders: TableSpec = SPECS["main.retail.orders"]
    no_cdf: TableSpec = SPECS["main.retail.customers"]
    missing: TableSpec = LOCAL_MISSING


def _local_backend(root: Path) -> Backend:
    append(root, "main.retail.orders", SEED["main.retail.orders"])
    update(root, "main.retail.orders", "order_id = 101", {"status": "'shipped'"})
    delete(root, "main.retail.orders", "order_id = 102")
    append(root, "main.retail.orders", [{"order_id": 103, "customer_id": 2, "status": "placed"}])
    append(root, "main.retail.customers", SEED["main.retail.customers"], cdf=False)
    return Backend(lambda batch_size: LocalDeltaClient(root, batch_size=batch_size))


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, datetime):
        return f"TIMESTAMP_NTZ '{value.isoformat(sep=' ')}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(int(value))


def _ctas(name: str, columns: str, rows: list[dict[str, Any]], cdf: bool) -> str:
    """CREATE TABLE ... AS SELECT, so the seed rows are version 0 as in the local backend.
    Auto compaction, optimized writes and deletion vectors are off so no maintenance
    versions appear (UPDATE and DELETE otherwise trigger an automatic OPTIMIZE)."""
    values = ", ".join("(" + ", ".join(map(_sql_literal, r.values())) + ")" for r in rows)
    names = ", ".join(rows[0])
    return (
        f"CREATE TABLE {name} TBLPROPERTIES (delta.enableChangeDataFeed = {str(cdf).lower()}, "
        "delta.autoOptimize.autoCompact = false, delta.autoOptimize.optimizeWrite = false, "
        "delta.enableDeletionVectors = false) "
        f"AS SELECT {columns} FROM VALUES {values} AS v({names})"
    )


def _check_history(operations: list[str]) -> None:
    """``operations`` in version order must be ``EXPECTED_HISTORY``. Extra versions from
    known maintenance (``MAINTENANCE_OPERATIONS``) skip the run; anything else fails."""
    if operations == list(EXPECTED_HISTORY):
        return
    if [op for op in operations if op not in MAINTENANCE_OPERATIONS] == list(EXPECTED_HISTORY):
        pytest.skip(f"the workspace added table versions, history is {operations}")
    raise AssertionError(f"unexpected history {operations}, wanted {list(EXPECTED_HISTORY)}")


def _closing(backend: Backend, stack: ExitStack) -> Backend:
    """``backend`` whose clients are closed when ``stack`` exits."""

    def make_client(batch_size: int) -> DeltaTableClient:
        client = backend.make_client(batch_size)
        stack.callback(client.close)
        return client

    return replace(backend, make_client=make_client)


@pytest.fixture(scope="module")
def databricks_sql_backend() -> Iterator[Backend]:
    from databricks import sql

    from arango_connector.sources.databricks.databricks_sql import DatabricksSqlClient

    host, http_path, token = (os.environ[v] for v in SQL_ENV)
    catalog = os.environ.get("DATABRICKS_TEST_CATALOG", "main")
    schema = f"{catalog}.auc_contract_{uuid.uuid4().hex[:8]}"
    orders, customers = f"{schema}.orders", f"{schema}.customers"
    statements = [
        f"CREATE SCHEMA {schema}",
        _ctas(
            orders,
            "CAST(order_id AS BIGINT) AS order_id, CAST(customer_id AS BIGINT) AS customer_id, "
            "CAST(status AS STRING) AS status, CAST(ordered_at AS TIMESTAMP_NTZ) AS ordered_at",
            SEED["main.retail.orders"],
            cdf=True,
        ),
        f"UPDATE {orders} SET status = 'shipped' WHERE order_id = 101",
        f"DELETE FROM {orders} WHERE order_id = 102",
        f"INSERT INTO {orders} (order_id, customer_id, status) VALUES (103, 2, 'placed')",
        _ctas(
            customers,
            "CAST(customer_id AS BIGINT) AS customer_id, CAST(name AS STRING) AS name, "
            "CAST(email AS STRING) AS email",
            SEED["main.retail.customers"],
            cdf=False,
        ),
    ]

    def run(*queries: str) -> None:
        with (
            sql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn,
            conn.cursor() as cursor,
        ):
            for query in queries:
                cursor.execute(query)

    def history(table: str) -> list[str]:
        with (
            sql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn,
            conn.cursor() as cursor,
        ):
            cursor.execute(f"DESCRIBE HISTORY {table}")
            rows = sorted(cursor.fetchall(), key=lambda r: r["version"])
        return [str(r["operation"]) for r in rows]

    try:
        run(*statements)
        _check_history(history(orders))
        yield Backend(
            lambda batch_size: DatabricksSqlClient.connect(
                host, http_path, token, batch_size=batch_size
            ),
            orders=parse_table_spec(f"{orders}:order_id"),
            no_cdf=parse_table_spec(f"{customers}:customer_id"),
            missing=parse_table_spec(f"{schema}.missing:id"),
        )
    finally:
        run(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.fixture(
    params=[
        "local",
        pytest.param(
            "sql",
            marks=pytest.mark.skipif(
                not all(os.environ.get(v) for v in SQL_ENV),
                reason="Databricks SQL contract run needs " + ", ".join(SQL_ENV),
            ),
        ),
    ]
)
def backend(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Backend]:
    if request.param == "sql":
        prepared: Backend = request.getfixturevalue("databricks_sql_backend")
    else:
        prepared = _local_backend(tmp_path)
    with ExitStack() as stack:
        yield _closing(prepared, stack)


def flat(batches: Any) -> list[Any]:
    return [item for batch in batches for item in batch]


def test_describe(backend: Backend) -> None:
    client = backend.make_client(1000)
    info = client.describe(backend.orders)
    assert info.version == 3
    assert info.timestamp.tzinfo is not None and info.timestamp.utcoffset() == UTC.utcoffset(None)
    assert abs((datetime.now(UTC) - info.timestamp).total_seconds()) < 600
    assert info.columns == ("order_id", "customer_id", "status", "ordered_at")
    assert info.change_feed_enabled is True
    assert client.describe(backend.no_cdf).change_feed_enabled is False


def test_read_snapshot_at_an_older_version(backend: Backend) -> None:
    client = backend.make_client(1000)
    rows = flat(client.read_snapshot(backend.orders, 0))
    assert sorted(rows, key=lambda r: r["order_id"]) == SEED["main.retail.orders"]
    latest = {r["order_id"]: r for r in flat(client.read_snapshot(backend.orders, 3))}
    assert set(latest) == {100, 101, 103}
    assert latest[101]["status"] == "shipped"
    assert all(isinstance(v, PLAIN_TYPES) for r in rows for v in r.values())


def test_read_changes(backend: Backend) -> None:
    client = backend.make_client(1000)
    changes = flat(client.read_changes(backend.orders, 1, 3))
    assert [c.commit_version for c in changes] == sorted(c.commit_version for c in changes)
    by_type = {(c.change_type, c.row["order_id"], c.commit_version) for c in changes}
    assert by_type == {
        ("update_preimage", 101, 1),
        ("update_postimage", 101, 1),
        ("delete", 102, 2),
        ("insert", 103, 3),
    }
    for change in changes:
        assert set(change.row) == {"order_id", "customer_id", "status", "ordered_at"}
        assert change.commit_timestamp.utcoffset() == UTC.utcoffset(None)
        assert all(isinstance(v, PLAIN_TYPES) for v in change.row.values())
    post = next(c for c in changes if c.change_type == "update_postimage")
    assert post.row["status"] == "shipped"


def test_batches_respect_the_batch_size(backend: Backend) -> None:
    client = backend.make_client(2)
    assert [len(b) for b in client.read_snapshot(backend.orders, 0)] == [2, 1]
    assert [len(b) for b in client.read_changes(backend.orders, 0, 3)] == [2, 2, 2, 1]


def test_table_without_change_feed(backend: Backend) -> None:
    with pytest.raises(ChangeFeedUnavailable):
        flat(backend.make_client(1000).read_changes(backend.no_cdf, 0, 0))


def test_missing_table(backend: Backend) -> None:
    client = backend.make_client(1000)
    with pytest.raises(DeltaTableNotFound):
        client.describe(backend.missing)
    with pytest.raises(DeltaTableNotFound):
        flat(client.read_snapshot(backend.missing, 0))


@pytest.mark.parametrize(("start", "end"), [(4, 4), (10, 12)])
def test_range_outside_history(backend: Backend, start: int, end: int) -> None:
    with pytest.raises(ChangeFeedUnavailable):
        flat(backend.make_client(1000).read_changes(backend.orders, start, end))


def test_history_check_accepts_exactly_the_expected_operations() -> None:
    _check_history(list(EXPECTED_HISTORY))


@pytest.mark.parametrize("extra", ["OPTIMIZE", "VACUUM START", "VACUUM END"])
def test_history_check_skips_when_the_workspace_added_versions(extra: str) -> None:
    ops = ["CREATE TABLE AS SELECT", "UPDATE", extra, "DELETE", "WRITE"]
    with pytest.raises(pytest.skip.Exception, match=extra):
        _check_history(ops)


@pytest.mark.parametrize(
    "ops",
    [
        ["CREATE TABLE AS SELECT", "UPDATE", "WRITE"],
        ["WRITE"] * 4,
        ["CREATE TABLE AS SELECT", "UPDATE", "MERGE", "DELETE", "WRITE"],
        ["CREATE TABLE AS SELECT", "UPDATE", "DELETE", "WRITE", "UPDATE"],
    ],
)
def test_history_check_fails_on_an_unexpected_history(ops: list[str]) -> None:
    try:
        _check_history(ops)
    except AssertionError:
        return
    except pytest.skip.Exception:
        pytest.fail("skipped instead of failing")
    pytest.fail("accepted an unexpected history")


def test_clients_are_closed_even_when_the_test_fails() -> None:
    class Client:
        closed = False

        def close(self) -> None:
            self.closed = True

    made: list[Client] = []

    def make(batch_size: int) -> Any:
        made.append(Client())
        return made[-1]

    with pytest.raises(RuntimeError), ExitStack() as stack:
        backend = _closing(Backend(make), stack)
        backend.make_client(1)
        backend.make_client(2)
        raise RuntimeError("test failed")
    assert [c.closed for c in made] == [True, True]
