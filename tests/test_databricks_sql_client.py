"""DatabricksSqlClient against a fake DB-API connection: SQL sent, batching, row shape,
timestamps and error mapping. The real-warehouse run is the gated contract suite."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
from databricks.sql.exc import ServerOperationError

from arango_connector.sources.databricks import databricks_sql
from arango_connector.sources.databricks.client import (
    ChangeFeedUnavailable,
    DeltaClientError,
    DeltaTableNotFound,
    TableInfo,
)
from arango_connector.sources.databricks.config import parse_table_spec
from arango_connector.sources.databricks.databricks_sql import DatabricksSqlClient
from databricks_fakes import FakeSqlConnection

ORDERS = parse_table_spec("main.retail.orders:order_id")
NAME = "`main`.`retail`.`orders`"
COMMIT = datetime(2024, 6, 1, 12, 0)
META = ("_change_type", "_commit_version", "_commit_timestamp")
# read_changes checks the change-feed property before reading.
FEED_ON = {
    f"SHOW TBLPROPERTIES {NAME}": (("key", "value"), [("delta.enableChangeDataFeed", "true")])
}


def describe_results(flag: str = "true") -> dict[str, Any]:
    return {
        f"DESCRIBE HISTORY {NAME}": (("version", "timestamp", "operation"), [(3, COMMIT, "WRITE")]),
        f"SHOW TBLPROPERTIES {NAME}": (("key", "value"), [("delta.enableChangeDataFeed", flag)]),
        f"DESCRIBE TABLE {NAME}": (
            ("col_name", "data_type", "comment"),
            [
                ("order_id", "bigint", None),
                ("status", "string", None),
                ("", "", ""),
                ("# Partition Information", "", ""),
                ("# col_name", "data_type", "comment"),
                ("status", "string", None),
            ],
        ),
    }


def client(
    results: dict[str, Any], batch_size: int = 2
) -> tuple[DatabricksSqlClient, FakeSqlConnection]:
    connection = FakeSqlConnection(results)
    return DatabricksSqlClient(connection, batch_size=batch_size), connection


def flat(batches: Any) -> list[Any]:
    return [item for batch in batches for item in batch]


def test_describe() -> None:
    sql, connection = client(describe_results())
    assert sql.describe(ORDERS) == TableInfo(
        version=3,
        timestamp=COMMIT.replace(tzinfo=UTC),
        columns=("order_id", "status"),
        change_feed_enabled=True,
    )
    assert connection.queries == [
        f"DESCRIBE HISTORY {NAME} LIMIT 1",
        f"SHOW TBLPROPERTIES {NAME} (delta.enableChangeDataFeed)",
        f"DESCRIBE TABLE {NAME}",
    ]


@pytest.mark.parametrize(
    "flag", ["false", "Table main.retail.orders does not have property: delta.enableChangeDataFeed"]
)
def test_describe_without_change_feed(flag: str) -> None:
    sql, _ = client(describe_results(flag))
    assert sql.describe(ORDERS).change_feed_enabled is False


def test_read_snapshot_sql_and_batches() -> None:
    rows = [(i, Decimal("1.50"), COMMIT) for i in range(5)]
    sql, connection = client({"SELECT": (("order_id", "price", "ordered_at"), rows)})
    batches = list(sql.read_snapshot(ORDERS, 2))
    assert connection.queries == [f"SELECT * FROM {NAME} VERSION AS OF 2"]
    assert [len(b) for b in batches] == [2, 2, 1]
    assert set(connection.fetch_sizes) == {2}
    # Values pass through untouched: the connector already yields plain Python values.
    assert batches[0][1] == {"order_id": 1, "price": Decimal("1.50"), "ordered_at": COMMIT}
    assert connection.cursors_closed == 1


def test_read_changes_sql_metadata_and_timestamps() -> None:
    plus_two = timezone(timedelta(hours=2))
    rows = [
        (101, "placed", "update_preimage", 1, COMMIT),
        (101, "shipped", "update_postimage", 1, COMMIT),
        (103, "placed", "insert", 3, datetime(2024, 6, 1, 14, 0, tzinfo=plus_two)),
    ]
    sql, connection = client({**FEED_ON, "SELECT": (("order_id", "status", *META), rows)})
    changes = flat(sql.read_changes(ORDERS, 1, 3))
    assert connection.queries[1:] == [
        "SELECT * FROM table_changes('main.retail.orders', 1, 3) ORDER BY _commit_version"
    ]
    assert [(c.change_type, c.commit_version, c.row) for c in changes] == [
        ("update_preimage", 1, {"order_id": 101, "status": "placed"}),
        ("update_postimage", 1, {"order_id": 101, "status": "shipped"}),
        ("insert", 3, {"order_id": 103, "status": "placed"}),
    ]
    assert changes[0].commit_timestamp == COMMIT.replace(tzinfo=UTC)
    assert changes[2].commit_timestamp == datetime(2024, 6, 1, 12, 0, tzinfo=UTC)
    assert all(c.commit_timestamp.tzinfo is UTC for c in changes)


def test_read_changes_batches() -> None:
    rows = [(i, "insert", i, COMMIT) for i in range(3)]
    sql, _ = client({**FEED_ON, "SELECT": (("order_id", *META), rows)}, batch_size=2)
    assert [len(b) for b in sql.read_changes(ORDERS, 0, 2)] == [2, 1]


def server_error(error_class: str) -> ServerOperationError:
    return ServerOperationError(f"[{error_class}] something went wrong. SQLSTATE: 42P01")


@pytest.mark.parametrize("error_class", ["TABLE_OR_VIEW_NOT_FOUND", "DELTA_TABLE_NOT_FOUND"])
def test_missing_table(error_class: str) -> None:
    sql, _ = client({"": server_error(error_class)})
    with pytest.raises(DeltaTableNotFound):
        sql.describe(ORDERS)
    with pytest.raises(DeltaTableNotFound):
        flat(sql.read_snapshot(ORDERS, 0))
    with pytest.raises(DeltaTableNotFound):
        flat(sql.read_changes(ORDERS, 0, 1))


@pytest.mark.parametrize("error_class", databricks_sql._FEED_UNAVAILABLE)
def test_change_feed_unavailable(error_class: str) -> None:
    sql, _ = client({**FEED_ON, "SELECT": server_error(error_class)})
    with pytest.raises(ChangeFeedUnavailable):
        flat(sql.read_changes(ORDERS, 4, 4))
    # Only change reads fall back to a snapshot; a snapshot error stays a plain error.
    with pytest.raises(DeltaClientError) as caught:
        flat(sql.read_snapshot(ORDERS, 9))
    assert not isinstance(caught.value, ChangeFeedUnavailable)


def test_other_server_errors_are_client_errors() -> None:
    sql, _ = client({"": server_error("PERMISSION_DENIED")})
    with pytest.raises(
        DeltaClientError, match=r"main\.retail\.orders: \[PERMISSION_DENIED\]"
    ) as caught:
        flat(sql.read_changes(ORDERS, 0, 1))
    assert type(caught.value) is DeltaClientError


def test_errors_while_fetching_are_mapped() -> None:
    sql, connection = client({"SELECT": (("order_id", *META), [(1, "insert", 0, COMMIT)])})
    sql._change_feed_enabled = lambda table: True  # the fake fails every fetch
    connection.fail_on_fetch = server_error("DELTA_MISSING_CHANGE_DATA")
    with pytest.raises(ChangeFeedUnavailable):
        flat(sql.read_changes(ORDERS, 0, 0))


def test_close_closes_the_connection() -> None:
    sql, connection = client({})
    sql.close()
    assert connection.closed


def test_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(databricks_sql.sql, "connect", lambda **kw: calls.append(kw) or "conn")
    sql = DatabricksSqlClient.connect("host.example", "/sql/1.0/warehouses/x", "tok", batch_size=7)
    assert calls == [
        {
            "server_hostname": "host.example",
            "http_path": "/sql/1.0/warehouses/x",
            "access_token": "tok",
            "session_configuration": {"TIMEZONE": "UTC"},
            "_disable_pandas": True,
        }
    ]
    assert sql.batch_size == 7


def test_vacuumed_change_files_fall_back_to_a_snapshot() -> None:
    # VACUUM removed the change-feed files the range needs.
    sql, _ = client({**FEED_ON, "SELECT": server_error("DELTA_CHANGE_DATA_FILE_NOT_FOUND")})
    with pytest.raises(ChangeFeedUnavailable):
        flat(sql.read_changes(ORDERS, 1, 3))


@pytest.mark.parametrize(
    "tail",
    [
        [("", "", ""), ("# Partition Information", "", ""), ("# col_name", "data_type", "")],
        [("# Clustering Information", "", ""), ("# col_name", "data_type", "comment")],
        [("", "", ""), ("# Detailed Table Information", "", ""), ("Catalog", "main", "")],
    ],
)
def test_describe_keeps_columns_named_with_a_hash(tail: list[tuple[str, str, str]]) -> None:
    results = describe_results()
    results[f"DESCRIBE TABLE {NAME}"] = (
        ("col_name", "data_type", "comment"),
        [("order_id", "bigint", None), ("#tag", "string", None), ("total", "int", None), *tail],
    )
    sql, _ = client(results)
    assert sql.describe(ORDERS).columns == ("order_id", "#tag", "total")


@pytest.mark.parametrize(
    "flag", ["false", "Table does not have property: delta.enableChangeDataFeed"]
)
def test_read_changes_with_change_feed_off(flag: str) -> None:
    # Databricks table_changes() returns rows for a table whose change feed is off, so the
    # client checks the property itself and lets the caller fall back to a snapshot.
    sql, connection = client({**describe_results(flag), "SELECT": (("order_id", *META), [])})
    with pytest.raises(ChangeFeedUnavailable):
        flat(sql.read_changes(ORDERS, 1, 3))
    assert connection.queries == [f"SHOW TBLPROPERTIES {NAME} (delta.enableChangeDataFeed)"]
