"""``DeltaTableClient`` on a Databricks SQL warehouse via databricks-sql-connector.

The only module allowed to import ``databricks.sql``. The registry imports it only for
``DATABRICKS_BACKEND=sql``, so the ``delta`` backend never needs the package.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from arango_connector.sources.databricks.client import (
    ChangeFeedUnavailable,
    ChangeRow,
    DeltaClientError,
    DeltaTableNotFound,
    TableInfo,
)
from arango_connector.sources.databricks.config import TableSpec

try:
    from databricks import sql
    from databricks.sql.exc import Error as SqlError
except ImportError as exc:  # pragma: no cover - depends on the install
    # TODO(future): ship the extra in the Docker image (packages/standalone/Dockerfile).
    raise ImportError(
        "DATABRICKS_BACKEND=sql needs databricks-sql-connector: install "
        "arango-connector-core[databricks]"
    ) from exc

_CDF_FLAG = "delta.enableChangeDataFeed"
_META_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")

# Error classes Databricks puts in brackets at the start of a server error message, e.g.
# "[TABLE_OR_VIEW_NOT_FOUND] The table or view ... cannot be found." Names from Spark's
# error-conditions.json, Delta's delta-error-classes.json and the Databricks knowledge
# base (DELTA_CHANGE_DATA_FILE_NOT_FOUND). Anything else stays a plain DeltaClientError.
_NOT_FOUND = ("TABLE_OR_VIEW_NOT_FOUND", "DELTA_TABLE_NOT_FOUND")
_FEED_UNAVAILABLE = (
    "DELTA_MISSING_CHANGE_DATA",  # feed off for a version in the range
    "DELTA_CDC_START_VERSION_AFTER_LATEST",  # range beyond the latest version
    "DELTA_VERSION_NOT_FOUND",  # version outside the kept history
    "DELTA_TRUNCATED_TRANSACTION_LOG",  # log needed for the range was cleaned up
    "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION",  # vacuumed
    "DELTA_CHANGE_DATA_FILE_NOT_FOUND",  # change-feed files removed by VACUUM
)


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _quoted(table: TableSpec) -> str:
    # Name parts are letters, digits and underscores (parse_table_name), so backticks
    # cannot appear inside them.
    return ".".join(f"`{part}`" for part in (table.catalog, table.schema, table.table))


def _error(exc: Exception, table: TableSpec, changes: bool) -> DeltaClientError:
    message = str(exc)

    def has(classes: tuple[str, ...]) -> bool:
        return any(f"[{name}]" in message for name in classes)

    if has(_NOT_FOUND):
        return DeltaTableNotFound(table.name)
    if changes and has(_FEED_UNAVAILABLE):
        return ChangeFeedUnavailable(f"{table.name}: {message}")
    return DeltaClientError(f"{table.name}: {message}")


class DatabricksSqlClient:
    """Reads ``catalog.schema.table`` through one DB-API connection to a SQL warehouse."""

    def __init__(self, connection: Any, *, batch_size: int = 1000) -> None:
        self._connection = connection
        self.batch_size = batch_size

    @classmethod
    def connect(
        cls, host: str, http_path: str, token: str, *, batch_size: int = 1000
    ) -> DatabricksSqlClient:
        connection = sql.connect(
            server_hostname=host,
            http_path=http_path,
            access_token=token,
            # Naive TIMESTAMP values then read as UTC, as the normalizer assumes.
            session_configuration={"TIMEZONE": "UTC"},
            # Rows as Arrow's as_py() values (lists, dicts, Decimal, datetime), the same
            # types LocalDeltaClient yields, instead of pandas/numpy objects.
            _disable_pandas=True,
        )
        return cls(connection, batch_size=batch_size)

    def _batches(
        self, query: str, table: TableSpec, *, changes: bool = False
    ) -> Iterator[list[dict[str, Any]]]:
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(query)
                names = [column[0] for column in cursor.description or ()]
                while rows := cursor.fetchmany(self.batch_size):
                    yield [dict(zip(names, row, strict=True)) for row in rows]
        except SqlError as exc:
            raise _error(exc, table, changes) from exc

    def _all(self, query: str, table: TableSpec) -> list[dict[str, Any]]:
        return [row for batch in self._batches(query, table) for row in batch]

    def _change_feed_enabled(self, table: TableSpec) -> bool:
        flag = self._all(f"SHOW TBLPROPERTIES {_quoted(table)} ({_CDF_FLAG})", table)
        # A missing property comes back as a "does not have property" message.
        return bool(flag) and str(flag[0]["value"]).lower() == "true"

    def describe(self, table: TableSpec) -> TableInfo:
        name = _quoted(table)
        latest = self._all(f"DESCRIBE HISTORY {name} LIMIT 1", table)[0]
        change_feed_enabled = self._change_feed_enabled(table)
        columns: list[str] = []
        for row in self._all(f"DESCRIBE TABLE {name}", table):
            # Data columns come first. A blank row or a section header ("# Partition
            # Information", "# Clustering Information", ...) ends them; Spark writes headers
            # with an empty data_type, which a real column (even one named "#tag") never has.
            col_name, data_type = row["col_name"], row["data_type"]
            if not col_name or (col_name.startswith("#") and not data_type):
                break
            columns.append(col_name)
        return TableInfo(
            version=int(latest["version"]),
            timestamp=_utc(latest["timestamp"]),
            columns=tuple(columns),
            change_feed_enabled=change_feed_enabled,
        )

    def read_snapshot(self, table: TableSpec, version: int) -> Iterator[list[dict[str, Any]]]:
        yield from self._batches(
            f"SELECT * FROM {_quoted(table)} VERSION AS OF {int(version)}", table
        )

    def read_changes(
        self, table: TableSpec, start_version: int, end_version: int
    ) -> Iterator[list[ChangeRow]]:
        # table_changes() returns rows even for a table whose change feed is off, instead of
        # failing as the local Delta backend does, so check the property first.
        if not self._change_feed_enabled(table):
            raise ChangeFeedUnavailable(f"{table.name}: {_CDF_FLAG} is not true")
        query = (
            f"SELECT * FROM table_changes('{_quoted(table)}', {int(start_version)}, "
            f"{int(end_version)}) ORDER BY _commit_version"
        )
        for batch in self._batches(query, table, changes=True):
            yield [
                ChangeRow(
                    row={c: v for c, v in r.items() if c not in _META_COLUMNS},
                    change_type=str(r["_change_type"]),
                    commit_version=int(r["_commit_version"]),
                    commit_timestamp=_utc(r["_commit_timestamp"]),
                )
                for r in batch
            ]

    def close(self) -> None:
        self._connection.close()
