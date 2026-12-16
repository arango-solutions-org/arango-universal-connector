"""Databricks source: incremental reads of Delta tables via their change data feed.

Only ``local_delta.py`` may import ``deltalake`` or ``pyarrow``, and only
``databricks_sql.py`` imports ``databricks.sql``; everything else talks to the
``DeltaTableClient`` protocol.
"""
