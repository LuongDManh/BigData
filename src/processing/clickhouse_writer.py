"""
Native ClickHouse HTTP batch writer for PySpark DataFrames using `clickhouse-connect`.
Eliminates Spark 3.5 generic JDBC dialect failures on ClickHouse native types
(`DateTime('UTC')`, `UInt64`, `UInt32`, `LowCardinality(String)`).
"""

from __future__ import annotations

import os
from typing import Iterable

from pyspark.sql import DataFrame


def write_df_to_clickhouse(df: DataFrame, table: str, batch_size: int = 50000) -> None:
    cols = list(df.columns)
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local")
    port = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
    user = os.getenv("CLICKHOUSE_USER", "bdsp_admin")
    password = os.getenv("CLICKHOUSE_PASSWORD", "")

    def _insert_partition(rows: Iterable) -> None:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password,
        )
        settings = {"max_partitions_per_insert_block": 1000}
        buf = []
        try:
            for row in rows:
                buf.append(tuple(row))
                if len(buf) >= batch_size:
                    client.insert(table, buf, column_names=cols, settings=settings)
                    buf.clear()
            if buf:
                client.insert(table, buf, column_names=cols, settings=settings)
        finally:
            client.close()

    df.foreachPartition(_insert_partition)
