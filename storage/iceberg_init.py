"""Initialize Iceberg namespaces and Bronze table contracts through Trino.

Note: ``iceberg.silver.transactions`` is created by PyFlink SQL with native
Iceberg v2 ``PRIMARY KEY (transaction_id) NOT ENFORCED`` and
``write.upsert.enabled = true`` because Trino DDL cannot declare Iceberg
``identifier-field-ids``.
"""

from __future__ import annotations

import logging

try:
    from storage.trino_client import TrinoClient, TrinoConfig, compact_sql, configure_logging, sql_identifier
except ImportError:
    from trino_client import (  # type: ignore[no-redef]
        TrinoClient,
        TrinoConfig,
        compact_sql,
        configure_logging,
        sql_identifier,
    )

LOGGER = logging.getLogger("iceberg-init")

DECODED_COLUMNS = [
    "transaction_id varchar",
    "account_id varchar",
    "amount decimal(18, 2)",
    "currency varchar",
    "event_time_epoch_us bigint",
    "device_id varchar",
    "location varchar",
    "is_flagged_suspicious boolean",
    "event_time timestamp(6)",
    "kafka_partition integer",
    "kafka_offset bigint",
    "kafka_timestamp timestamp(6)",
]


def build_init_statements(catalog: str) -> list[str]:
    """Build idempotent DDL statements for namespaces and Bronze tables.

    ``bronze.transactions`` uses native Iceberg hidden daily partitioning
    (``day(event_time)``) instead of redundant manual year/month/day/hour columns.
    Each table uses the REST catalog's isolated per-table storage root under
    ``s3://warehouse/<schema>/<table>-<uuid>/``.
    """

    cat = sql_identifier(catalog)
    return [
        f"CREATE SCHEMA IF NOT EXISTS {cat}.bronze",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.silver",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.gold",
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions",
            columns=[*DECODED_COLUMNS, "ingest_time timestamp(6)"],
            partitioning="ARRAY['day(event_time)']",
            sorted_by="ARRAY['event_time', 'kafka_partition', 'kafka_offset']",
        ),
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions_rejected",
            columns=[*DECODED_COLUMNS, "reject_reason varchar", "rejected_at timestamp(6)"],
            partitioning=None,
            sorted_by="ARRAY['rejected_at', 'reject_reason']",
        ),
    ]


def _create_table_ddl(
    *,
    catalog: str,
    table_name: str,
    columns: list[str],
    partitioning: str | None,
    sorted_by: str,
) -> str:
    props = [
        "format = 'PARQUET'",
        "format_version = 2",
        "compression_codec = 'ZSTD'",
    ]
    if partitioning is not None:
        props.append(f"partitioning = {partitioning}")
    props.extend(
        [
            f"sorted_by = {sorted_by}",
            "max_commit_retry = 10",
            "delete_after_commit_enabled = true",
            "max_previous_versions = 20",
            "object_store_layout_enabled = true",
        ]
    )
    cols = ",\n    ".join(columns)
    with_props = ",\n    ".join(props)
    return f"CREATE TABLE IF NOT EXISTS {catalog}.{table_name} (\n    {cols}\n) WITH (\n    {with_props}\n)"


def main() -> None:
    configure_logging()
    config = TrinoConfig.from_env(source="fintech-iceberg-init")
    LOGGER.info("Initializing Iceberg catalog=%s via Trino=%s", config.catalog, config.statement_url)
    client = TrinoClient(config)
    client.wait_until_ready()
    for statement in build_init_statements(config.catalog):
        client.execute_with_retry(statement)
        LOGGER.info("Applied: %s", compact_sql(statement))
    LOGGER.info("Iceberg namespaces and Bronze tables ready (Silver v2 PK table is initialized by PyFlink).")


if __name__ == "__main__":
    main()
