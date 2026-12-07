"""Initialize Iceberg namespaces and Bronze table contracts through Trino.

Note: ``iceberg.silver.transactions`` is created by PyFlink SQL with native
Iceberg v2 ``PRIMARY KEY (transaction_id) NOT ENFORCED`` and
``write.upsert.enabled = true`` because Trino DDL cannot declare Iceberg
``identifier-field-ids``.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass

try:
    from storage.trino_client import (
        TrinoClient,
        TrinoConfig,
        compact_sql,
        sql_identifier,
    )
except ImportError:
    from trino_client import (  # type: ignore[no-redef]
        TrinoClient,
        TrinoConfig,
        compact_sql,
        sql_identifier,
    )

LOGGER = logging.getLogger("iceberg-init")


@dataclass(frozen=True)
class InitConfig:
    """Configuration for initializing Iceberg namespaces and Bronze tables."""

    trino_statement_url: str = "http://localhost:8080/v1/statement"
    trino_user: str = "admin"
    trino_catalog: str = "iceberg"
    retry_attempts: int = 30
    retry_delay_seconds: float = 2.0
    ddl_retry_attempts: int = 5
    ddl_retry_delay_seconds: float = 2.0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "InitConfig":
        trino_cfg = TrinoConfig.from_env(
            source="fintech-iceberg-init",
            ready_attempts_env="ICEBERG_INIT_RETRY_ATTEMPTS",
            ready_delay_env="ICEBERG_INIT_RETRY_DELAY_SECONDS",
            stmt_attempts_env="ICEBERG_INIT_DDL_RETRY_ATTEMPTS",
            stmt_delay_env="ICEBERG_INIT_DDL_RETRY_DELAY_SECONDS",
        )
        return cls(
            trino_statement_url=trino_cfg.statement_url,
            trino_user=trino_cfg.user,
            trino_catalog=trino_cfg.catalog,
            retry_attempts=trino_cfg.ready_retry_attempts,
            retry_delay_seconds=trino_cfg.ready_retry_delay_seconds,
            ddl_retry_attempts=trino_cfg.statement_retry_attempts,
            ddl_retry_delay_seconds=trino_cfg.statement_retry_delay_seconds,
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
        )

    def to_trino_config(self) -> TrinoConfig:
        return TrinoConfig(
            statement_url=self.trino_statement_url,
            user=self.trino_user,
            catalog=self.trino_catalog,
            source="fintech-iceberg-init",
            ready_retry_attempts=self.retry_attempts,
            ready_retry_delay_seconds=self.retry_delay_seconds,
            statement_retry_attempts=self.ddl_retry_attempts,
            statement_retry_delay_seconds=self.ddl_retry_delay_seconds,
        )


def build_init_statements(catalog: str) -> list[str]:
    """Build idempotent DDL statements for namespaces and Bronze tables.

    Each table uses the Iceberg REST catalog's default isolated table root
    under ``s3://warehouse/<schema>/<table>-<uuid>/`` (no shared
    ``write.data.path`` override).
    """

    cat = sql_identifier(catalog)

    decoded_columns = [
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

    bronze_columns = [
        *decoded_columns,
        "ingest_time timestamp(6)",
        "year integer",
        "month integer",
        "day integer",
        "hour integer",
    ]

    rejected_columns = [
        *decoded_columns,
        "reject_reason varchar",
        "rejected_at timestamp(6)",
    ]

    return [
        f"CREATE SCHEMA IF NOT EXISTS {cat}.bronze",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.silver",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.gold",
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions",
            columns=bronze_columns,
            partitioning="ARRAY['year', 'month', 'day', 'hour']",
            sorted_by="ARRAY['event_time', 'kafka_partition', 'kafka_offset']",
        ),
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions_rejected",
            columns=rejected_columns,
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

    column_block = ",\n    ".join(columns)
    props_block = ",\n    ".join(props)
    return (
        f"CREATE TABLE IF NOT EXISTS {catalog}.{table_name} (\n"
        f"    {column_block}\n"
        f") WITH (\n"
        f"    {props_block}\n"
        f")"
    )


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def main() -> None:
    config = InitConfig.from_env()
    configure_logging(config.log_level)
    LOGGER.info(
        "Initializing Iceberg catalog=%s via Trino=%s user=%s",
        config.trino_catalog,
        config.trino_statement_url,
        config.trino_user,
    )
    client = TrinoClient(config.to_trino_config())
    client.wait_until_ready()
    for statement in build_init_statements(config.trino_catalog):
        client.execute_with_retry(statement)
        LOGGER.info("Applied: %s", compact_sql(statement))
    LOGGER.info(
        "Iceberg namespaces and Bronze tables are ready "
        "(Silver table with Iceberg v2 primary key is initialized by PyFlink)."
    )


if __name__ == "__main__":
    main()
