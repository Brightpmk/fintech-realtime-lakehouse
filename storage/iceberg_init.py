"""Initialize Iceberg namespaces and streaming table contracts through Trino."""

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
    """Configuration for initializing Iceberg namespaces and streaming tables."""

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
    """Build idempotent DDL statements for Bronze, Rejected, and Silver tables.

    Each table intentionally uses the Iceberg REST catalog's default isolated
    table location under ``s3://warehouse/<schema>/<table>/`` rather than a
    shared ``write.data.path`` override. Keeping per-table roots separate
    prevents maintenance procedures on one table from scanning sibling tables.
    """

    cat = sql_identifier(catalog)

    common_columns = [
        "transaction_id varchar NOT NULL",
        "account_id varchar NOT NULL",
        "amount decimal(18, 2)",
        "currency varchar",
        "event_time_epoch_us bigint",
        "device_id varchar",
        "location varchar",
        "is_flagged_suspicious boolean",
        "event_time timestamp(6)",
    ]

    rejected_columns = [
        "transaction_id varchar",
        "account_id varchar",
        *common_columns[2:],
        "reject_reason varchar",
        "rejected_at timestamp(6)",
    ]

    bronze_columns = [
        *common_columns,
        "ingest_time timestamp(6)",
        "year integer",
        "month integer",
        "day integer",
        "hour integer",
    ]

    silver_columns = [
        *common_columns,
        "dedup_window_start timestamp(6)",
        "dedup_window_end timestamp(6)",
        "ingest_time timestamp(6)",
        "year integer",
        "month integer",
        "day integer",
        "hour integer",
    ]

    statements = [
        f"CREATE SCHEMA IF NOT EXISTS {cat}.bronze",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.silver",
        f"CREATE SCHEMA IF NOT EXISTS {cat}.gold",
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions",
            columns=bronze_columns,
            partitioning="ARRAY['year', 'month', 'day', 'hour']",
            sorted_by="ARRAY['event_time', 'transaction_id']",
        ),
        _create_table_ddl(
            catalog=cat,
            table_name="silver.transactions",
            columns=silver_columns,
            partitioning="ARRAY['year', 'month', 'day', 'hour']",
            sorted_by="ARRAY['event_time', 'transaction_id']",
            extra_properties="MAP(ARRAY['write.upsert.enabled'], ARRAY['false'])",
        ),
        _create_table_ddl(
            catalog=cat,
            table_name="bronze.transactions_rejected",
            columns=rejected_columns,
            partitioning=None,
            sorted_by="ARRAY['rejected_at', 'reject_reason']",
        ),
    ]
    return statements


def _create_table_ddl(
    *,
    catalog: str,
    table_name: str,
    columns: list[str],
    partitioning: str | None,
    sorted_by: str,
    extra_properties: str | None = None,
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
    if extra_properties is not None:
        props.append(f"extra_properties = {extra_properties}")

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
    LOGGER.info("Iceberg schemas and streaming tables are ready.")


if __name__ == "__main__":
    main()
