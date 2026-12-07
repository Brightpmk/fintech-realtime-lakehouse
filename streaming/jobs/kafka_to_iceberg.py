"""PyFlink streaming ingestion job: Kafka Avro transactions into Iceberg Bronze & Silver.

Semantics:
- Bronze (``iceberg.bronze.transactions``): append-only history of all successfully
  Avro-decoded Kafka events (including duplicates and business-invalid events) with
  Kafka partition, offset, and broker timestamp metadata.
- Rejected (``iceberg.bronze.transactions_rejected``): all business-invalid decoded
  events with explicit ``reject_reason`` and Kafka source metadata.
- Malformed wire-level Avro: Flink's ``avro-confluent`` format does not support
  ignoring parse errors; malformed payloads fail loudly after bounded restarts so
  bad records are never silently discarded.
- Silver (``iceberg.silver.transactions``): unpartitioned Iceberg v2 upsert table
  keyed on ``PRIMARY KEY (transaction_id) NOT ENFORCED`` (``write.upsert.enabled=true``).
  Native Flink keyed deduplication (``ROW_NUMBER() ... ORDER BY proctime ASC`` bounded
  by ``table.exec.state.ttl``) absorbs duplicates in RocksDB (first complete record
  wins within TTL), while Iceberg v2 equality deletes enforce global ``transaction_id``
  uniqueness across TTL expiration, late/out-of-order arrivals, and stateless replay
  (latest replayed complete record wins without mixing fields).
- Pseudonymization: deterministic keyed HMAC-SHA256 via Java UDF reading
  ``PII_HMAC_KEY`` strictly from TaskManager environment variables at runtime.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import TYPE_CHECKING

sys.path.insert(0, str(Path(__file__).parent.resolve()))

from config import JobConfig, _discover_pipeline_jars, _normalize_pipeline_jars

if TYPE_CHECKING:
    from pyflink.common import Configuration
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

LOGGER = logging.getLogger("fintech.kafka-to-iceberg")
SUPPORTED_CURRENCIES = ("USD", "THB", "EUR", "SGD", "JPY")
HMAC_UDF_CLASS = "com.fintech.lakehouse.flink.HmacPseudonymizeFunction"


def main() -> None:
    config = JobConfig.from_env()
    configure_logging(config.log_level)
    _, table_env = build_environments(config)
    register_udfs(table_env)
    register_kafka_source(table_env, config)
    register_iceberg_catalog_and_tables(table_env, config)
    submit_medallion_inserts(table_env, config)


def build_environments(
    config: JobConfig,
) -> tuple["StreamExecutionEnvironment", "StreamTableEnvironment"]:
    try:
        from pyflink.datastream import StreamExecutionEnvironment
        from pyflink.table import EnvironmentSettings, StreamTableEnvironment
    except ImportError as exc:
        raise RuntimeError("PyFlink is required to run kafka_to_iceberg.py") from exc

    flink_config = build_flink_configuration(config)
    env = StreamExecutionEnvironment.get_execution_environment(flink_config)
    env.set_parallelism(config.parallelism)

    settings = (
        EnvironmentSettings.new_instance()
        .in_streaming_mode()
        .with_configuration(flink_config)
        .build()
    )
    table_env = StreamTableEnvironment.create(env, settings)

    for key, value in [
        ("pipeline.name", config.job_name),
        ("table.exec.state.ttl", config.table_state_ttl),
        ("table.local-time-zone", "UTC"),
        ("table.optimizer.reuse-source-enabled", "true"),
        ("table.optimizer.reuse-sub-plan-enabled", "true"),
    ]:
        table_env.get_config().set(key, value)

    return env, table_env


def build_flink_configuration(config: JobConfig) -> "Configuration":
    try:
        from pyflink.common import Configuration
    except ImportError as exc:
        raise RuntimeError("PyFlink is required to build Flink configuration") from exc

    flink_config = Configuration()
    props = {
        "pipeline.name": config.job_name,
        "parallelism.default": str(config.parallelism),
        "execution.checkpointing.mode": "EXACTLY_ONCE",
        "execution.checkpointing.interval": f"{config.checkpoint_interval_ms} ms",
        "execution.checkpointing.min-pause": f"{config.checkpoint_min_pause_ms} ms",
        "execution.checkpointing.timeout": f"{config.checkpoint_timeout_ms} ms",
        "execution.checkpointing.max-concurrent-checkpoints": "1",
        "execution.checkpointing.externalized-checkpoint-retention": "RETAIN_ON_CANCELLATION",
        "restart-strategy.type": "fixed-delay",
        "restart-strategy.fixed-delay.attempts": str(config.restart_attempts),
        "restart-strategy.fixed-delay.delay": f"{config.restart_delay_seconds} s",
        "state.backend.type": "rocksdb",
        "state.backend.incremental": "true",
        "state.backend.rocksdb.memory.managed": "true",
        "state.backend.rocksdb.localdir": config.rocksdb_local_dir,
        "state.checkpoints.dir": config.checkpoint_dir,
        "table.local-time-zone": "UTC",
        "s3.endpoint": config.s3_endpoint,
        "s3.path.style.access": "true",
        "s3.region": config.s3_region,
        "s3.access-key": config.s3_access_key_id,
        "s3.secret-key": config.s3_secret_access_key,
    }
    for key, value in props.items():
        if value is not None:
            flink_config.set_string(key, value)

    if config.pipeline_jars:
        flink_config.set_string("pipeline.jars", config.pipeline_jars)

    return flink_config


def register_udfs(table_env: "StreamTableEnvironment") -> None:
    """Register the JVM HMAC-SHA256 pseudonymization function."""

    table_env.execute_sql(
        f"CREATE TEMPORARY SYSTEM FUNCTION hmac_pseudonymize AS {sql_literal(HMAC_UDF_CLASS)}"
    )


def register_kafka_source(
    table_env: "StreamTableEnvironment",
    config: JobConfig,
) -> None:
    """Register the Kafka Avro source table with exact microsecond UTC timestamps and validation."""

    source_ddl = f"""
        CREATE TABLE financial_transactions_raw (
            transaction_id STRING NOT NULL,
            account_id STRING NOT NULL,
            amount DECIMAL(18, 2),
            currency STRING,
            event_time_epoch_us BIGINT,
            device_id STRING,
            location STRING,
            is_flagged_suspicious BOOLEAN,
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
            kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
            proctime AS PROCTIME(),
            event_time AS (
                CASE
                    WHEN event_time_epoch_us IS NULL
                      OR event_time_epoch_us < 1000000000000000
                      OR event_time_epoch_us > 9999999999999999
                    THEN CAST(NULL AS TIMESTAMP(6))
                    ELSE CAST(
                        CONCAT(
                            FROM_UNIXTIME(
                                CAST(FLOOR(event_time_epoch_us / 1000000) AS BIGINT),
                                'yyyy-MM-dd HH:mm:ss'
                            ),
                            '.',
                            LPAD(CAST(MOD(event_time_epoch_us, 1000000) AS STRING), 6, '0')
                        ) AS TIMESTAMP(6)
                    )
                END
            )
        ) WITH (
            'connector' = 'kafka',
            'topic' = {sql_literal(config.source_topic)},
            'properties.bootstrap.servers' = {sql_literal(config.kafka_bootstrap_servers)},
            'properties.group.id' = {sql_literal(config.consumer_group_id)},
            'scan.startup.mode' = {sql_literal(config.startup_mode)},
            'properties.auto.offset.reset' = 'earliest',
            'value.format' = 'avro-confluent',
            'value.avro-confluent.url' = {sql_literal(config.schema_registry_url)},
            'value.avro-confluent.subject' = {sql_literal(config.schema_registry_subject)}
        )
    """
    table_env.execute_sql(source_ddl)

    allowed_currencies = ", ".join(sql_literal(c) for c in SUPPORTED_CURRENCIES)
    evaluated_view_ddl = f"""
        CREATE TEMPORARY VIEW financial_transactions_evaluated AS
        SELECT
            transaction_id,
            account_id,
            amount,
            currency,
            event_time_epoch_us,
            device_id,
            location,
            is_flagged_suspicious,
            event_time,
            kafka_partition,
            kafka_offset,
            CAST(kafka_timestamp AS TIMESTAMP(6)) AS kafka_timestamp,
            proctime,
            CASE
                WHEN transaction_id IS NULL OR CHAR_LENGTH(TRIM(transaction_id)) = 0
                    THEN 'EMPTY_TRANSACTION_ID'
                WHEN account_id IS NULL OR CHAR_LENGTH(TRIM(account_id)) = 0
                    THEN 'EMPTY_ACCOUNT_ID'
                WHEN device_id IS NULL OR CHAR_LENGTH(TRIM(device_id)) = 0
                    THEN 'EMPTY_DEVICE_ID'
                WHEN amount IS NULL OR amount <= CAST(0.00 AS DECIMAL(18, 2))
                    THEN 'INVALID_AMOUNT'
                WHEN currency IS NULL OR currency NOT IN ({allowed_currencies})
                    THEN 'UNSUPPORTED_CURRENCY'
                WHEN event_time_epoch_us IS NULL OR event_time IS NULL
                    THEN 'INVALID_EVENT_TIME_EPOCH_US'
                ELSE CAST(NULL AS STRING)
            END AS reject_reason
        FROM financial_transactions_raw
    """
    table_env.execute_sql(evaluated_view_ddl)


def register_iceberg_catalog_and_tables(
    table_env: "StreamTableEnvironment",
    config: JobConfig,
) -> None:
    """Register the Iceberg REST catalog and ensure the Iceberg v2 Silver upsert table exists."""

    catalog_name = sql_identifier(config.iceberg_catalog_name)
    table_env.execute_sql(
        f"""
        CREATE CATALOG {catalog_name} WITH (
            'type' = 'iceberg',
            'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
            'uri' = {sql_literal(config.iceberg_rest_uri)},
            'warehouse' = {sql_literal(config.iceberg_warehouse)},
            'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint' = {sql_literal(config.s3_endpoint)},
            's3.path-style-access' = 'true',
            's3.region' = {sql_literal(config.s3_region)}
        )
        """
    )

    # Unpartitioned Iceberg v2 upsert table keyed by transaction_id so equality deletes
    # enforce global uniqueness across all event timestamps, late arrivals, and replays.
    # Year/month/day/hour columns are retained as non-partition columns for Gold compatibility.
    table_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {catalog_name}.silver")
    table_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {catalog_name}.silver.transactions (
            transaction_id STRING NOT NULL,
            account_id STRING,
            amount DECIMAL(18, 2),
            currency STRING,
            event_time_epoch_us BIGINT,
            device_id STRING,
            location STRING,
            is_flagged_suspicious BOOLEAN,
            event_time TIMESTAMP(6),
            kafka_partition INT,
            kafka_offset BIGINT,
            ingest_time TIMESTAMP(6),
            `year` INT,
            `month` INT,
            `day` INT,
            `hour` INT,
            PRIMARY KEY (transaction_id) NOT ENFORCED
        ) WITH (
            'format-version' = '2',
            'write.upsert.enabled' = 'true',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd',
            'write.object-storage.enabled' = 'true',
            'write.metadata.delete-after-commit.enabled' = 'true',
            'write.metadata.previous-versions-max' = '20',
            'commit.retry.num-retries' = '10'
        )
        """
    )


def submit_medallion_inserts(
    table_env: "StreamTableEnvironment",
    config: JobConfig,
) -> None:
    """Submit Bronze (all decoded), Rejected (business-invalid), and Silver (dedup/upsert) sinks."""

    catalog_name = sql_identifier(config.iceberg_catalog_name)

    bronze_insert = f"""
        INSERT INTO {catalog_name}.bronze.transactions
        SELECT
            transaction_id,
            account_id,
            amount,
            currency,
            event_time_epoch_us,
            device_id,
            location,
            is_flagged_suspicious,
            event_time,
            kafka_partition,
            kafka_offset,
            kafka_timestamp,
            CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6)) AS ingest_time,
            CAST(EXTRACT(YEAR FROM COALESCE(event_time, CURRENT_TIMESTAMP)) AS INT) AS `year`,
            CAST(EXTRACT(MONTH FROM COALESCE(event_time, CURRENT_TIMESTAMP)) AS INT) AS `month`,
            CAST(EXTRACT(DAY FROM COALESCE(event_time, CURRENT_TIMESTAMP)) AS INT) AS `day`,
            CAST(EXTRACT(HOUR FROM COALESCE(event_time, CURRENT_TIMESTAMP)) AS INT) AS `hour`
        FROM financial_transactions_evaluated
    """

    rejected_insert = f"""
        INSERT INTO {catalog_name}.bronze.transactions_rejected
        SELECT
            transaction_id,
            account_id,
            amount,
            currency,
            event_time_epoch_us,
            device_id,
            location,
            is_flagged_suspicious,
            event_time,
            kafka_partition,
            kafka_offset,
            kafka_timestamp,
            reject_reason,
            CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6)) AS rejected_at
        FROM financial_transactions_evaluated
        WHERE reject_reason IS NOT NULL
    """

    silver_insert = f"""
        INSERT INTO {catalog_name}.silver.transactions /*+ OPTIONS('upsert-enabled'='true') */
        SELECT
            transaction_id,
            hmac_pseudonymize('ACC-HMAC-', account_id) AS account_id,
            amount,
            currency,
            event_time_epoch_us,
            hmac_pseudonymize('DEV-HMAC-', device_id) AS device_id,
            location,
            is_flagged_suspicious,
            event_time,
            kafka_partition,
            kafka_offset,
            CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6)) AS ingest_time,
            CAST(EXTRACT(YEAR FROM event_time) AS INT) AS `year`,
            CAST(EXTRACT(MONTH FROM event_time) AS INT) AS `month`,
            CAST(EXTRACT(DAY FROM event_time) AS INT) AS `day`,
            CAST(EXTRACT(HOUR FROM event_time) AS INT) AS `hour`
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY transaction_id
                    ORDER BY proctime ASC
                ) AS row_num
            FROM financial_transactions_evaluated
            WHERE reject_reason IS NULL
        )
        WHERE row_num = 1
    """

    statement_set = table_env.create_statement_set()
    statement_set.add_insert_sql(bronze_insert)
    statement_set.add_insert_sql(rejected_insert)
    statement_set.add_insert_sql(silver_insert)

    table_result = statement_set.execute()
    LOGGER.info(
        "Submitted Bronze/Rejected/Silver Iceberg inserts (job_name=%s, state_ttl=%s).",
        config.job_name,
        config.table_state_ttl,
    )
    if config.wait_for_job:
        table_result.wait()


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_identifier(value: str) -> str:
    if not value or not value.replace("_", "").isalnum() or value[0].isdigit():
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return value


if __name__ == "__main__":
    main()
