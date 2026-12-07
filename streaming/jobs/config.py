"""Runtime configuration for the PyFlink kafka_to_iceberg streaming job."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

LOGGER = logging.getLogger("fintech.kafka-to-iceberg-config")


@dataclass(frozen=True)
class JobConfig:
    """Validated runtime configuration loaded from environment variables."""

    job_name: str = "fintech-kafka-to-iceberg"
    kafka_bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    source_topic: str = "financial.transactions"
    schema_registry_subject: str = "financial.transactions-value"
    consumer_group_id: str = "flink-kafka-to-iceberg"
    startup_mode: str = "group-offsets"
    iceberg_catalog_name: str = "iceberg"
    iceberg_rest_uri: str = "http://localhost:8181"
    iceberg_warehouse: str = "s3://warehouse/"
    s3_endpoint: str = "http://localhost:9000"
    s3_access_key_id: str | None = None
    s3_secret_access_key: str | None = None
    s3_region: str = "us-east-1"
    checkpoint_interval_ms: int = 60_000
    checkpoint_min_pause_ms: int = 10_000
    checkpoint_timeout_ms: int = 120_000
    checkpoint_dir: str = "s3://flink-checkpoints/kafka-to-iceberg"
    rocksdb_local_dir: str = "/tmp/flink/rocksdb/kafka-to-iceberg"
    parallelism: int = 2
    pipeline_jars: str | None = None
    table_state_ttl: str = "1 h"
    restart_attempts: int = 3
    restart_delay_seconds: int = 5
    wait_for_job: bool = False
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "JobConfig":
        """Create a validated JobConfig from environment variables.

        Validates that ``PII_HMAC_KEY`` (or legacy ``PII_HASH_SALT``) is present
        and strong without storing the secret value on JobConfig or forwarding
        it into Flink SQL or serialized Flink Configuration objects.
        """

        source_topic = os.getenv("KAFKA_TOPIC", cls.source_topic)
        s3_access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
        s3_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
        hmac_key = os.getenv("PII_HMAC_KEY") or os.getenv("PII_HASH_SALT")

        if not s3_access_key_id:
            raise ValueError("AWS_ACCESS_KEY_ID environment variable is required")
        if not s3_secret_access_key:
            raise ValueError("AWS_SECRET_ACCESS_KEY environment variable is required")
        if not hmac_key:
            raise ValueError("PII_HMAC_KEY environment variable is required")
        if len(hmac_key) < 32:
            raise ValueError(
                "PII_HMAC_KEY must be at least 32 characters. "
                'Generate one with: python -c "import secrets; print(secrets.token_hex(32))"'
            )

        return cls(
            job_name=os.getenv("FLINK_JOB_NAME", cls.job_name).strip() or cls.job_name,
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                cls.kafka_bootstrap_servers,
            ),
            schema_registry_url=os.getenv(
                "SCHEMA_REGISTRY_URL",
                cls.schema_registry_url,
            ),
            source_topic=source_topic,
            schema_registry_subject=os.getenv(
                "SCHEMA_REGISTRY_SUBJECT",
                f"{source_topic}-value",
            ),
            consumer_group_id=os.getenv("FLINK_CONSUMER_GROUP_ID", cls.consumer_group_id),
            startup_mode=os.getenv("FLINK_STARTUP_MODE", cls.startup_mode),
            iceberg_catalog_name=os.getenv(
                "ICEBERG_CATALOG_NAME",
                cls.iceberg_catalog_name,
            ),
            iceberg_rest_uri=os.getenv("ICEBERG_REST_URI", cls.iceberg_rest_uri),
            iceberg_warehouse=os.getenv("ICEBERG_WAREHOUSE", cls.iceberg_warehouse),
            s3_endpoint=os.getenv(
                "S3_ENDPOINT",
                os.getenv("MINIO_ENDPOINT", cls.s3_endpoint),
            ),
            s3_access_key_id=s3_access_key_id,
            s3_secret_access_key=s3_secret_access_key,
            s3_region=os.getenv("AWS_REGION", cls.s3_region),
            checkpoint_interval_ms=max(
                1_000,
                _int_env("FLINK_CHECKPOINT_INTERVAL_MS", cls.checkpoint_interval_ms),
            ),
            checkpoint_min_pause_ms=max(
                0,
                _int_env("FLINK_CHECKPOINT_MIN_PAUSE_MS", cls.checkpoint_min_pause_ms),
            ),
            checkpoint_timeout_ms=max(
                10_000,
                _int_env("FLINK_CHECKPOINT_TIMEOUT_MS", cls.checkpoint_timeout_ms),
            ),
            checkpoint_dir=os.getenv("FLINK_CHECKPOINT_DIR", cls.checkpoint_dir),
            rocksdb_local_dir=os.getenv("FLINK_ROCKSDB_LOCAL_DIR", cls.rocksdb_local_dir),
            parallelism=max(1, _int_env("FLINK_PARALLELISM", cls.parallelism)),
            pipeline_jars=(
                _normalize_pipeline_jars(
                    os.getenv("FLINK_PIPELINE_JARS")
                    or os.getenv("PYFLINK_PIPELINE_JARS")
                    or os.getenv("FLINK_CONNECTOR_JARS")
                )
                or _discover_pipeline_jars(
                    Path(os.getenv("FLINK_JARS_DIR", "/opt/flink/usrlib"))
                )
            ),
            table_state_ttl=os.getenv("FLINK_TABLE_STATE_TTL", cls.table_state_ttl),
            restart_attempts=max(0, _int_env("FLINK_RESTART_ATTEMPTS", cls.restart_attempts)),
            restart_delay_seconds=max(
                1,
                _int_env("FLINK_RESTART_DELAY_SECONDS", cls.restart_delay_seconds),
            ),
            wait_for_job=_bool_env("FLINK_WAIT_FOR_JOB", cls.wait_for_job),
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
        )


def _normalize_pipeline_jars(raw_value: str | None) -> str | None:
    if not raw_value:
        return None

    normalized: list[str] = []
    for value in raw_value.replace(",", ";").split(";"):
        jar = value.strip()
        if not jar:
            continue
        if "://" in jar:
            normalized.append(jar)
        else:
            normalized.append(Path(jar).expanduser().resolve().as_uri())

    return ";".join(normalized) if normalized else None


def _discover_pipeline_jars(jars_dir: Path) -> str | None:
    if not jars_dir.exists() or not jars_dir.is_dir():
        return None

    jar_uris = [jar.resolve().as_uri() for jar in sorted(jars_dir.glob("*.jar"))]
    return ";".join(jar_uris) if jar_uris else None


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        LOGGER.warning("Invalid integer for %s=%r; using default %s", name, value, default)
        return default


def _bool_env(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default

    normalized = value.strip().lower()
    if normalized in {"1", "true", "t", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "f", "no", "n", "off"}:
        return False

    LOGGER.warning("Invalid boolean for %s=%r; using default %s", name, value, default)
    return default
