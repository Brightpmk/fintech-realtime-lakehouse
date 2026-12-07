"""Run Apache Iceberg table maintenance through Trino.

Compacts small data files, optimizes manifest files, and expires old snapshots.
Orphan-file removal is disabled by default in Phase 1 until storage-path
isolation and retention policies are fully validated in Phase 3.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import time

try:
    from storage.trino_client import TrinoClient, TrinoConfig, compact_sql, sql_identifier
except ImportError:
    from trino_client import (  # type: ignore[no-redef]
        TrinoClient,
        TrinoConfig,
        compact_sql,
        sql_identifier,
    )

LOGGER = logging.getLogger("iceberg-maintenance")
SIZE_PATTERN = re.compile(r"^([1-9][0-9]*)(B|KB|MB|GB|TB)$", re.IGNORECASE)
DURATION_PATTERN = re.compile(r"^([1-9][0-9]*)(ms|s|m|h|d)$", re.IGNORECASE)

# Matches Trino catalog safety floor in docker/trino/catalog/iceberg.properties:
# iceberg.expire-snapshots.min-retention=7d and iceberg.remove-orphan-files.min-retention=7d
MIN_RETENTION_SECONDS = 7 * 24 * 3600

UNIT_TO_SECONDS = {
    "ms": 0.001,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
}


def build_maintenance_statements(
    table_name: str,
    *,
    file_size_threshold: str = "128MB",
    retention_threshold: str = "7d",
    orphan_retention_threshold: str = "7d",
    retain_last: int = 10,
    enable_orphan_cleanup: bool = False,
) -> list[str]:
    """Build validated Trino Iceberg maintenance SQL statements for one table."""

    validated_table = validate_table_name(table_name)
    validated_size = validate_size_threshold(file_size_threshold)
    validated_retention = validate_retention_threshold(
        retention_threshold,
        min_seconds=MIN_RETENTION_SECONDS,
    )
    validated_orphan_retention = validate_retention_threshold(
        orphan_retention_threshold,
        min_seconds=MIN_RETENTION_SECONDS,
    )
    safe_retain_last = max(1, int(retain_last))

    statements = [
        f"ALTER TABLE {validated_table} EXECUTE optimize(file_size_threshold => '{validated_size}')",
        f"ALTER TABLE {validated_table} EXECUTE optimize_manifests",
        (
            f"ALTER TABLE {validated_table} EXECUTE expire_snapshots("
            f"retention_threshold => '{validated_retention}', retain_last => {safe_retain_last})"
        ),
    ]

    if enable_orphan_cleanup:
        statements.append(
            f"ALTER TABLE {validated_table} EXECUTE remove_orphan_files("
            f"retention_threshold => '{validated_orphan_retention}')"
        )
    else:
        LOGGER.info(
            "Skipping remove_orphan_files for %s (disabled by default; "
            "set ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=true only after verifying isolated table roots).",
            validated_table,
        )

    return statements


def run_table_maintenance(client: TrinoClient, table_name: str) -> None:
    """Run safe maintenance procedures for one Iceberg table."""

    statements = build_maintenance_statements(
        table_name,
        file_size_threshold=os.getenv("ICEBERG_MAINTENANCE_FILE_SIZE_THRESHOLD", "128MB"),
        retention_threshold=os.getenv("ICEBERG_MAINTENANCE_RETENTION_THRESHOLD", "7d"),
        orphan_retention_threshold=os.getenv(
            "ICEBERG_MAINTENANCE_ORPHAN_RETENTION_THRESHOLD",
            "7d",
        ),
        retain_last=_int_env("ICEBERG_MAINTENANCE_RETAIN_LAST", 10),
        enable_orphan_cleanup=_bool_env("ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP", False),
    )

    LOGGER.info("Starting Iceberg maintenance for %s", table_name)
    for statement in statements:
        client.execute_with_retry(statement)
        LOGGER.info("Applied: %s", compact_sql(statement))
    LOGGER.info("Finished Iceberg maintenance for %s", table_name)


def run_once() -> None:
    config = TrinoConfig.from_env(source="fintech-iceberg-maintenance")
    client = TrinoClient(config)
    client.wait_until_ready()

    for table_name in parse_tables():
        run_table_maintenance(client, table_name)


def parse_tables() -> list[str]:
    raw_tables = os.getenv("ICEBERG_MAINTENANCE_TABLES", "iceberg.silver.transactions")
    tables = [table.strip() for table in raw_tables.split(",") if table.strip()]
    if not tables:
        raise ValueError("ICEBERG_MAINTENANCE_TABLES must include at least one table")
    return tables


def validate_table_name(table_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Table must be fully qualified as catalog.schema.table: {table_name!r}"
        )
    for part in parts:
        sql_identifier(part)
    return table_name


def validate_size_threshold(value: str) -> str:
    cleaned = value.strip()
    if not SIZE_PATTERN.fullmatch(cleaned):
        raise ValueError(f"Unsafe or invalid file size threshold: {value!r}")
    return cleaned.upper()


def validate_duration_threshold(value: str) -> str:
    cleaned = value.strip()
    if not DURATION_PATTERN.fullmatch(cleaned):
        raise ValueError(f"Unsafe or invalid duration threshold: {value!r}")
    return cleaned.lower()


def duration_to_seconds(value: str) -> float:
    cleaned = validate_duration_threshold(value)
    match = DURATION_PATTERN.fullmatch(cleaned)
    assert match is not None
    amount = int(match.group(1))
    unit = match.group(2).lower()
    return amount * UNIT_TO_SECONDS[unit]


def validate_retention_threshold(
    value: str,
    *,
    min_seconds: float = MIN_RETENTION_SECONDS,
) -> str:
    """Validate duration syntax and enforce the Trino catalog minimum retention floor."""

    cleaned = validate_duration_threshold(value)
    seconds = duration_to_seconds(cleaned)
    if seconds < min_seconds:
        raise ValueError(
            f"Retention threshold {value!r} ({seconds:.0f}s) is below the catalog "
            f"minimum retention floor of {min_seconds:.0f}s (7d)"
        )
    return cleaned


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Trino-driven Iceberg maintenance")
    parser.add_argument("--once", action="store_true", help="Run one maintenance cycle and exit")
    parser.add_argument("--loop", action="store_true", help="Run continuously")
    return parser.parse_args()


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _bool_env(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        LOGGER.warning("Invalid integer for %s=%r; using default %s", name, value, default)
        return default


def main() -> None:
    args = parse_args()
    configure_logging(os.getenv("LOG_LEVEL", "INFO"))

    loop = args.loop or (
        not args.once and _bool_env("ICEBERG_MAINTENANCE_LOOP", False)
    )
    interval_seconds = max(1, _int_env("ICEBERG_MAINTENANCE_INTERVAL_SECONDS", 3600))

    while True:
        run_once()
        if not loop:
            break
        LOGGER.info("Sleeping %s seconds before next maintenance cycle", interval_seconds)
        time.sleep(interval_seconds)


if __name__ == "__main__":
    main()
