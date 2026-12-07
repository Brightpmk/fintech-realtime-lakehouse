"""Run Apache Iceberg table maintenance through Trino.

Executes one deterministic maintenance pass over the configured lakehouse tables:
1. ``optimize(file_size_threshold => ...)`` — compacts small data files and
   materializes/clears merge-on-read equality/position delete files.
2. ``optimize_manifests`` — compacts Iceberg manifest metadata files.
3. ``expire_snapshots(retention_threshold => ..., retain_last => ...)`` — expires
   snapshots older than the catalog safety floor (>= 7d) while keeping recent history.
4. ``remove_orphan_files(retention_threshold => ...)`` — disabled by default
   (``ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=false``). When explicitly enabled,
   a pre-flight storage-isolation check verifies every target table uses an isolated
   per-table root under ``s3://warehouse/<schema>/<table>-.../`` with no legacy
   shared ``write.data.path`` or cross-table overlap before any cleanup runs.
"""

from __future__ import annotations

import logging
import os
import re
import sys

try:
    from storage.trino_client import (
        TrinoClient,
        TrinoConfig,
        compact_sql,
        configure_logging,
        env_bool,
        env_int,
        validate_qualified_table,
    )
except ImportError:
    from trino_client import (  # type: ignore[no-redef]
        TrinoClient,
        TrinoConfig,
        compact_sql,
        configure_logging,
        env_bool,
        env_int,
        validate_qualified_table,
    )

LOGGER = logging.getLogger("iceberg-maintenance")
SIZE_PATTERN = re.compile(r"^([1-9][0-9]*)(B|KB|MB|GB|TB)$", re.IGNORECASE)
DURATION_PATTERN = re.compile(r"^([1-9][0-9]*)(ms|s|m|h|d)$", re.IGNORECASE)

# Matches Trino catalog safety floor in docker/trino/catalog/iceberg.properties.
MIN_RETENTION_SECONDS = 7 * 24 * 3600
UNIT_TO_SECONDS = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}

DEFAULT_TABLES = (
    "iceberg.bronze.transactions,"
    "iceberg.bronze.transactions_rejected,"
    "iceberg.silver.transactions,"
    "iceberg.gold.gold_fraud_alerts,"
    "iceberg.gold.gold_hourly_transaction_metrics"
)
WAREHOUSE_PREFIX = "s3://warehouse/"
UNSAFE_SHARED_PREFIXES = ("s3://warehouse/data/", "s3://flink-checkpoints/")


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

    table = validate_qualified_table(table_name)
    size = validate_size_threshold(file_size_threshold)
    retention = validate_retention_threshold(retention_threshold)
    orphan_retention = validate_retention_threshold(orphan_retention_threshold)
    keep_last = max(1, int(retain_last))

    statements = [
        f"ALTER TABLE {table} EXECUTE optimize(file_size_threshold => '{size}')",
        f"ALTER TABLE {table} EXECUTE optimize_manifests",
        f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention}', retain_last => {keep_last})",
    ]
    if enable_orphan_cleanup:
        statements.append(
            f"ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '{orphan_retention}')"
        )
    else:
        LOGGER.info("Skipping remove_orphan_files for %s (ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=false).", table)
    return statements


def inspect_table_storage_root(
    table_name: str,
    *,
    properties: dict[str, str],
    metadata_files: list[str],
    data_files: list[str],
) -> str:
    """Validate that a table resides in an isolated per-table root safe for orphan cleanup.

    Blocks legacy pre-Phase-1 layouts that share ``s3://warehouse/data/``, define
    external ``write.data.path`` / ``write.metadata.path`` overrides, or store files
    outside ``s3://warehouse/<schema>/<table>.../``.
    """

    _, schema, table = validate_qualified_table(table_name).split(".")
    expected_prefix = f"{WAREHOUSE_PREFIX}{schema}/{table}"

    if not metadata_files:
        raise ValueError(f"Refusing orphan cleanup for {table_name}: no metadata entries found")

    roots: set[str] = set()
    for path in metadata_files:
        if "/metadata/" not in path:
            raise ValueError(f"Refusing orphan cleanup for {table_name}: unexpected metadata path {path!r}")
        root = path.split("/metadata/", 1)[0]
        if any(root.startswith(bad.rstrip("/")) for bad in UNSAFE_SHARED_PREFIXES) or not root.startswith(expected_prefix):
            raise ValueError(
                f"Refusing orphan cleanup for {table_name}: root {root!r} is outside isolated prefix {expected_prefix!r}"
            )
        roots.add(root)

    if len(roots) != 1:
        raise ValueError(f"Refusing orphan cleanup for {table_name}: multiple table roots detected ({sorted(roots)})")
    table_root = next(iter(roots))

    for prop in ("write.data.path", "write.metadata.path"):
        val = properties.get(prop)
        if val and not val.startswith(f"{table_root}/") and val.rstrip("/") != table_root:
            raise ValueError(
                f"Refusing orphan cleanup for {table_name}: unsafe {prop}={val!r} outside table root {table_root!r}"
            )

    for fp in data_files:
        if any(fp.startswith(bad) for bad in UNSAFE_SHARED_PREFIXES) or not fp.startswith(f"{table_root}/"):
            raise ValueError(
                f"Refusing orphan cleanup for {table_name}: data file {fp!r} is outside isolated root {table_root!r}"
            )

    return table_root


def verify_tables_isolated(client: TrinoClient, tables: list[str]) -> dict[str, str]:
    """Inspect all target tables via Trino and verify mutually disjoint storage roots."""

    roots: dict[str, str] = {}
    for table_name in tables:
        cat, schema, table = validate_qualified_table(table_name).split(".")
        props = {
            str(r[0]): str(r[1])
            for r in client.execute(f'SELECT key, value FROM "{cat}"."{schema}"."{table}$properties"').rows
        }
        meta_files = [
            str(r[0])
            for r in client.execute(f'SELECT file FROM "{cat}"."{schema}"."{table}$metadata_log_entries"').rows
        ]
        data_files = [
            str(r[0])
            for r in client.execute(f'SELECT file_path FROM "{cat}"."{schema}"."{table}$files"').rows
        ]
        roots[table_name] = inspect_table_storage_root(
            table_name,
            properties=props,
            metadata_files=meta_files,
            data_files=data_files,
        )

    root_items = list(roots.items())
    for i, (tbl_a, root_a) in enumerate(root_items):
        for tbl_b, root_b in root_items[i + 1 :]:
            if root_a == root_b or root_a.startswith(f"{root_b}/") or root_b.startswith(f"{root_a}/"):
                raise ValueError(
                    f"Refusing orphan cleanup: overlapping storage roots for {tbl_a} ({root_a}) and {tbl_b} ({root_b})"
                )
    return roots


def parse_tables() -> list[str]:
    raw_tables = os.getenv("ICEBERG_MAINTENANCE_TABLES", DEFAULT_TABLES)
    tables = [validate_qualified_table(t.strip()) for t in raw_tables.split(",") if t.strip()]
    if not tables:
        raise ValueError("ICEBERG_MAINTENANCE_TABLES must include at least one table")
    return tables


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


def validate_retention_threshold(value: str, *, min_seconds: float = MIN_RETENTION_SECONDS) -> str:
    cleaned = validate_duration_threshold(value)
    match = DURATION_PATTERN.fullmatch(cleaned)
    assert match is not None
    seconds = int(match.group(1)) * UNIT_TO_SECONDS[match.group(2).lower()]
    if seconds < min_seconds:
        raise ValueError(
            f"Retention threshold {value!r} ({seconds:.0f}s) is below the catalog minimum floor of {min_seconds:.0f}s (7d)"
        )
    return cleaned


def run_once() -> None:
    client = TrinoClient(TrinoConfig.from_env(source="fintech-iceberg-maintenance"))
    client.wait_until_ready()

    tables = parse_tables()
    file_size = os.getenv("ICEBERG_MAINTENANCE_FILE_SIZE_THRESHOLD", "128MB")
    retention = os.getenv("ICEBERG_MAINTENANCE_RETENTION_THRESHOLD", "7d")
    orphan_retention = os.getenv("ICEBERG_MAINTENANCE_ORPHAN_RETENTION_THRESHOLD", "7d")
    retain_last = env_int("ICEBERG_MAINTENANCE_RETAIN_LAST", 10)
    enable_orphan = env_bool("ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP", False)

    if enable_orphan:
        roots = verify_tables_isolated(client, tables)
        LOGGER.info("Verified isolated storage roots for orphan cleanup: %s", roots)

    for table_name in tables:
        statements = build_maintenance_statements(
            table_name,
            file_size_threshold=file_size,
            retention_threshold=retention,
            orphan_retention_threshold=orphan_retention,
            retain_last=retain_last,
            enable_orphan_cleanup=enable_orphan,
        )
        LOGGER.info("Starting Iceberg maintenance for %s", table_name)
        for statement in statements:
            client.execute_with_retry(statement)
            LOGGER.info("Applied: %s", compact_sql(statement))
        LOGGER.info("Finished Iceberg maintenance for %s", table_name)


def main() -> None:
    configure_logging()
    try:
        run_once()
    except Exception as exc:
        LOGGER.error("Iceberg maintenance failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
