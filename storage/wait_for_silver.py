"""Wait until Silver Iceberg rows are committed and queryable via Trino."""

from __future__ import annotations

import logging
import os
import sys
import time

try:
    from storage.trino_client import (
        TrinoClient,
        TrinoConfig,
        TrinoConnectionError,
        TrinoHTTPError,
        TrinoQueryError,
        TrinoTimeoutError,
        sql_identifier,
    )
except ImportError:
    from trino_client import (  # type: ignore[no-redef]
        TrinoClient,
        TrinoConfig,
        TrinoConnectionError,
        TrinoHTTPError,
        TrinoQueryError,
        TrinoTimeoutError,
        sql_identifier,
    )

LOGGER = logging.getLogger("wait-for-silver")
RETRYABLE_QUERY_ERRORS = {"TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND"}


def validate_qualified_table(table_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Table must be fully qualified as catalog.schema.table: {table_name!r}"
        )
    for part in parts:
        sql_identifier(part)
    return table_name


def wait_for_silver_rows(
    client: TrinoClient,
    *,
    table_name: str = "iceberg.silver.transactions",
    min_rows: int = 1,
    timeout_seconds: float = 1800.0,
    poll_interval_seconds: float = 5.0,
) -> int:
    """Poll Trino until ``table_name`` contains at least ``min_rows`` committed rows.

    Explicitly distinguishes between:
    - Trino being temporarily unreachable / HTTP errors (retries until timeout)
    - Table/schema not yet initialized (retries until timeout)
    - Non-retryable SQL execution errors (fails immediately)
    - Successful query returning fewer than ``min_rows`` rows (retries until timeout)
    """

    qualified_table = validate_qualified_table(table_name)
    required_rows = max(1, min_rows)
    deadline = time.monotonic() + max(0.1, timeout_seconds)
    last_status = "no attempts completed"

    LOGGER.info(
        "Waiting for %s to have at least %s committed row(s) (timeout=%.0fs)...",
        qualified_table,
        required_rows,
        timeout_seconds,
    )

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"Timed out waiting for {qualified_table} to reach >= {required_rows} row(s) "
                f"after {timeout_seconds:.0f}s (last status: {last_status})"
            )

        try:
            result = client.execute(
                f"SELECT count(*) FROM {qualified_table}",
                query_timeout_seconds=min(client.config.query_timeout_seconds, remaining),
            )
            if not result.rows or not result.rows[0]:
                raise TrinoQueryError(
                    error_name="EMPTY_AGGREGATE_RESULT",
                    message=f"COUNT(*) query against {qualified_table} returned no rows",
                    query_id=result.query_id,
                )

            row_count = int(result.rows[0][0])
            if row_count >= required_rows:
                LOGGER.info("Silver ready: %s has %s committed row(s).", qualified_table, row_count)
                return row_count

            last_status = f"query succeeded with {row_count} row(s), need >= {required_rows}"
            LOGGER.info(
                "%s currently has %s row(s) (need >= %s); retrying in %.1fs...",
                qualified_table,
                row_count,
                required_rows,
                poll_interval_seconds,
            )
        except (TrinoConnectionError, TrinoHTTPError, TrinoTimeoutError) as exc:
            last_status = f"Trino unavailable: {exc}"
            LOGGER.warning("Trino unavailable (%s); retrying in %.1fs...", exc, poll_interval_seconds)
        except TrinoQueryError as exc:
            if exc.error_name in RETRYABLE_QUERY_ERRORS:
                last_status = f"table not initialized yet ({exc.error_name}: {exc.message})"
                LOGGER.info(
                    "Silver table not ready yet (%s); retrying in %.1fs...",
                    exc.error_name,
                    poll_interval_seconds,
                )
            else:
                LOGGER.error("Non-retryable Trino SQL error while checking %s: %s", qualified_table, exc)
                raise

        sleep_for = min(poll_interval_seconds, max(0.0, deadline - time.monotonic()))
        if sleep_for > 0:
            time.sleep(sleep_for)


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        LOGGER.warning("Invalid integer for %s=%r; using default %s", name, raw, default)
        return default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        LOGGER.warning("Invalid float for %s=%r; using default %s", name, raw, default)
        return default


def main() -> None:
    logging.basicConfig(
        level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = TrinoConfig.from_env(source="fintech-wait-for-silver")
    client = TrinoClient(config)

    table_name = os.getenv("SILVER_TABLE", "iceberg.silver.transactions")
    min_rows = max(1, _int_env("DBT_SILVER_MIN_ROWS", 1))
    timeout_seconds = max(1.0, _float_env("DBT_SILVER_WAIT_TIMEOUT_SECONDS", 1800.0))
    poll_interval_seconds = max(0.5, _float_env("DBT_SILVER_POLL_INTERVAL_SECONDS", 5.0))

    try:
        wait_for_silver_rows(
            client,
            table_name=table_name,
            min_rows=min_rows,
            timeout_seconds=timeout_seconds,
            poll_interval_seconds=poll_interval_seconds,
        )
    except Exception as exc:
        LOGGER.error("Silver readiness check failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
