"""Minimal stdlib HTTP client for Trino's /v1/statement protocol.

Shared by storage initialization, Silver readiness checks, maintenance scripts,
and smoke tests so all callers handle pagination, row accumulation, SQL errors,
and timeouts consistently without requiring external Python packages.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

LOGGER = logging.getLogger("fintech.trino-client")


class TrinoError(RuntimeError):
    """Base exception for Trino statement execution failures."""


class TrinoConnectionError(TrinoError):
    """Raised when Trino cannot be reached or times out on HTTP I/O."""


class TrinoHTTPError(TrinoError):
    """Raised when Trino responds with a non-2xx HTTP status code."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(f"Trino HTTP {status_code}: {message}")
        self.status_code = status_code


class TrinoQueryError(TrinoError):
    """Raised when Trino reports a SQL execution error or failed query state."""

    def __init__(
        self,
        error_name: str,
        message: str,
        error_code: int | None = None,
        query_id: str | None = None,
    ) -> None:
        super().__init__(f"{error_name}: {message}")
        self.error_name = error_name
        self.error_code = error_code
        self.message = message
        self.query_id = query_id


class TrinoTimeoutError(TrinoError):
    """Raised when polling a Trino statement exceeds the configured timeout."""


@dataclass(frozen=True)
class TrinoResult:
    """Accumulated result of a completed Trino SQL statement."""

    columns: list[dict[str, Any]] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    query_id: str | None = None
    state: str | None = None


@dataclass(frozen=True)
class TrinoConfig:
    """Connection and retry settings for the Trino REST client."""

    statement_url: str = "http://localhost:8080/v1/statement"
    user: str = "admin"
    catalog: str = "iceberg"
    source: str = "fintech-lakehouse"
    request_timeout_seconds: float = 30.0
    query_timeout_seconds: float = 300.0
    poll_interval_seconds: float = 0.1
    ready_retry_attempts: int = 30
    ready_retry_delay_seconds: float = 2.0
    statement_retry_attempts: int = 5
    statement_retry_delay_seconds: float = 2.0

    @classmethod
    def from_env(
        cls,
        *,
        source: str = "fintech-lakehouse",
        ready_attempts_env: str = "TRINO_READY_RETRY_ATTEMPTS",
        ready_delay_env: str = "TRINO_READY_RETRY_DELAY_SECONDS",
        stmt_attempts_env: str = "TRINO_STATEMENT_RETRY_ATTEMPTS",
        stmt_delay_env: str = "TRINO_STATEMENT_RETRY_DELAY_SECONDS",
    ) -> "TrinoConfig":
        return cls(
            statement_url=os.getenv("TRINO_STATEMENT_URL", cls.statement_url),
            user=os.getenv("TRINO_USER", cls.user),
            catalog=os.getenv("TRINO_CATALOG", cls.catalog),
            source=source,
            request_timeout_seconds=max(
                1.0,
                _env_float("TRINO_REQUEST_TIMEOUT_SECONDS", cls.request_timeout_seconds),
            ),
            query_timeout_seconds=max(
                1.0,
                _env_float("TRINO_QUERY_TIMEOUT_SECONDS", cls.query_timeout_seconds),
            ),
            poll_interval_seconds=max(
                0.01,
                _env_float("TRINO_POLL_INTERVAL_SECONDS", cls.poll_interval_seconds),
            ),
            ready_retry_attempts=max(
                1,
                _env_int(ready_attempts_env, cls.ready_retry_attempts),
            ),
            ready_retry_delay_seconds=max(
                0.1,
                _env_float(ready_delay_env, cls.ready_retry_delay_seconds),
            ),
            statement_retry_attempts=max(
                1,
                _env_int(stmt_attempts_env, cls.statement_retry_attempts),
            ),
            statement_retry_delay_seconds=max(
                0.1,
                _env_float(stmt_delay_env, cls.statement_retry_delay_seconds),
            ),
        )


class TrinoClient:
    """Executes SQL statements over Trino's HTTP statement protocol."""

    def __init__(self, config: TrinoConfig) -> None:
        self.config = config

    def execute(
        self,
        sql: str,
        *,
        query_timeout_seconds: float | None = None,
    ) -> TrinoResult:
        """Execute one SQL statement and accumulate rows across all nextUri pages."""

        timeout = (
            self.config.query_timeout_seconds
            if query_timeout_seconds is None
            else max(0.1, query_timeout_seconds)
        )
        deadline = time.monotonic() + timeout

        response = self._request(self.config.statement_url, sql.encode("utf-8"))
        self._raise_for_trino_error(response)

        columns: list[dict[str, Any]] = list(response.get("columns") or [])
        rows: list[list[Any]] = list(response.get("data") or [])
        query_id: str | None = response.get("id")
        state: str | None = _extract_state(response)

        next_uri = response.get("nextUri")
        while next_uri:
            if time.monotonic() >= deadline:
                raise TrinoTimeoutError(
                    f"Trino query {query_id or 'unknown'} timed out after {timeout:.1f}s "
                    f"(last state={state or 'UNKNOWN'})"
                )
            time.sleep(self.config.poll_interval_seconds)
            response = self._request(next_uri)
            self._raise_for_trino_error(response)

            if response.get("columns"):
                columns = list(response["columns"])
            if response.get("data"):
                rows.extend(response["data"])
            if response.get("id"):
                query_id = response["id"]
            state = _extract_state(response) or state
            next_uri = response.get("nextUri")

        return TrinoResult(columns=columns, rows=rows, query_id=query_id, state=state)

    def execute_with_retry(self, sql: str) -> TrinoResult:
        """Execute a statement with bounded retries for startup or transient errors."""

        last_error: Exception | None = None
        for attempt in range(1, self.config.statement_retry_attempts + 1):
            try:
                return self.execute(sql)
            except TrinoError as exc:
                last_error = exc
                LOGGER.warning(
                    "Trino statement failed on attempt %s/%s: %s",
                    attempt,
                    self.config.statement_retry_attempts,
                    exc,
                )
                if attempt < self.config.statement_retry_attempts:
                    time.sleep(self.config.statement_retry_delay_seconds)
        raise TrinoError(
            f"Trino statement failed after {self.config.statement_retry_attempts} attempt(s)"
        ) from last_error

    def wait_until_ready(self) -> None:
        """Poll Trino until the configured Iceberg catalog is queryable."""

        catalog = sql_identifier(self.config.catalog)
        last_error: Exception | None = None
        for attempt in range(1, self.config.ready_retry_attempts + 1):
            try:
                self.execute(f"SHOW SCHEMAS FROM {catalog}")
                LOGGER.info("Trino catalog '%s' is ready.", catalog)
                return
            except TrinoError as exc:
                last_error = exc
                LOGGER.warning(
                    "Waiting for Trino catalog '%s' (%s/%s): %s",
                    catalog,
                    attempt,
                    self.config.ready_retry_attempts,
                    exc,
                )
                if attempt < self.config.ready_retry_attempts:
                    time.sleep(self.config.ready_retry_delay_seconds)
        raise TrinoConnectionError(
            f"Trino catalog '{catalog}' did not become ready after "
            f"{self.config.ready_retry_attempts} attempt(s)"
        ) from last_error

    def _request(self, url: str, data: bytes | None = None) -> dict[str, Any]:
        headers = {
            "X-Trino-User": self.config.user,
            "X-Trino-Catalog": self.config.catalog,
            "X-Trino-Source": self.config.source,
        }
        if data is not None:
            headers["Content-Type"] = "text/plain"

        req = urllib.request.Request(
            url,
            data=data,
            headers=headers,
            method="POST" if data is not None else "GET",
        )
        try:
            with urllib.request.urlopen(
                req,
                timeout=self.config.request_timeout_seconds,
            ) as resp:
                raw_body = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace").strip()
            if exc.code in {502, 503, 504}:
                raise TrinoConnectionError(f"Trino unavailable (HTTP {exc.code}): {body}") from exc
            raise TrinoHTTPError(exc.code, body) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TrinoConnectionError(f"Unable to reach Trino at {url}: {exc}") from exc

        try:
            payload = json.loads(raw_body)
        except json.JSONDecodeError as exc:
            raise TrinoError(f"Invalid JSON payload from Trino at {url}: {exc}") from exc

        if not isinstance(payload, dict):
            raise TrinoError(f"Unexpected Trino response type: {type(payload).__name__}")
        return payload

    @staticmethod
    def _raise_for_trino_error(response: dict[str, Any]) -> None:
        query_id = response.get("id")
        error = response.get("error")
        if error:
            raise TrinoQueryError(
                error_name=str(error.get("errorName") or "UNKNOWN"),
                message=str(error.get("message") or "Unknown Trino error"),
                error_code=error.get("errorCode"),
                query_id=query_id,
            )

        state = _extract_state(response)
        if state in {"FAILED", "CANCELED"}:
            raise TrinoQueryError(
                error_name=state,
                message=f"Trino query ended in state {state} without error details",
                query_id=query_id,
            )


def compact_sql(sql: str) -> str:
    """Collapse whitespace for concise log messages."""

    return " ".join(sql.split())


def sql_identifier(value: str) -> str:
    """Validate an unquoted SQL identifier consisting of ASCII alphanumerics and underscores."""

    if not value or not value.replace("_", "").isalnum() or value[0].isdigit():
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return value


def _extract_state(response: dict[str, Any]) -> str | None:
    stats = response.get("stats")
    if isinstance(stats, dict) and stats.get("state"):
        return str(stats["state"])
    return None


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        LOGGER.warning("Invalid integer for %s=%r; using default %s", name, raw, default)
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        LOGGER.warning("Invalid float for %s=%r; using default %s", name, raw, default)
        return default
