import io
import json
import unittest
import urllib.error
from unittest.mock import patch

from storage.trino_client import (
    TrinoClient,
    TrinoConfig,
    TrinoConnectionError,
    TrinoHTTPError,
    TrinoQueryError,
    TrinoTimeoutError,
)
from storage.wait_for_silver import wait_for_silver_rows


class FakeHTTPResponse:
    def __init__(self, payload: dict) -> None:
        self._body = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "FakeHTTPResponse":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


class TrinoClientBehavioralTests(unittest.TestCase):
    def _client(self, *, query_timeout: float = 5.0) -> TrinoClient:
        return TrinoClient(
            TrinoConfig(
                statement_url="http://trino.test:8080/v1/statement",
                user="tester",
                catalog="iceberg",
                poll_interval_seconds=0.01,
                query_timeout_seconds=query_timeout,
            )
        )

    def test_preserves_intermediate_result_pages_when_final_page_has_no_data(self) -> None:
        pages = [
            {
                "id": "q-1",
                "stats": {"state": "QUEUED"},
                "nextUri": "http://trino.test:8080/v1/statement/q-1/1",
            },
            {
                "id": "q-1",
                "columns": [{"name": "cnt", "type": "bigint"}],
                "data": [[42]],
                "stats": {"state": "RUNNING"},
                "nextUri": "http://trino.test:8080/v1/statement/q-1/2",
            },
            {
                "id": "q-1",
                "stats": {"state": "FINISHED"},
            },
        ]

        client = self._client()
        with patch("urllib.request.urlopen", side_effect=[FakeHTTPResponse(p) for p in pages]):
            result = client.execute("SELECT count(*) FROM iceberg.silver.transactions")

        self.assertEqual(result.query_id, "q-1")
        self.assertEqual(result.state, "FINISHED")
        self.assertEqual(result.columns, [{"name": "cnt", "type": "bigint"}])
        self.assertEqual(result.rows, [[42]])

    def test_accumulates_rows_across_multiple_intermediate_pages(self) -> None:
        pages = [
            {
                "id": "q-multi",
                "columns": [{"name": "id", "type": "varchar"}],
                "data": [["tx-1"]],
                "stats": {"state": "RUNNING"},
                "nextUri": "http://trino.test:8080/v1/statement/q-multi/1",
            },
            {
                "id": "q-multi",
                "data": [["tx-2"], ["tx-3"]],
                "stats": {"state": "RUNNING"},
                "nextUri": "http://trino.test:8080/v1/statement/q-multi/2",
            },
            {
                "id": "q-multi",
                "stats": {"state": "FINISHED"},
            },
        ]

        client = self._client()
        with patch("urllib.request.urlopen", side_effect=[FakeHTTPResponse(p) for p in pages]):
            result = client.execute("SELECT transaction_id FROM iceberg.silver.transactions")

        self.assertEqual(result.rows, [["tx-1"], ["tx-2"], ["tx-3"]])

    def test_raises_trino_query_error_on_intermediate_sql_error(self) -> None:
        pages = [
            {
                "id": "q-err",
                "stats": {"state": "QUEUED"},
                "nextUri": "http://trino.test:8080/v1/statement/q-err/1",
            },
            {
                "id": "q-err",
                "stats": {"state": "FAILED"},
                "error": {
                    "errorName": "TABLE_NOT_FOUND",
                    "errorCode": 1,
                    "message": "Table 'iceberg.silver.transactions' does not exist",
                },
            },
        ]

        client = self._client()
        with patch("urllib.request.urlopen", side_effect=[FakeHTTPResponse(p) for p in pages]):
            with self.assertRaises(TrinoQueryError) as ctx:
                client.execute("SELECT count(*) FROM iceberg.silver.transactions")

        self.assertEqual(ctx.exception.error_name, "TABLE_NOT_FOUND")
        self.assertIn("does not exist", ctx.exception.message)

    def test_raises_connection_error_on_503_and_http_error_on_400(self) -> None:
        client = self._client()

        http_503 = urllib.error.HTTPError(
            url="http://trino.test:8080/v1/statement",
            code=503,
            msg="Service Unavailable",
            hdrs=None,
            fp=io.BytesIO(b"starting up"),
        )
        with patch("urllib.request.urlopen", side_effect=http_503):
            with self.assertRaises(TrinoConnectionError):
                client.execute("SELECT 1")

        http_400 = urllib.error.HTTPError(
            url="http://trino.test:8080/v1/statement",
            code=400,
            msg="Bad Request",
            hdrs=None,
            fp=io.BytesIO(b"bad header"),
        )
        with patch("urllib.request.urlopen", side_effect=http_400):
            with self.assertRaises(TrinoHTTPError) as ctx:
                client.execute("SELECT 1")
        self.assertEqual(ctx.exception.status_code, 400)

    def test_raises_timeout_error_when_polling_exceeds_deadline(self) -> None:
        client = self._client(query_timeout=0.05)

        def endless_page(*_args, **_kwargs):
            return FakeHTTPResponse(
                {
                    "id": "q-slow",
                    "stats": {"state": "RUNNING"},
                    "nextUri": "http://trino.test:8080/v1/statement/q-slow/next",
                }
            )

        with patch("urllib.request.urlopen", side_effect=endless_page):
            with self.assertRaises(TrinoTimeoutError):
                client.execute("SELECT count(*) FROM iceberg.silver.transactions")

    def test_wait_for_silver_distinguishes_unavailable_missing_zero_and_ready(self) -> None:
        client = self._client()

        responses = [
            TrinoConnectionError("connection refused"),
            TrinoQueryError("TABLE_NOT_FOUND", "Table does not exist"),
            FakeHTTPResponse({"id": "q1", "data": [[0]], "stats": {"state": "FINISHED"}}),
            FakeHTTPResponse(
                {
                    "id": "q2",
                    "data": [[6]],
                    "stats": {"state": "RUNNING"},
                    "nextUri": "http://trino.test:8080/v1/statement/q2/done",
                }
            ),
            FakeHTTPResponse({"id": "q2", "stats": {"state": "FINISHED"}}),
        ]

        def fake_urlopen(*_args, **_kwargs):
            nxt = responses.pop(0)
            if isinstance(nxt, Exception):
                if isinstance(nxt, TrinoConnectionError):
                    raise urllib.error.URLError("refused")
                return FakeHTTPResponse(
                    {
                        "id": "q-missing",
                        "stats": {"state": "FAILED"},
                        "error": {"errorName": nxt.error_name, "message": nxt.message},
                    }
                )
            return nxt

        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            count = wait_for_silver_rows(
                client,
                min_rows=1,
                timeout_seconds=5.0,
                poll_interval_seconds=0.01,
            )

        self.assertEqual(count, 6)

    def test_wait_for_silver_fails_fast_on_non_retryable_sql_error(self) -> None:
        client = self._client()
        syntax_err = FakeHTTPResponse(
            {
                "id": "q-bad",
                "stats": {"state": "FAILED"},
                "error": {"errorName": "SYNTAX_ERROR", "message": "mismatched input"},
            }
        )
        with patch("urllib.request.urlopen", return_value=syntax_err):
            with self.assertRaises(TrinoQueryError) as ctx:
                wait_for_silver_rows(
                    client,
                    min_rows=1,
                    timeout_seconds=5.0,
                    poll_interval_seconds=0.01,
                )
        self.assertEqual(ctx.exception.error_name, "SYNTAX_ERROR")

    def test_wait_for_silver_times_out_with_zero_rows_diagnostics(self) -> None:
        client = self._client()

        def zero_rows(*_args, **_kwargs):
            return FakeHTTPResponse({"id": "q-zero", "data": [[0]], "stats": {"state": "FINISHED"}})

        with patch("urllib.request.urlopen", side_effect=zero_rows):
            with self.assertRaisesRegex(TimeoutError, "query succeeded with 0 row"):
                wait_for_silver_rows(
                    client,
                    min_rows=1,
                    timeout_seconds=0.08,
                    poll_interval_seconds=0.02,
                )


if __name__ == "__main__":
    unittest.main()
