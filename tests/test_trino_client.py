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

    def __exit__(self, *_args) -> None:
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

    def test_accumulates_intermediate_pages_when_final_page_has_no_data(self) -> None:
        pages = [
            {"id": "q-1", "stats": {"state": "QUEUED"}, "nextUri": "http://trino.test:8080/v1/statement/q-1/1"},
            {"id": "q-1", "columns": [{"name": "id", "type": "varchar"}], "data": [["tx-1"]], "stats": {"state": "RUNNING"}, "nextUri": "http://trino.test:8080/v1/statement/q-1/2"},
            {"id": "q-1", "data": [["tx-2"], ["tx-3"]], "stats": {"state": "RUNNING"}, "nextUri": "http://trino.test:8080/v1/statement/q-1/3"},
            {"id": "q-1", "stats": {"state": "FINISHED"}},
        ]
        with patch("urllib.request.urlopen", side_effect=[FakeHTTPResponse(p) for p in pages]):
            result = self._client().execute("SELECT transaction_id FROM iceberg.silver.transactions")
        self.assertEqual((result.query_id, result.state), ("q-1", "FINISHED"))
        self.assertEqual(result.rows, [["tx-1"], ["tx-2"], ["tx-3"]])

    def test_raises_trino_query_error_on_intermediate_sql_error(self) -> None:
        pages = [
            {"id": "q-err", "stats": {"state": "QUEUED"}, "nextUri": "http://trino.test:8080/v1/statement/q-err/1"},
            {"id": "q-err", "stats": {"state": "FAILED"}, "error": {"errorName": "TABLE_NOT_FOUND", "message": "missing table"}},
        ]
        with patch("urllib.request.urlopen", side_effect=[FakeHTTPResponse(p) for p in pages]):
            with self.assertRaises(TrinoQueryError) as ctx:
                self._client().execute("SELECT count(*) FROM iceberg.silver.transactions")
        self.assertEqual(ctx.exception.error_name, "TABLE_NOT_FOUND")

    def test_raises_connection_error_on_503_and_http_error_on_400(self) -> None:
        client = self._client()
        with patch("urllib.request.urlopen", side_effect=urllib.error.HTTPError("http://trino", 503, "Unavailable", None, io.BytesIO(b"starting"))):
            with self.assertRaises(TrinoConnectionError):
                client.execute("SELECT 1")
        with patch("urllib.request.urlopen", side_effect=urllib.error.HTTPError("http://trino", 400, "Bad Request", None, io.BytesIO(b"bad"))):
            with self.assertRaises(TrinoHTTPError) as ctx:
                client.execute("SELECT 1")
        self.assertEqual(ctx.exception.status_code, 400)

    def test_raises_timeout_error_when_polling_exceeds_deadline(self) -> None:
        page = {"id": "q-slow", "stats": {"state": "RUNNING"}, "nextUri": "http://trino.test:8080/v1/statement/q-slow/next"}
        with patch("urllib.request.urlopen", side_effect=lambda *_a, **_kw: FakeHTTPResponse(page)):
            with self.assertRaises(TrinoTimeoutError):
                self._client(query_timeout=0.05).execute("SELECT 1")

    def test_wait_for_silver_handles_unavailable_missing_zero_ready_and_fail_fast(self) -> None:
        client = self._client()
        responses = [
            urllib.error.URLError("refused"),
            FakeHTTPResponse({"id": "q0", "stats": {"state": "FAILED"}, "error": {"errorName": "TABLE_NOT_FOUND", "message": "missing"}}),
            FakeHTTPResponse({"id": "q1", "data": [[0]], "stats": {"state": "FINISHED"}}),
            FakeHTTPResponse({"id": "q2", "data": [[6]], "stats": {"state": "RUNNING"}, "nextUri": "http://trino/done"}),
            FakeHTTPResponse({"id": "q2", "stats": {"state": "FINISHED"}}),
        ]

        def fake_urlopen(*_a, **_kw):
            nxt = responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            self.assertEqual(wait_for_silver_rows(client, min_rows=1, timeout_seconds=5.0, poll_interval_seconds=0.01), 6)

        syntax_err = FakeHTTPResponse({"id": "q-bad", "stats": {"state": "FAILED"}, "error": {"errorName": "SYNTAX_ERROR", "message": "bad"}})
        with patch("urllib.request.urlopen", return_value=syntax_err):
            with self.assertRaises(TrinoQueryError) as ctx:
                wait_for_silver_rows(client, min_rows=1, timeout_seconds=5.0, poll_interval_seconds=0.01)
        self.assertEqual(ctx.exception.error_name, "SYNTAX_ERROR")

        with patch("urllib.request.urlopen", side_effect=lambda *_a, **_kw: FakeHTTPResponse({"id": "q-z", "data": [[0]], "stats": {"state": "FINISHED"}})):
            with self.assertRaisesRegex(TimeoutError, "query succeeded with 0 row"):
                wait_for_silver_rows(client, min_rows=1, timeout_seconds=0.08, poll_interval_seconds=0.02)


if __name__ == "__main__":
    unittest.main()
