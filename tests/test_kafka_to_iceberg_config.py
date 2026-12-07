import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from streaming.jobs import kafka_to_iceberg as job


class FakeStatementSet:
    def __init__(self) -> None:
        self.inserts: list[str] = []
        self.executed = False
        self.waited = False

    def add_insert_sql(self, sql: str) -> None:
        self.inserts.append(sql)

    def execute(self) -> "FakeStatementSet":
        self.executed = True
        return self

    def wait(self) -> None:
        self.waited = True


class FakeTableEnv:
    def __init__(self) -> None:
        self.executed_sql: list[str] = []
        self.statement_set = FakeStatementSet()

    def execute_sql(self, sql: str) -> None:
        self.executed_sql.append(sql)

    def create_statement_set(self) -> FakeStatementSet:
        return self.statement_set


class KafkaToIcebergConfigTests(unittest.TestCase):
    def _valid_config(self, *, wait_for_job: bool = False) -> job.JobConfig:
        return job.JobConfig(
            job_name="fintech-kafka-to-iceberg",
            kafka_bootstrap_servers="kafka:29092",
            schema_registry_url="http://schema-registry:8081",
            iceberg_rest_uri="http://iceberg-rest:8181",
            s3_endpoint="http://minio:9000",
            s3_access_key_id="test-key",
            s3_secret_access_key="test-secret",
            pii_hash_salt="0123456789abcdef0123456789abcdef",
            dedup_window_minutes=1,
            watermark_lateness_seconds=5,
            wait_for_job=wait_for_job,
        )

    def test_sql_literal_escapes_single_quotes(self) -> None:
        self.assertEqual(job.sql_literal("topic's-value"), "'topic''s-value'")

    def test_sql_identifier_accepts_safe_names(self) -> None:
        self.assertEqual(job.sql_identifier("iceberg_catalog_1"), "iceberg_catalog_1")

    def test_sql_identifier_rejects_unsafe_names(self) -> None:
        for value in ("", "1iceberg", "iceberg-rest", "iceberg.gold", "iceberg;drop"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    job.sql_identifier(value)

    def test_normalize_pipeline_jars_accepts_paths_and_uris(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            jar_path = Path(tmp_dir) / "flink-connector.jar"
            jar_path.touch()

            normalized = job._normalize_pipeline_jars(
                f"{jar_path};https://repo.example/flink-iceberg.jar"
            )

        self.assertIsNotNone(normalized)
        assert normalized is not None
        self.assertIn(jar_path.resolve().as_uri(), normalized)
        self.assertIn("https://repo.example/flink-iceberg.jar", normalized)

    def test_discover_pipeline_jars_scans_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            jars_dir = Path(tmp_dir)
            first_jar = jars_dir / "a.jar"
            second_jar = jars_dir / "b.jar"
            first_jar.touch()
            second_jar.touch()

            discovered = job._discover_pipeline_jars(jars_dir)

        self.assertIsNotNone(discovered)
        assert discovered is not None
        self.assertEqual(
            discovered,
            ";".join([first_jar.resolve().as_uri(), second_jar.resolve().as_uri()]),
        )

    def test_job_config_from_env_clamps_operational_values(self) -> None:
        env = {
            "FLINK_JOB_NAME": "custom-fintech-job",
            "KAFKA_TOPIC": "financial.test",
            "DEDUP_WINDOW_MINUTES": "0",
            "WATERMARK_LATENESS_SECONDS": "-20",
            "FLINK_PARALLELISM": "0",
            "FLINK_CHECKPOINT_INTERVAL_MS": "100",
            "FLINK_CHECKPOINT_TIMEOUT_MS": "100",
            "FLINK_TABLE_STATE_TTL": "42 min",
            "FLINK_SOURCE_IDLE_TIMEOUT": "15 s",
            "AWS_ACCESS_KEY_ID": "test-key",
            "AWS_SECRET_ACCESS_KEY": "test-secret",
            "PII_HASH_SALT": "0123456789abcdef0123456789abcdef",
            "FLINK_WAIT_FOR_JOB": "true",
        }

        with patch.dict(os.environ, env, clear=True):
            config = job.JobConfig.from_env()

        self.assertEqual(config.job_name, "custom-fintech-job")
        self.assertEqual(config.source_topic, "financial.test")
        self.assertEqual(config.schema_registry_subject, "financial.test-value")
        self.assertEqual(config.dedup_window_minutes, 1)
        self.assertEqual(config.watermark_lateness_seconds, 0)
        self.assertEqual(config.parallelism, 1)
        self.assertEqual(config.checkpoint_interval_ms, 1_000)
        self.assertEqual(config.checkpoint_timeout_ms, 10_000)
        self.assertEqual(config.checkpoint_dir, "s3://flink-checkpoints/kafka-to-iceberg")
        self.assertEqual(config.table_state_ttl, "42 min")
        self.assertEqual(config.source_idle_timeout, "15 s")
        self.assertTrue(config.wait_for_job)

    def test_default_state_ttl_calculation(self) -> None:
        env = {
            "DEDUP_WINDOW_MINUTES": "1",
            "WATERMARK_LATENESS_SECONDS": "20",
            "AWS_ACCESS_KEY_ID": "test-key",
            "AWS_SECRET_ACCESS_KEY": "test-secret",
            "PII_HASH_SALT": "0123456789abcdef0123456789abcdef",
        }
        with patch.dict(os.environ, env, clear=True):
            config = job.JobConfig.from_env()
        self.assertEqual(config.table_state_ttl, "7 min")

    def test_pii_hash_salt_validation(self) -> None:
        base_env = {
            "AWS_ACCESS_KEY_ID": "test-key",
            "AWS_SECRET_ACCESS_KEY": "test-secret",
        }

        with patch.dict(os.environ, base_env, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HASH_SALT environment variable is required"):
                job.JobConfig.from_env()

        env_short = {**base_env, "PII_HASH_SALT": "0123456789abcdef0123456789abcde"}
        with patch.dict(os.environ, env_short, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HASH_SALT must be at least 32 hex characters"):
                job.JobConfig.from_env()

        env_non_hex = {**base_env, "PII_HASH_SALT": "0123456789abcdef0123456789abcdeg"}
        with patch.dict(os.environ, env_non_hex, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HASH_SALT must be at least 32 hex characters"):
                job.JobConfig.from_env()

    def test_register_kafka_source_and_catalog_execute_expected_sql(self) -> None:
        fake_env = FakeTableEnv()
        config = self._valid_config()

        job.register_kafka_source(fake_env, config)
        job.register_iceberg_catalog_and_tables(fake_env, config)

        self.assertEqual(len(fake_env.executed_sql), 4)
        source_ddl, valid_view, invalid_view, catalog_ddl = fake_env.executed_sql

        self.assertIn("CREATE TABLE financial_transactions_raw", source_ddl)
        self.assertIn("'properties.bootstrap.servers' = 'kafka:29092'", source_ddl)
        self.assertIn("WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND", source_ddl)
        self.assertIn("CREATE TEMPORARY VIEW financial_transactions_valid", valid_view)
        self.assertIn("CREATE TEMPORARY VIEW financial_transactions_invalid", invalid_view)
        self.assertIn("CREATE CATALOG iceberg WITH", catalog_ddl)
        self.assertIn("'warehouse' = 's3://warehouse/'", catalog_ddl)

    def test_submit_medallion_inserts_routes_three_sinks_detached_by_default(self) -> None:
        fake_env = FakeTableEnv()
        config = self._valid_config(wait_for_job=False)

        job.submit_medallion_inserts(fake_env, config)

        self.assertTrue(fake_env.statement_set.executed)
        self.assertFalse(fake_env.statement_set.waited)
        self.assertEqual(len(fake_env.statement_set.inserts), 3)
        bronze_sql, rejected_sql, silver_sql = fake_env.statement_set.inserts

        self.assertIn("INSERT INTO iceberg.bronze.transactions", bronze_sql)
        self.assertIn("FROM financial_transactions_valid", bronze_sql)
        self.assertIn("INSERT INTO iceberg.bronze.transactions_rejected", rejected_sql)
        self.assertIn("FROM financial_transactions_invalid", rejected_sql)
        self.assertIn("INSERT INTO iceberg.silver.transactions", silver_sql)
        self.assertIn("GROUP BY window_start, window_end, transaction_id", silver_sql)


if __name__ == "__main__":
    unittest.main()
