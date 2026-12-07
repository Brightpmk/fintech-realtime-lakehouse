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
            table_state_ttl="1 h",
            restart_attempts=3,
            restart_delay_seconds=5,
            wait_for_job=wait_for_job,
        )

    def test_sql_literal_escapes_single_quotes(self) -> None:
        self.assertEqual(job.sql_literal("topic's-value"), "'topic''s-value'")

    def test_sql_identifier_accepts_and_rejects_names(self) -> None:
        self.assertEqual(job.sql_identifier("iceberg_catalog_1"), "iceberg_catalog_1")
        for value in ("", "1iceberg", "iceberg-rest", "iceberg.gold", "iceberg;drop"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    job.sql_identifier(value)

    def test_normalize_and_discover_pipeline_jars(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            jars_dir = Path(tmp_dir)
            a_jar = jars_dir / "a.jar"
            b_jar = jars_dir / "b.jar"
            a_jar.touch()
            b_jar.touch()

            normalized = job._normalize_pipeline_jars(f"{a_jar};https://repo.example/x.jar")
            self.assertIsNotNone(normalized)
            assert normalized is not None
            self.assertIn(a_jar.resolve().as_uri(), normalized)
            self.assertIn("https://repo.example/x.jar", normalized)

            discovered = job._discover_pipeline_jars(jars_dir)
            self.assertEqual(discovered, ";".join([a_jar.resolve().as_uri(), b_jar.resolve().as_uri()]))

    def test_job_config_from_env_validates_and_does_not_store_hmac_secret(self) -> None:
        secret = "super-secret-hmac-key-0123456789abcdef"
        env = {
            "FLINK_JOB_NAME": "custom-fintech-job",
            "KAFKA_TOPIC": "financial.test",
            "FLINK_PARALLELISM": "0",
            "FLINK_CHECKPOINT_INTERVAL_MS": "100",
            "FLINK_CHECKPOINT_TIMEOUT_MS": "100",
            "FLINK_TABLE_STATE_TTL": "30 min",
            "FLINK_RESTART_ATTEMPTS": "-2",
            "FLINK_RESTART_DELAY_SECONDS": "0",
            "AWS_ACCESS_KEY_ID": "test-key",
            "AWS_SECRET_ACCESS_KEY": "test-secret",
            "PII_HMAC_KEY": secret,
            "FLINK_WAIT_FOR_JOB": "true",
        }

        with patch.dict(os.environ, env, clear=True):
            config = job.JobConfig.from_env()

        self.assertEqual(config.job_name, "custom-fintech-job")
        self.assertEqual(config.source_topic, "financial.test")
        self.assertEqual(config.schema_registry_subject, "financial.test-value")
        self.assertEqual(config.parallelism, 1)
        self.assertEqual(config.checkpoint_interval_ms, 1_000)
        self.assertEqual(config.checkpoint_timeout_ms, 10_000)
        self.assertEqual(config.checkpoint_dir, "s3://flink-checkpoints/kafka-to-iceberg")
        self.assertEqual(config.table_state_ttl, "30 min")
        self.assertEqual(config.restart_attempts, 0)
        self.assertEqual(config.restart_delay_seconds, 1)
        self.assertTrue(config.wait_for_job)
        self.assertNotIn(secret, repr(config))

    def test_pii_hmac_key_validation_and_legacy_fallback(self) -> None:
        base = {"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s"}

        with patch.dict(os.environ, base, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HMAC_KEY environment variable is required"):
                job.JobConfig.from_env()

        with patch.dict(os.environ, {**base, "PII_HMAC_KEY": "too-short"}, clear=True):
            with self.assertRaisesRegex(ValueError, "at least 32 characters"):
                job.JobConfig.from_env()

        with patch.dict(os.environ, {**base, "PII_HASH_SALT": "0123456789abcdef0123456789abcdef"}, clear=True):
            cfg = job.JobConfig.from_env()
            self.assertEqual(cfg.table_state_ttl, "1 h")

    def test_sql_pipeline_registers_udf_validation_upsert_table_and_hides_secret(self) -> None:
        secret = "9f8e7d6c5b4a39281716151413121110"
        fake_env = FakeTableEnv()
        config = self._valid_config()

        with patch.dict(os.environ, {"PII_HMAC_KEY": secret}):
            job.register_udfs(fake_env)
            job.register_kafka_source(fake_env, config)
            job.register_iceberg_catalog_and_tables(fake_env, config)
            job.submit_medallion_inserts(fake_env, config)

        all_sql = "\n".join(fake_env.executed_sql + fake_env.statement_set.inserts)
        self.assertNotIn(secret, all_sql)
        self.assertNotIn("SHA2(", all_sql)
        self.assertNotIn("TUMBLE(", all_sql)

        udf_sql = fake_env.executed_sql[0]
        self.assertIn("hmac_pseudonymize", udf_sql)
        self.assertIn(job.HMAC_UDF_CLASS, udf_sql)

        source_ddl = fake_env.executed_sql[1]
        self.assertIn("kafka_partition INT METADATA FROM 'partition' VIRTUAL", source_ddl)
        self.assertIn("kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL", source_ddl)
        self.assertIn("kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL", source_ddl)
        self.assertIn("AS TIMESTAMP(6)", source_ddl)

        eval_view = fake_env.executed_sql[2]
        for reason in (
            "EMPTY_TRANSACTION_ID",
            "EMPTY_ACCOUNT_ID",
            "EMPTY_DEVICE_ID",
            "INVALID_AMOUNT",
            "UNSUPPORTED_CURRENCY",
            "INVALID_EVENT_TIME_EPOCH_US",
        ):
            self.assertIn(reason, eval_view)

        silver_ddl = fake_env.executed_sql[5]
        self.assertIn("PRIMARY KEY (transaction_id) NOT ENFORCED", silver_ddl)
        self.assertIn("'write.upsert.enabled' = 'true'", silver_ddl)
        self.assertNotIn("PARTITIONED BY", silver_ddl)

        bronze_sql, rejected_sql, silver_sql = fake_env.statement_set.inserts
        self.assertTrue(fake_env.statement_set.executed)
        self.assertFalse(fake_env.statement_set.waited)
        self.assertIn("INSERT INTO iceberg.bronze.transactions", bronze_sql)
        self.assertNotIn("WHERE reject_reason IS NULL", bronze_sql)
        self.assertIn("INSERT INTO iceberg.bronze.transactions_rejected", rejected_sql)
        self.assertIn("WHERE reject_reason IS NOT NULL", rejected_sql)
        self.assertIn("INSERT INTO iceberg.silver.transactions /*+ OPTIONS('upsert-enabled'='true') */", silver_sql)
        self.assertIn("ROW_NUMBER() OVER (", silver_sql)
        self.assertIn("hmac_pseudonymize('ACC-HMAC-', account_id)", silver_sql)
        self.assertIn("hmac_pseudonymize('DEV-HMAC-', device_id)", silver_sql)


if __name__ == "__main__":
    unittest.main()
