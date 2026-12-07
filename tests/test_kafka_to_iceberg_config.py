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

    def add_insert_sql(self, sql: str) -> None:
        self.inserts.append(sql)

    def execute(self) -> "FakeStatementSet":
        self.executed = True
        return self


class FakeTableEnv:
    def __init__(self) -> None:
        self.executed_sql: list[str] = []
        self.statement_set = FakeStatementSet()

    def execute_sql(self, sql: str) -> None:
        self.executed_sql.append(sql)

    def create_statement_set(self) -> FakeStatementSet:
        return self.statement_set


class KafkaToIcebergConfigTests(unittest.TestCase):
    def _valid_config(self) -> job.JobConfig:
        return job.JobConfig(
            kafka_bootstrap_servers="kafka:29092",
            schema_registry_url="http://schema-registry:8081",
            iceberg_rest_uri="http://iceberg-rest:8181",
            s3_endpoint="http://minio:9000",
            s3_access_key_id="test-key",
            s3_secret_access_key="test-secret",
        )

    def test_sql_helpers_and_jar_discovery(self) -> None:
        self.assertEqual(job.sql_literal("topic's-value"), "'topic''s-value'")
        self.assertEqual(job.sql_identifier("iceberg_catalog_1"), "iceberg_catalog_1")
        for bad in ("", "1iceberg", "iceberg-rest", "iceberg.gold", "iceberg;drop"):
            with self.assertRaises(ValueError):
                job.sql_identifier(bad)

        with tempfile.TemporaryDirectory() as tmp_dir:
            jars_dir = Path(tmp_dir)
            a_jar, b_jar = jars_dir / "a.jar", jars_dir / "b.jar"
            a_jar.touch()
            b_jar.touch()
            normalized = job._normalize_pipeline_jars(f"{a_jar};https://repo.example/x.jar")
            self.assertEqual(normalized, f"{a_jar.resolve().as_uri()};https://repo.example/x.jar")
            self.assertEqual(job._discover_pipeline_jars(jars_dir), ";".join([a_jar.resolve().as_uri(), b_jar.resolve().as_uri()]))

    def test_job_config_from_env_validates_hmac_key_strictly_without_storing_secret(self) -> None:
        base = {"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s"}
        with patch.dict(os.environ, base, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HMAC_KEY environment variable is required"):
                job.JobConfig.from_env()
        with patch.dict(os.environ, {**base, "PII_HMAC_KEY": "too-short"}, clear=True):
            with self.assertRaisesRegex(ValueError, "at least 32 characters"):
                job.JobConfig.from_env()
        with patch.dict(os.environ, {**base, "PII_HASH_SALT": "0123456789abcdef0123456789abcdef"}, clear=True):
            with self.assertRaisesRegex(ValueError, "PII_HMAC_KEY environment variable is required"):
                job.JobConfig.from_env()

        secret = "super-secret-hmac-key-0123456789abcdef"
        env = {
            **base,
            "FLINK_JOB_NAME": "custom-fintech-job",
            "KAFKA_TOPIC": "financial.test",
            "FLINK_PARALLELISM": "0",
            "FLINK_CHECKPOINT_INTERVAL_MS": "100",
            "FLINK_TABLE_STATE_TTL": "30 min",
            "PII_HMAC_KEY": secret,
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = job.JobConfig.from_env()
        self.assertEqual((cfg.job_name, cfg.source_topic, cfg.schema_registry_subject), ("custom-fintech-job", "financial.test", "financial.test-value"))
        self.assertEqual((cfg.parallelism, cfg.checkpoint_interval_ms, cfg.table_state_ttl), (1, 1_000, "30 min"))
        self.assertNotIn(secret, repr(cfg))

    def test_sql_pipeline_registers_udf_validation_upsert_table_without_manual_partition_cols(self) -> None:
        secret = "9f8e7d6c5b4a39281716151413121110"
        fake_env = FakeTableEnv()
        config = self._valid_config()

        with patch.dict(os.environ, {"PII_HMAC_KEY": secret}):
            job.register_udfs(fake_env)
            job.register_kafka_source(fake_env, config)
            job.register_iceberg_catalog_and_tables(fake_env, config)
            job.submit_medallion_inserts(fake_env, config)

        all_sql = "\n".join(fake_env.executed_sql + fake_env.statement_set.inserts)
        for forbidden in (secret, "SHA2(", "TUMBLE(", "EXTRACT(YEAR", "`year`", "`month`", "`day`", "`hour`"):
            self.assertNotIn(forbidden, all_sql)

        self.assertIn(job.HMAC_UDF_CLASS, fake_env.executed_sql[0])
        self.assertIn("kafka_partition INT METADATA FROM 'partition' VIRTUAL", fake_env.executed_sql[1])
        self.assertIn("AS TIMESTAMP(6)", fake_env.executed_sql[1])
        for reason in (
            "EMPTY_TRANSACTION_ID",
            "EMPTY_ACCOUNT_ID",
            "EMPTY_DEVICE_ID",
            "INVALID_AMOUNT",
            "UNSUPPORTED_CURRENCY",
            "INVALID_EVENT_TIME_EPOCH_US",
        ):
            self.assertIn(reason, fake_env.executed_sql[2])

        silver_ddl = fake_env.executed_sql[5]
        self.assertIn("PRIMARY KEY (transaction_id) NOT ENFORCED", silver_ddl)
        self.assertIn("'write.upsert.enabled' = 'true'", silver_ddl)
        self.assertNotIn("PARTITIONED BY", silver_ddl)

        bronze_sql, rejected_sql, silver_sql = fake_env.statement_set.inserts
        self.assertTrue(fake_env.statement_set.executed)
        self.assertIn("INSERT INTO iceberg.bronze.transactions", bronze_sql)
        self.assertNotIn("WHERE reject_reason IS NULL", bronze_sql)
        self.assertIn("WHERE reject_reason IS NOT NULL", rejected_sql)
        self.assertIn("INSERT INTO iceberg.silver.transactions /*+ OPTIONS('upsert-enabled'='true') */", silver_sql)
        self.assertIn("ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY proctime ASC)", silver_sql)
        self.assertIn("hmac_pseudonymize('ACC-HMAC-', account_id)", silver_sql)


if __name__ == "__main__":
    unittest.main()
