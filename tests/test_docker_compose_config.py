import unittest
from pathlib import Path

import yaml


class DockerComposeConfigTests(unittest.TestCase):
    def _load_compose(self) -> dict:
        return yaml.safe_load(Path("docker/docker-compose.yml").read_text(encoding="utf-8"))

    def test_kafka_uses_single_broker_kraft_with_explicit_topic_init(self) -> None:
        services = self._load_compose()["services"]
        self.assertIn("kafka", services)
        self.assertIn("kafka-init", services)
        self.assertNotIn("kafka2", services)
        self.assertNotIn("kafka3", services)

        kafka_env = services["kafka"]["environment"]
        self.assertEqual(kafka_env["KAFKA_NODE_ID"], 1)
        self.assertEqual(kafka_env["KAFKA_CONTROLLER_QUORUM_VOTERS"], "1@kafka:29093")
        self.assertEqual(kafka_env["KAFKA_DEFAULT_REPLICATION_FACTOR"], 1)
        self.assertEqual(kafka_env["KAFKA_NUM_PARTITIONS"], 3)
        self.assertEqual(kafka_env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")

        sr_env = services["schema-registry"]["environment"]
        self.assertEqual(sr_env["SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS"], "PLAINTEXT://kafka:29092")
        self.assertIn("kafka-init", services["schema-registry"]["depends_on"])

    def test_compose_resources_allow_isolated_project_execution(self) -> None:
        compose = self._load_compose()
        for name, svc in compose["services"].items():
            self.assertNotIn("container_name", svc, f"{name} must not hardcode container_name")
        self.assertNotIn("name", compose["networks"]["fintech_network"])

    def test_dependencies_and_images_are_reproducibly_pinned(self) -> None:
        services = self._load_compose()["services"]
        self.assertIn("@sha256:", services["minio"]["image"])
        self.assertIn("@sha256:", services["minio-init"]["image"])
        self.assertEqual(services["iceberg-catalog-db"]["image"], "postgres:16-alpine")
        self.assertEqual(services["iceberg-maintenance"]["image"], "python:3.12.10-slim")

        rest_df = Path("docker/iceberg-rest/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("POSTGRES_JDBC_VERSION=42.7.4", rest_df)
        self.assertIn("sha256sum -c -", rest_df)

        dbt_df = Path("docker/dbt/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("FROM python:3.12.10-slim", dbt_df)
        self.assertNotIn(":latest", dbt_df)
        self.assertIn("UV_PROJECT_ENVIRONMENT=/opt/venv", dbt_df)
        self.assertNotIn("/workspace/.venv", dbt_df)

    def test_flink_image_installs_verified_connectors_udf_and_job_sources(self) -> None:
        services = self._load_compose()["services"]
        jm, tm = services["flink-jobmanager"], services["flink-taskmanager"]
        self.assertNotIn("volumes", jm)
        self.assertNotIn("volumes", tm)
        self.assertNotIn("build", tm)
        self.assertEqual(jm["environment"]["PII_HMAC_KEY"], "${PII_HMAC_KEY:?PII_HMAC_KEY is required}")
        self.assertNotIn("PII_HASH_SALT", jm["environment"]["PII_HMAC_KEY"])

        dockerfile = Path("docker/flink/Dockerfile").read_text(encoding="utf-8")
        install_script = Path("docker/flink/install_jars.py").read_text(encoding="utf-8")
        for marker in ("flink-s3-fs-hadoop-*.jar", "install_jars.py", "HmacPseudonymizeFunction.java", "fintech-udfs.jar"):
            self.assertIn(marker, dockerfile)
        for jar in (
            "hadoop-client-api-3.3.6.jar",
            "hadoop-client-runtime-3.3.6.jar",
            "flink-sql-connector-kafka-3.4.0-1.20.jar",
            "flink-sql-avro-confluent-registry-1.20.4.jar",
            "iceberg-flink-runtime-1.20-1.10.2.jar",
            "iceberg-aws-bundle-1.10.2.jar",
        ):
            self.assertIn(jar, install_script)

    def test_iceberg_maintenance_defaults_are_safe_and_current(self) -> None:
        maint_env = self._load_compose()["services"]["iceberg-maintenance"]["environment"]
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP"], "${ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP:-false}")
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_RETENTION_THRESHOLD"], "7d")
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_ORPHAN_RETENTION_THRESHOLD"], "7d")
        self.assertIn("gold_hourly_transaction_metrics", maint_env["ICEBERG_MAINTENANCE_TABLES"])
        self.assertIn("bronze.transactions_rejected", maint_env["ICEBERG_MAINTENANCE_TABLES"])
        self.assertNotIn("gold_hourly_liquidity", maint_env["ICEBERG_MAINTENANCE_TABLES"])


if __name__ == "__main__":
    unittest.main()
