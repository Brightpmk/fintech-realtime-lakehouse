import unittest
from pathlib import Path

import yaml


class DockerComposeConfigTests(unittest.TestCase):
    def _load_compose(self) -> dict:
        return yaml.safe_load(Path("docker/docker-compose.yml").read_text(encoding="utf-8"))

    def test_kafka_uses_single_broker_kraft_with_explicit_topic_init(self) -> None:
        compose = self._load_compose()
        services = compose["services"]

        self.assertIn("kafka", services)
        self.assertIn("kafka-init", services)
        self.assertNotIn("kafka2", services)
        self.assertNotIn("kafka3", services)

        kafka_env = services["kafka"]["environment"]
        self.assertEqual(kafka_env["KAFKA_NODE_ID"], 1)
        self.assertEqual(kafka_env["KAFKA_CONTROLLER_QUORUM_VOTERS"], "1@kafka:29093")
        self.assertEqual(kafka_env["KAFKA_DEFAULT_REPLICATION_FACTOR"], 1)
        self.assertEqual(kafka_env["KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"], 1)
        self.assertEqual(kafka_env["KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR"], 1)
        self.assertEqual(kafka_env["KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"], 1)
        self.assertEqual(kafka_env["KAFKA_MIN_INSYNC_REPLICAS"], 1)
        self.assertEqual(kafka_env["KAFKA_NUM_PARTITIONS"], 3)
        self.assertEqual(kafka_env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")

        sr_env = services["schema-registry"]["environment"]
        self.assertEqual(sr_env["SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS"], "PLAINTEXT://kafka:29092")
        self.assertEqual(sr_env["SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR"], 1)
        self.assertIn("kafka-init", services["schema-registry"]["depends_on"])

    def test_compose_resources_allow_isolated_project_execution(self) -> None:
        compose = self._load_compose()
        for service_name, svc in compose["services"].items():
            with self.subTest(service=service_name):
                self.assertNotIn(
                    "container_name",
                    svc,
                    f"Service {service_name} must not hardcode container_name so isolated Compose projects work",
                )
        self.assertNotIn("name", compose["networks"]["fintech_network"])

    def test_iceberg_rest_uses_postgres_catalog_backend(self) -> None:
        compose = self._load_compose()
        services = compose["services"]

        self.assertIn("iceberg-catalog-db", services)
        self.assertEqual(services["iceberg-catalog-db"]["image"], "postgres:16-alpine")

        rest_env = services["iceberg-rest"]["environment"]
        self.assertEqual(
            rest_env["CATALOG_URI"],
            "jdbc:postgresql://iceberg-catalog-db:5432/${ICEBERG_CATALOG_DB_NAME:-iceberg}",
        )
        self.assertEqual(rest_env["CATALOG_WAREHOUSE"], "s3://warehouse/")

        dockerfile = Path("docker/iceberg-rest/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("POSTGRES_JDBC_VERSION=42.7.4", dockerfile)
        self.assertIn("sha256sum -c -", dockerfile)

    def test_flink_image_installs_verified_connectors_udf_and_job_sources(self) -> None:
        compose = self._load_compose()
        jm = compose["services"]["flink-jobmanager"]
        tm = compose["services"]["flink-taskmanager"]

        self.assertNotIn("volumes", jm)
        self.assertNotIn("volumes", tm)
        self.assertNotIn("build", tm)
        self.assertEqual(jm["build"]["context"], "..")
        self.assertEqual(jm["build"]["dockerfile"], "docker/flink/Dockerfile")
        self.assertEqual(
            jm["environment"]["FLINK_CHECKPOINT_DIR"],
            "${FLINK_CHECKPOINT_DIR:-s3://flink-checkpoints/kafka-to-iceberg}",
        )
        self.assertIn("PII_HMAC_KEY", jm["environment"])
        self.assertIn("FLINK_TABLE_STATE_TTL", jm["environment"])
        self.assertIn("FLINK_RESTART_ATTEMPTS", jm["environment"])
        self.assertNotIn("FLINK_DEDUP_WINDOW_MINUTES", jm["environment"])
        self.assertNotIn("FLINK_WATERMARK_LATENESS_SECONDS", jm["environment"])

        dockerfile = Path("docker/flink/Dockerfile").read_text(encoding="utf-8")
        install_script = Path("docker/flink/install_jars.py").read_text(encoding="utf-8")
        self.assertIn("flink-s3-fs-hadoop-*.jar", dockerfile)
        self.assertIn("install_jars.py", dockerfile)
        self.assertIn("HmacPseudonymizeFunction.java", dockerfile)
        self.assertIn("fintech-udfs.jar", dockerfile)
        self.assertIn("COPY --chown=flink:flink streaming/jobs/ /opt/flink/jobs/", dockerfile)
        for expected_jar in (
            "hadoop-client-api-3.3.6.jar",
            "hadoop-client-runtime-3.3.6.jar",
            "flink-sql-connector-kafka-3.4.0-1.20.jar",
            "flink-sql-avro-confluent-registry-1.20.4.jar",
            "iceberg-flink-runtime-1.20-1.10.2.jar",
            "iceberg-aws-bundle-1.10.2.jar",
        ):
            self.assertIn(expected_jar, install_script)

    def test_dbt_image_installs_venv_outside_workspace_mount(self) -> None:
        dockerfile = Path("docker/dbt/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("UV_PROJECT_ENVIRONMENT=/opt/venv", dockerfile)
        self.assertIn('PATH="/opt/venv/bin:$PATH"', dockerfile)
        self.assertIn("DBT_TARGET_PATH=/tmp/dbt-target", dockerfile)
        self.assertIn("DBT_LOG_PATH=/tmp/dbt-logs", dockerfile)
        self.assertNotIn("/workspace/.venv", dockerfile)

    def test_iceberg_maintenance_disables_orphan_cleanup_by_default(self) -> None:
        compose = self._load_compose()
        maint_env = compose["services"]["iceberg-maintenance"]["environment"]
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP"], "false")
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_RETENTION_THRESHOLD"], "7d")
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_ORPHAN_RETENTION_THRESHOLD"], "7d")
        self.assertEqual(maint_env["ICEBERG_MAINTENANCE_FILE_SIZE_THRESHOLD"], "128MB")


if __name__ == "__main__":
    unittest.main()
