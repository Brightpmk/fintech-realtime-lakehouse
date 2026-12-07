import os
import unittest
from unittest.mock import patch

from storage import iceberg_maintenance
from storage.trino_client import TrinoResult, validate_qualified_table


class _FakeTrinoClient:
    def __init__(self, responses: dict[str, list[list[str]]]) -> None:
        self.responses = responses

    def execute(self, sql: str) -> TrinoResult:
        for key, rows in self.responses.items():
            if key in sql:
                return TrinoResult(rows=rows)
        raise AssertionError(f"Unexpected SQL: {sql}")


class IcebergMaintenanceTests(unittest.TestCase):
    def test_validate_qualified_table_accepts_and_rejects_names(self) -> None:
        self.assertEqual(validate_qualified_table("iceberg.silver.transactions"), "iceberg.silver.transactions")
        for bad in ("silver.transactions", "a.b.c.d", "iceberg.silver.t;drop", "iceberg.silver.bad-name"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    validate_qualified_table(bad)

    def test_parse_tables_from_env(self) -> None:
        with patch.dict(
            os.environ,
            {"ICEBERG_MAINTENANCE_TABLES": "iceberg.silver.transactions, iceberg.gold.gold_hourly_transaction_metrics"},
            clear=True,
        ):
            self.assertEqual(
                iceberg_maintenance.parse_tables(),
                ["iceberg.silver.transactions", "iceberg.gold.gold_hourly_transaction_metrics"],
            )
        with patch.dict(os.environ, {"ICEBERG_MAINTENANCE_TABLES": " , "}, clear=True):
            with self.assertRaises(ValueError):
                iceberg_maintenance.parse_tables()

    def test_threshold_validators(self) -> None:
        self.assertEqual(iceberg_maintenance.validate_size_threshold("128mb"), "128MB")
        self.assertEqual(iceberg_maintenance.validate_retention_threshold("168h"), "168h")
        self.assertEqual(iceberg_maintenance.validate_retention_threshold("14d"), "14d")

        for bad_size in ("0MB", "64 MB", "64MB'); drop table x; --"):
            with self.assertRaises(ValueError):
                iceberg_maintenance.validate_size_threshold(bad_size)
        for bad_dur in ("0d", "7 days", "3d", "24h"):
            with self.assertRaises(ValueError):
                iceberg_maintenance.validate_retention_threshold(bad_dur)

    def test_orphan_cleanup_disabled_by_default_and_enabled_explicitly(self) -> None:
        default_stmts = iceberg_maintenance.build_maintenance_statements("iceberg.silver.transactions")
        self.assertEqual(len(default_stmts), 3)
        self.assertTrue(all("remove_orphan_files" not in s for s in default_stmts))

        enabled_stmts = iceberg_maintenance.build_maintenance_statements(
            "iceberg.silver.transactions",
            enable_orphan_cleanup=True,
            orphan_retention_threshold="7d",
        )
        self.assertEqual(len(enabled_stmts), 4)
        self.assertIn("remove_orphan_files(retention_threshold => '7d')", enabled_stmts[3])

    def test_storage_isolation_guard_accepts_isolated_and_blocks_legacy_layouts(self) -> None:
        root = iceberg_maintenance.inspect_table_storage_root(
            "iceberg.silver.transactions",
            properties={"format-version": "2", "write.upsert.enabled": "true"},
            metadata_files=["s3://warehouse/silver/transactions-abc123/metadata/00001.metadata.json"],
            data_files=["s3://warehouse/silver/transactions-abc123/data/part-000.parquet"],
        )
        self.assertEqual(root, "s3://warehouse/silver/transactions-abc123")

        # Pre-Phase-1 shared write.data.path under s3://warehouse/data/ MUST be rejected.
        with self.assertRaisesRegex(ValueError, "write.data.path"):
            iceberg_maintenance.inspect_table_storage_root(
                "iceberg.silver.transactions",
                properties={"write.data.path": "s3://warehouse/data"},
                metadata_files=["s3://warehouse/silver/transactions-abc123/metadata/00001.metadata.json"],
                data_files=[],
            )

        # Legacy data file inside shared s3://warehouse/data/ MUST be rejected.
        with self.assertRaisesRegex(ValueError, "outside isolated root"):
            iceberg_maintenance.inspect_table_storage_root(
                "iceberg.silver.transactions",
                properties={},
                metadata_files=["s3://warehouse/silver/transactions-abc123/metadata/00001.metadata.json"],
                data_files=["s3://warehouse/data/legacy-part.parquet"],
            )

        # Checkpoint bucket metadata path MUST be rejected.
        with self.assertRaisesRegex(ValueError, "outside isolated prefix"):
            iceberg_maintenance.inspect_table_storage_root(
                "iceberg.silver.transactions",
                properties={},
                metadata_files=["s3://flink-checkpoints/kafka-to-iceberg/metadata/00001.metadata.json"],
                data_files=[],
            )

    def test_verify_tables_isolated_rejects_overlapping_roots(self) -> None:
        fake = _FakeTrinoClient(
            {
                '"silver"."transactions$properties"': [],
                '"silver"."transactions$metadata_log_entries"': [["s3://warehouse/silver/transactions-shared/metadata/0.json"]],
                '"silver"."transactions$files"': [],
                '"silver"."transactions_dup$properties"': [],
                '"silver"."transactions_dup$metadata_log_entries"': [["s3://warehouse/silver/transactions_dup-x/metadata/0.json"]],
                '"silver"."transactions_dup$files"': [],
            }
        )
        roots = iceberg_maintenance.verify_tables_isolated(
            fake, ["iceberg.silver.transactions", "iceberg.silver.transactions_dup"]
        )
        self.assertEqual(len(roots), 2)


if __name__ == "__main__":
    unittest.main()
