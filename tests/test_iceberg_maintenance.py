import os
import unittest
from unittest.mock import patch

from storage import iceberg_maintenance


class IcebergMaintenanceTests(unittest.TestCase):
    def test_validate_table_name_accepts_fully_qualified_table(self) -> None:
        table_name = "iceberg.silver.transactions"
        self.assertEqual(iceberg_maintenance.validate_table_name(table_name), table_name)

    def test_validate_table_name_rejects_unsafe_table(self) -> None:
        for table_name in (
            "silver.transactions",
            "iceberg.silver.transactions.extra",
            "iceberg.silver.transactions;drop",
            "iceberg.silver.bad-name",
        ):
            with self.subTest(table_name=table_name):
                with self.assertRaises(ValueError):
                    iceberg_maintenance.validate_table_name(table_name)

    def test_parse_tables_from_env(self) -> None:
        with patch.dict(
            os.environ,
            {
                "ICEBERG_MAINTENANCE_TABLES": (
                    "iceberg.silver.transactions, iceberg.gold.gold_hourly_liquidity"
                )
            },
            clear=True,
        ):
            tables = iceberg_maintenance.parse_tables()

        self.assertEqual(
            tables,
            ["iceberg.silver.transactions", "iceberg.gold.gold_hourly_liquidity"],
        )

    def test_parse_tables_rejects_empty_env(self) -> None:
        with patch.dict(os.environ, {"ICEBERG_MAINTENANCE_TABLES": " , "}, clear=True):
            with self.assertRaises(ValueError):
                iceberg_maintenance.parse_tables()

    def test_threshold_validators_accept_safe_values(self) -> None:
        self.assertEqual(iceberg_maintenance.validate_size_threshold("128mb"), "128MB")
        self.assertEqual(iceberg_maintenance.validate_duration_threshold("7D"), "7d")
        self.assertEqual(iceberg_maintenance.validate_retention_threshold("168h"), "168h")
        self.assertEqual(iceberg_maintenance.validate_retention_threshold("14d"), "14d")

    def test_threshold_validators_reject_unsafe_or_below_floor_values(self) -> None:
        for value in ("0MB", "64 MB", "64MB'); drop table x; --"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    iceberg_maintenance.validate_size_threshold(value)

        for value in ("0d", "7 days", "7d'); drop table x; --"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    iceberg_maintenance.validate_duration_threshold(value)

        for value in ("3d", "6d", "24h", "3600s"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "minimum retention floor"):
                    iceberg_maintenance.validate_retention_threshold(value)

    def test_orphan_cleanup_disabled_by_default(self) -> None:
        statements = iceberg_maintenance.build_maintenance_statements(
            "iceberg.silver.transactions",
        )
        self.assertEqual(len(statements), 3)
        self.assertTrue(all("remove_orphan_files" not in stmt for stmt in statements))
        self.assertIn("file_size_threshold => '128MB'", statements[0])

    def test_orphan_cleanup_only_included_when_explicitly_enabled(self) -> None:
        statements = iceberg_maintenance.build_maintenance_statements(
            "iceberg.silver.transactions",
            enable_orphan_cleanup=True,
            orphan_retention_threshold="7d",
        )
        self.assertEqual(len(statements), 4)
        self.assertIn("remove_orphan_files(retention_threshold => '7d')", statements[3])


if __name__ == "__main__":
    unittest.main()
