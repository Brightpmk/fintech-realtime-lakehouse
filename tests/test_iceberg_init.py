import unittest

from storage import iceberg_init
from storage.trino_client import compact_sql


class IcebergInitTests(unittest.TestCase):
    def test_build_init_statements_uses_native_day_partitioning_and_isolated_roots(self) -> None:
        rendered = "\n".join(compact_sql(s) for s in iceberg_init.build_init_statements("iceberg"))

        for expected in (
            "CREATE SCHEMA IF NOT EXISTS iceberg.bronze",
            "CREATE SCHEMA IF NOT EXISTS iceberg.silver",
            "CREATE SCHEMA IF NOT EXISTS iceberg.gold",
            "CREATE TABLE IF NOT EXISTS iceberg.bronze.transactions",
            "CREATE TABLE IF NOT EXISTS iceberg.bronze.transactions_rejected",
            "amount decimal(18, 2)",
            "kafka_partition integer",
            "kafka_offset bigint",
            "kafka_timestamp timestamp(6)",
            "reject_reason varchar",
            "partitioning = ARRAY['day(event_time)']",
            "compression_codec = 'ZSTD'",
            "object_store_layout_enabled = true",
        ):
            self.assertIn(expected, rendered)

        for forbidden in (
            "CREATE TABLE IF NOT EXISTS iceberg.silver.transactions",
            "write.data.path",
            "s3://warehouse/data",
            "year integer",
            "month integer",
            "day integer",
            "hour integer",
        ):
            self.assertNotIn(forbidden, rendered)

    def test_build_init_statements_rejects_unsafe_catalog(self) -> None:
        with self.assertRaises(ValueError):
            iceberg_init.build_init_statements("iceberg;drop")


if __name__ == "__main__":
    unittest.main()
