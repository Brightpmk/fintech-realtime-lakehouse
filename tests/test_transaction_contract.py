import json
import unittest
from datetime import UTC, datetime
from pathlib import Path

from simulator import main_generator


class TransactionContractTests(unittest.TestCase):
    def _schema_fields(self) -> dict[str, dict]:
        schema = json.loads(Path("simulator/schemas/transaction.avsc").read_text(encoding="utf-8"))
        return {field["name"]: field for field in schema["fields"]}

    def test_avro_contract_decimal_and_epoch_microseconds(self) -> None:
        fields = self._schema_fields()
        self.assertEqual(fields["amount"]["type"], {"type": "bytes", "logicalType": "decimal", "precision": 18, "scale": 2})
        self.assertEqual(fields["event_time_epoch_us"]["type"], "long")
        self.assertNotIn("default", fields["event_time_epoch_us"])
        self.assertNotIn("timestamp", fields)

    def test_epoch_microseconds_precision_and_naive_rejection(self) -> None:
        self.assertEqual(
            main_generator.epoch_microseconds(datetime(2026, 5, 30, 12, 34, 56, 123456, tzinfo=UTC)),
            1_780_144_496_123_456,
        )
        with self.assertRaises(ValueError):
            main_generator.epoch_microseconds(datetime(2026, 5, 30, 12, 34, 56, 123456))

    def test_schema_registry_compatibility_normalization_and_pinning(self) -> None:
        self.assertEqual(main_generator.normalize_schema_registry_compatibility("backward_transitive"), "BACKWARD_TRANSITIVE")
        with self.assertRaises(ValueError):
            main_generator.normalize_schema_registry_compatibility("loose")

        schema_str = Path("simulator/schemas/transaction.avsc").read_text(encoding="utf-8")

        class FakeRegistryClient:
            def __init__(self) -> None:
                self.compatibility_call: tuple[str, str] | None = None

            def set_compatibility(self, *, subject_name: str, level: str) -> None:
                self.compatibility_call = (subject_name, level)

            def get_latest_version(self, subject_name: str) -> object:
                return object()

            def test_compatibility(self, subject_name: str, schema: object, version: str) -> bool:
                return subject_name == "financial.transactions-value" and version == "latest"

        client = FakeRegistryClient()
        main_generator.ensure_schema_registry_compatibility(
            schema_registry_client=client,
            subject="financial.transactions-value",
            compatibility="backward_transitive",
            schema_str=schema_str,
        )
        self.assertEqual(client.compatibility_call, ("financial.transactions-value", "BACKWARD_TRANSITIVE"))


if __name__ == "__main__":
    unittest.main()
