import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Any

from simulator.main_generator import (
    SimulatorConfig,
    TransactionFactory,
    TransactionProducer,
    load_fixture_records,
    publish_finite_batch,
    write_manifest,
)


class FakeMessage:
    def __init__(self, topic: str, key: bytes, partition: int = 0, offset: int = 0) -> None:
        self._topic, self._key, self._partition, self._offset = topic, key, partition, offset

    def topic(self) -> str:
        return self._topic

    def key(self) -> bytes:
        return self._key

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class FakeKafkaProducer:
    def __init__(self, *, buffer_errors: int = 0, delivery_error: Any | None = None, undelivered: int = 0) -> None:
        self.buffer_errors = buffer_errors
        self.delivery_error = delivery_error
        self.undelivered = undelivered
        self.poll_calls: list[float] = []
        self.pending: list[tuple[str, bytes, bytes, Any]] = []

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery: Any) -> None:
        if self.buffer_errors > 0:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        self.pending.append((topic, key, value, on_delivery))

    def poll(self, timeout: float) -> int:
        self.poll_calls.append(timeout)
        return 0

    def flush(self, _timeout: float) -> int:
        to_deliver = max(0, len(self.pending) - self.undelivered)
        for idx, (topic, key, _val, cb) in enumerate(self.pending[:to_deliver]):
            cb(self.delivery_error, FakeMessage(topic, key, partition=idx % 3, offset=idx))
        remaining = max(self.undelivered, len(self.pending) - to_deliver)
        self.pending = self.pending[to_deliver:]
        return remaining


class SimulatorProducerBehavioralTests(unittest.TestCase):
    def _sample(self, tx_id: str = "tx-001") -> dict[str, Any]:
        return {
            "transaction_id": tx_id,
            "account_id": "acct_1234567890ab",
            "amount": Decimal("125.50"),
            "currency": "USD",
            "event_time_epoch_us": 1_780_144_496_123_456,
            "device_id": "dev_1234567890ab",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        }

    def _producer(self, fake: FakeKafkaProducer, *, max_retries: int = 3) -> TransactionProducer:
        cfg = SimulatorConfig(enqueue_max_retries=max_retries, enqueue_poll_timeout_seconds=0.05, flush_timeout_seconds=5.0)
        return TransactionProducer(
            cfg,
            producer=fake,
            key_serializer=lambda v, _ctx: v.encode("utf-8"),
            value_serializer=lambda v, _ctx: json.dumps({**v, "amount": str(v["amount"])}).encode("utf-8"),
        )

    def test_buffer_error_polls_and_retries_until_accepted(self) -> None:
        fake = FakeKafkaProducer(buffer_errors=2)
        p = self._producer(fake, max_retries=4)
        self.assertTrue(p.produce(self._sample("tx-retry-ok")))
        s = p.flush()
        self.assertEqual(fake.poll_calls[:2], [0.05, 0.05])
        self.assertEqual((s.enqueued_count, s.delivered_count, s.total_failed), (1, 1, 0))

    def test_buffer_error_exhausting_retries_counts_terminal_enqueue_failure(self) -> None:
        fake = FakeKafkaProducer(buffer_errors=10)
        p = self._producer(fake, max_retries=3)
        self.assertFalse(p.produce(self._sample("tx-saturated")))
        s = p.flush()
        self.assertEqual(len(fake.poll_calls), 3)
        self.assertEqual((s.enqueued_count, s.enqueue_failed_count, s.total_failed), (0, 1, 1))

    def test_terminal_broker_delivery_failure_is_tracked(self) -> None:
        p = self._producer(FakeKafkaProducer(delivery_error="Broker: Message timed out"))
        self.assertTrue(p.produce(self._sample("tx-broker-fail")))
        s = p.flush()
        self.assertEqual((s.enqueued_count, s.delivered_count, s.delivery_failed_count, s.total_failed), (1, 0, 1, 1))

    def test_shutdown_reports_remaining_undelivered_messages(self) -> None:
        p = self._producer(FakeKafkaProducer(undelivered=2))
        for i in range(3):
            self.assertTrue(p.produce(self._sample(f"tx-{i}")))
        s = p.flush()
        self.assertEqual((s.enqueued_count, s.delivered_count, s.undelivered_at_shutdown, s.total_failed), (3, 1, 2, 2))

    def test_finite_fixture_publish_and_manifest_output(self) -> None:
        p = self._producer(FakeKafkaProducer())
        fixture = [
            {**self._sample("tx-fix-1"), "amount": "100.00"},
            {**self._sample("tx-fix-2"), "amount": "1500.50", "currency": "EUR", "is_flagged_suspicious": True},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            in_path, out_path = Path(tmp) / "fixture.json", Path(tmp) / "manifest.json"
            in_path.write_text(json.dumps(fixture), encoding="utf-8")
            records = load_fixture_records(in_path)
            self.assertEqual(records[0]["amount"], Decimal("100.00"))
            write_manifest(out_path, records, publish_finite_batch(p, records))
            manifest = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual((manifest["summary"]["delivered_count"], manifest["summary"]["total_failed"], len(manifest["records"])), (2, 0, 2))

    def test_seeded_factory_is_deterministic(self) -> None:
        r1 = TransactionFactory(anomaly_rate=0.2, seed=12345).create()
        r2 = TransactionFactory(anomaly_rate=0.2, seed=12345).create()
        self.assertEqual(r1["transaction_id"], r2["transaction_id"])
        self.assertEqual((r1["account_id"], r1["amount"], r1["currency"], r1["location"]), (r2["account_id"], r2["amount"], r2["currency"], r2["location"]))


if __name__ == "__main__":
    unittest.main()
