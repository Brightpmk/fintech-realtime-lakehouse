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
        self._topic = topic
        self._key = key
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def key(self) -> bytes:
        return self._key

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class FakeKafkaProducer:
    """In-memory stub simulating queue saturation, delivery errors, and flush."""

    def __init__(
        self,
        *,
        buffer_errors_before_accept: int = 0,
        delivery_error: Any | None = None,
        undelivered_on_flush: int = 0,
    ) -> None:
        self.buffer_errors_remaining = buffer_errors_before_accept
        self.delivery_error = delivery_error
        self.undelivered_on_flush = undelivered_on_flush
        self.poll_calls: list[float] = []
        self.pending: list[tuple[str, bytes, bytes, Any]] = []
        self.flush_calls: list[float] = []

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery: Any) -> None:
        if self.buffer_errors_remaining > 0:
            self.buffer_errors_remaining -= 1
            raise BufferError("Local: Queue full")
        self.pending.append((topic, key, value, on_delivery))

    def poll(self, timeout: float) -> int:
        self.poll_calls.append(timeout)
        return 0

    def flush(self, timeout: float) -> int:
        self.flush_calls.append(timeout)
        to_deliver = max(0, len(self.pending) - self.undelivered_on_flush)
        for idx, (topic, key, _value, cb) in enumerate(self.pending[:to_deliver]):
            cb(self.delivery_error, FakeMessage(topic, key, partition=idx % 3, offset=idx))
        remaining = max(self.undelivered_on_flush, len(self.pending) - to_deliver)
        self.pending = self.pending[to_deliver:]
        return remaining


class SimulatorProducerBehavioralTests(unittest.TestCase):
    def _sample_record(self, tx_id: str = "tx-001") -> dict[str, Any]:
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

    def _build_producer(self, fake_kafka: FakeKafkaProducer, *, max_retries: int = 3) -> TransactionProducer:
        config = SimulatorConfig(
            enqueue_max_retries=max_retries,
            enqueue_poll_timeout_seconds=0.05,
            flush_timeout_seconds=5.0,
        )
        return TransactionProducer(
            config,
            producer=fake_kafka,
            key_serializer=lambda v, _ctx: v.encode("utf-8"),
            value_serializer=lambda v, _ctx: json.dumps({**v, "amount": str(v["amount"])}).encode("utf-8"),
        )

    def test_buffer_error_polls_and_retries_until_accepted(self) -> None:
        fake = FakeKafkaProducer(buffer_errors_before_accept=2)
        producer = self._build_producer(fake, max_retries=4)

        accepted = producer.produce(self._sample_record("tx-retry-ok"))
        summary = producer.flush()

        self.assertTrue(accepted)
        self.assertEqual(fake.poll_calls[:2], [0.05, 0.05])
        self.assertEqual(summary.enqueued_count, 1)
        self.assertEqual(summary.delivered_count, 1)
        self.assertEqual(summary.enqueue_failed_count, 0)
        self.assertEqual(summary.total_failed, 0)

    def test_buffer_error_exhausting_retries_counts_terminal_enqueue_failure(self) -> None:
        fake = FakeKafkaProducer(buffer_errors_before_accept=10)
        producer = self._build_producer(fake, max_retries=3)

        accepted = producer.produce(self._sample_record("tx-saturated"))
        summary = producer.flush()

        self.assertFalse(accepted)
        self.assertEqual(len(fake.poll_calls), 3)
        self.assertEqual(summary.enqueued_count, 0)
        self.assertEqual(summary.enqueue_failed_count, 1)
        self.assertEqual(summary.total_failed, 1)

    def test_terminal_broker_delivery_failure_is_tracked(self) -> None:
        fake = FakeKafkaProducer(delivery_error="Broker: Message timed out")
        producer = self._build_producer(fake)

        accepted = producer.produce(self._sample_record("tx-broker-fail"))
        summary = producer.flush()

        self.assertTrue(accepted)
        self.assertEqual(summary.enqueued_count, 1)
        self.assertEqual(summary.delivered_count, 0)
        self.assertEqual(summary.delivery_failed_count, 1)
        self.assertEqual(summary.total_failed, 1)

    def test_shutdown_reports_remaining_undelivered_messages(self) -> None:
        fake = FakeKafkaProducer(undelivered_on_flush=2)
        producer = self._build_producer(fake)

        for idx in range(3):
            self.assertTrue(producer.produce(self._sample_record(f"tx-{idx}")))

        summary = producer.flush()
        self.assertEqual(summary.enqueued_count, 3)
        self.assertEqual(summary.delivered_count, 1)
        self.assertEqual(summary.undelivered_at_shutdown, 2)
        self.assertEqual(summary.total_failed, 2)

    def test_finite_fixture_publish_and_manifest_output(self) -> None:
        fake = FakeKafkaProducer()
        producer = self._build_producer(fake)
        fixture = [
            {
                "transaction_id": "tx-fix-1",
                "account_id": "acct_aaaaaaaaaaaa",
                "amount": "100.00",
                "currency": "USD",
                "event_time_epoch_us": 1_780_144_496_000_000,
                "device_id": "dev_aaaaaaaaaaaa",
                "location": "Austin, US",
                "is_flagged_suspicious": False,
            },
            {
                "transaction_id": "tx-fix-2",
                "account_id": "acct_bbbbbbbbbbbb",
                "amount": "1500.50",
                "currency": "EUR",
                "event_time_epoch_us": 1_780_144_500_000_000,
                "device_id": "dev_bbbbbbbbbbbb",
                "location": "Berlin, DE",
                "is_flagged_suspicious": True,
            },
        ]

        with tempfile.TemporaryDirectory() as tmp:
            in_path = Path(tmp) / "fixture.json"
            out_path = Path(tmp) / "manifest.json"
            in_path.write_text(json.dumps(fixture), encoding="utf-8")

            records = load_fixture_records(in_path)
            self.assertEqual(records[0]["amount"], Decimal("100.00"))
            summary = publish_finite_batch(producer, records)
            write_manifest(out_path, records, summary)

            manifest = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(manifest["summary"]["delivered_count"], 2)
            self.assertEqual(manifest["summary"]["total_failed"], 0)
            self.assertEqual(len(manifest["records"]), 2)

    def test_seeded_factory_is_deterministic(self) -> None:
        f1 = TransactionFactory(anomaly_rate=0.2, seed=12345)
        f2 = TransactionFactory(anomaly_rate=0.2, seed=12345)

        r1 = f1.create()
        r2 = f2.create()
        self.assertEqual(r1["transaction_id"], r2["transaction_id"])
        self.assertEqual(r1["account_id"], r2["account_id"])
        self.assertEqual(r1["amount"], r2["amount"])
        self.assertEqual(r1["currency"], r2["currency"])
        self.assertEqual(r1["is_flagged_suspicious"], r2["is_flagged_suspicious"])


if __name__ == "__main__":
    unittest.main()
