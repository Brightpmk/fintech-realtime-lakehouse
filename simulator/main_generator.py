"""Kafka Avro transaction simulator with explicit backpressure and delivery tracking."""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from confluent_kafka import KafkaError, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer
from fastavro import parse_schema

LOGGER = logging.getLogger("transaction-simulator")
DEFAULT_SCHEMA_PATH = Path(__file__).parent / "schemas" / "transaction.avsc"
ALLOWED_SCHEMA_COMPATIBILITY_MODES = {
    "NONE",
    "BACKWARD",
    "BACKWARD_TRANSITIVE",
    "FORWARD",
    "FORWARD_TRANSITIVE",
    "FULL",
    "FULL_TRANSITIVE",
}

# Synthetic per-currency scale multipliers relative to USD (for demo traffic only).
CURRENCY_SCALES: dict[str, float] = {
    "USD": 1.0,
    "EUR": 0.9,
    "SGD": 1.35,
    "THB": 35.0,
    "JPY": 150.0,
}
STANDARD_LOCATIONS = (
    "Austin, US",
    "Seattle, US",
    "London, GB",
    "Berlin, DE",
    "Munich, DE",
    "Tokyo, JP",
    "Osaka, JP",
    "Singapore, SG",
    "Sydney, AU",
    "Toronto, CA",
    "Paris, FR",
    "Zurich, CH",
)
HIGH_RISK_LOCATIONS = ("Bangkok, TH", "New York, US", "Lagos, NG", "Sao Paulo, BR")


def _money(value: float | int | str | Decimal) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def epoch_microseconds(value: datetime) -> int:
    """Convert a timezone-aware datetime to exact UTC Unix epoch microseconds."""

    if value.tzinfo is None:
        raise ValueError("event time must be timezone-aware")
    utc_value = value.astimezone(UTC)
    return calendar.timegm(utc_value.utctimetuple()) * 1_000_000 + utc_value.microsecond


def _env(name: str, default: Any, cast_type: type) -> Any:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return cast_type(raw)
    except ValueError:
        LOGGER.warning("Invalid %s for %s=%r; using default %r", cast_type.__name__, name, raw, default)
        return default


@dataclass(frozen=True)
class SimulatorConfig:
    """Runtime configuration for the Kafka Avro transaction producer."""

    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    topic: str = "financial.transactions"
    schema_registry_compatibility: str = "BACKWARD_TRANSITIVE"
    schema_path: Path = DEFAULT_SCHEMA_PATH
    target_events_per_second: int = 75
    anomaly_rate: float = 0.05
    enqueue_max_retries: int = 5
    enqueue_poll_timeout_seconds: float = 0.5
    flush_timeout_seconds: float = 30.0
    max_events: int | None = None
    seed: int | None = None
    log_level: str = "INFO"

    @property
    def schema_registry_subject(self) -> str:
        return f"{self.topic}-value"

    @classmethod
    def from_env(cls) -> "SimulatorConfig":
        raw_max = os.getenv("SIMULATOR_MAX_EVENTS")
        raw_seed = os.getenv("SIMULATOR_SEED")
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            schema_registry_url=os.getenv("SCHEMA_REGISTRY_URL", cls.schema_registry_url),
            topic=os.getenv("KAFKA_TOPIC", cls.topic),
            schema_registry_compatibility=os.getenv("SCHEMA_REGISTRY_COMPATIBILITY", cls.schema_registry_compatibility).upper(),
            schema_path=Path(os.getenv("TRANSACTION_SCHEMA_PATH", str(DEFAULT_SCHEMA_PATH))),
            target_events_per_second=max(1, _env("TARGET_EVENTS_PER_SECOND", cls.target_events_per_second, int)),
            anomaly_rate=_env("ANOMALY_RATE", cls.anomaly_rate, float),
            enqueue_max_retries=max(1, _env("KAFKA_ENQUEUE_MAX_RETRIES", cls.enqueue_max_retries, int)),
            enqueue_poll_timeout_seconds=max(0.05, _env("KAFKA_ENQUEUE_POLL_TIMEOUT_SECONDS", cls.enqueue_poll_timeout_seconds, float)),
            flush_timeout_seconds=max(1.0, _env("KAFKA_FLUSH_TIMEOUT_SECONDS", cls.flush_timeout_seconds, float)),
            max_events=_env("SIMULATOR_MAX_EVENTS", None, int) if raw_max else None,
            seed=_env("SIMULATOR_SEED", None, int) if raw_seed else None,
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
        )


@dataclass(frozen=True)
class DeliverySummary:
    enqueued_count: int
    delivered_count: int
    enqueue_failed_count: int
    delivery_failed_count: int
    undelivered_at_shutdown: int

    @property
    def total_failed(self) -> int:
        return self.enqueue_failed_count + self.delivery_failed_count + self.undelivered_at_shutdown


class TransactionFactory:
    """Deterministic generator for synthetic normal and anomalous Avro transactions."""

    currencies = tuple(CURRENCY_SCALES.keys())

    def __init__(self, anomaly_rate: float, *, seed: int | None = None) -> None:
        self.rng = random.Random(seed)
        self.anomaly_rate = min(max(anomaly_rate, 0.0), 1.0)
        self.hot_accounts = [f"acct_{self._rand_hex(12)}" for _ in range(25)]
        self.hot_devices = [f"dev_{self._rand_hex(12)}" for _ in range(10)]

    def _rand_hex(self, length: int) -> str:
        return f"{self.rng.getrandbits(length * 4):0{length}x}"

    def create(self, *, event_time: datetime | None = None) -> dict[str, Any]:
        currency = self.rng.choice(self.currencies)
        scale = CURRENCY_SCALES[currency]
        ts = event_time or datetime.now(UTC)
        flagged = self.rng.random() < self.anomaly_rate

        record: dict[str, Any] = {
            "transaction_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            "account_id": self.rng.choice(self.hot_accounts) if flagged else f"acct_{self._rand_hex(12)}",
            "amount": Decimal("0.00"),
            "currency": currency,
            "event_time_epoch_us": epoch_microseconds(ts),
            "device_id": f"dev_{self._rand_hex(12)}",
            "location": self.rng.choice(STANDARD_LOCATIONS),
            "is_flagged_suspicious": flagged,
        }

        if flagged:
            pattern = self.rng.choice(("high_amount", "rapid_fire", "geo_velocity"))
            if pattern == "high_amount":
                record["amount"] = _money(self.rng.uniform(12_000.0, 50_000.0) * scale)
            elif pattern == "rapid_fire":
                record["amount"] = _money(self.rng.uniform(10.0, 250.0) * scale)
                record["device_id"] = self.rng.choice(self.hot_devices)
            else:
                record["amount"] = _money(self.rng.uniform(5_500.0, 9_500.0) * scale)
                record["location"] = self.rng.choice(HIGH_RISK_LOCATIONS)
        else:
            record["amount"] = _money(max(self.rng.lognormvariate(3.5, 0.9), 1.0) * scale)

        return record


class TransactionProducer:
    """Serializes transaction records with Avro and publishes them to Kafka reliably."""

    def __init__(
        self,
        config: SimulatorConfig,
        *,
        producer: Any | None = None,
        key_serializer: Any | None = None,
        value_serializer: Any | None = None,
    ) -> None:
        self.config = config
        self.producer = producer or Producer(
            {
                "bootstrap.servers": config.bootstrap_servers,
                "linger.ms": 20,
                "enable.idempotence": True,
                "acks": "all",
                "retries": 10,
                "compression.type": "snappy",
            }
        )
        self.key_serializer = key_serializer or StringSerializer("utf_8")
        self.value_serializer = value_serializer or self._build_serializer()

        self.enqueued_count = 0
        self.delivered_count = 0
        self.enqueue_failed_count = 0
        self.delivery_failed_count = 0
        self.undelivered_at_shutdown = 0

    def _build_serializer(self) -> AvroSerializer:
        schema_str = self.config.schema_path.read_text(encoding="utf-8")
        parse_schema(json.loads(schema_str))
        sr_client = SchemaRegistryClient({"url": self.config.schema_registry_url})
        ensure_schema_registry_compatibility(
            schema_registry_client=sr_client,
            subject=self.config.schema_registry_subject,
            compatibility=self.config.schema_registry_compatibility,
            schema_str=schema_str,
        )
        return AvroSerializer(sr_client, schema_str, conf={"auto.register.schemas": True})

    def produce(self, record: dict[str, Any]) -> bool:
        """Serialize and enqueue one record with bounded BufferError backpressure retries."""

        tx_id = str(record.get("transaction_id", "UNKNOWN"))
        try:
            key = self.key_serializer(record["transaction_id"], SerializationContext(self.config.topic, MessageField.KEY))
            val = self.value_serializer(record, SerializationContext(self.config.topic, MessageField.VALUE))
        except Exception as exc:
            LOGGER.error("Serialization error for transaction_id=%s (%s): %s", tx_id, type(exc).__name__, exc)
            self.enqueue_failed_count += 1
            return False

        for attempt in range(1, self.config.enqueue_max_retries + 1):
            try:
                self.producer.produce(self.config.topic, key=key, value=val, on_delivery=self._delivery_report)
                self.enqueued_count += 1
                self.producer.poll(0)
                return True
            except BufferError:
                LOGGER.warning(
                    "Producer queue saturated for transaction_id=%s (attempt %s/%s); polling %.2fs...",
                    tx_id,
                    attempt,
                    self.config.enqueue_max_retries,
                    self.config.enqueue_poll_timeout_seconds,
                )
                self.producer.poll(self.config.enqueue_poll_timeout_seconds)
            except Exception as exc:
                LOGGER.error("Terminal enqueue failure for transaction_id=%s (%s): %s", tx_id, type(exc).__name__, exc)
                self.enqueue_failed_count += 1
                return False

        LOGGER.error("Exhausted %s BufferError retry attempt(s) for transaction_id=%s; record NOT enqueued.", self.config.enqueue_max_retries, tx_id)
        self.enqueue_failed_count += 1
        return False

    def flush(self, timeout: float | None = None) -> DeliverySummary:
        flush_timeout = self.config.flush_timeout_seconds if timeout is None else max(0.1, timeout)
        remaining = int(self.producer.flush(flush_timeout))
        self.undelivered_at_shutdown = remaining
        summary = DeliverySummary(
            enqueued_count=self.enqueued_count,
            delivered_count=self.delivered_count,
            enqueue_failed_count=self.enqueue_failed_count,
            delivery_failed_count=self.delivery_failed_count,
            undelivered_at_shutdown=self.undelivered_at_shutdown,
        )
        log_fn = LOGGER.error if remaining > 0 else LOGGER.info
        log_fn(
            "Producer flush complete: enqueued=%s delivered=%s enqueue_failed=%s delivery_failed=%s undelivered=%s",
            summary.enqueued_count,
            summary.delivered_count,
            summary.enqueue_failed_count,
            summary.delivery_failed_count,
            summary.undelivered_at_shutdown,
        )
        return summary

    def _delivery_report(self, err: KafkaError | None, msg: Any) -> None:
        if err is not None:
            self.delivery_failed_count += 1
            key = msg.key().decode("utf-8", errors="replace") if msg and msg.key() else "UNKNOWN"
            LOGGER.error(
                "Terminal Kafka delivery failure topic=%s partition=%s key=%s error=%s",
                msg.topic() if msg else self.config.topic,
                msg.partition() if msg else -1,
                key,
                err,
            )
        else:
            self.delivered_count += 1


def load_fixture_records(input_path: Path) -> list[dict[str, Any]]:
    raw_records = json.loads(input_path.read_text(encoding="utf-8"))
    if not isinstance(raw_records, list):
        raise ValueError(f"Input fixture {input_path} must contain a JSON array of records")
    return [
        {
            **item,
            "amount": _money(item["amount"]),
            "event_time_epoch_us": int(item["event_time_epoch_us"]),
            "is_flagged_suspicious": bool(item.get("is_flagged_suspicious", False)),
        }
        for item in raw_records
    ]


def write_manifest(output_path: Path, records: list[dict[str, Any]], summary: DeliverySummary) -> None:
    payload = {
        "summary": {
            "enqueued_count": summary.enqueued_count,
            "delivered_count": summary.delivered_count,
            "enqueue_failed_count": summary.enqueue_failed_count,
            "delivery_failed_count": summary.delivery_failed_count,
            "undelivered_at_shutdown": summary.undelivered_at_shutdown,
            "total_failed": summary.total_failed,
        },
        "records": [{**r, "amount": str(r["amount"])} if isinstance(r.get("amount"), Decimal) else dict(r) for r in records],
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def publish_finite_batch(producer: TransactionProducer, records: list[dict[str, Any]]) -> DeliverySummary:
    for record in records:
        producer.produce(record)
    return producer.flush()


def ensure_schema_registry_compatibility(
    *,
    schema_registry_client: Any,
    subject: str,
    compatibility: str,
    schema_str: str,
) -> None:
    level = normalize_schema_registry_compatibility(compatibility)
    schema_registry_client.set_compatibility(subject_name=subject, level=level)
    try:
        schema_registry_client.get_latest_version(subject)
    except SchemaRegistryError as exc:
        if getattr(exc, "error_code", None) in {40401, 40403}:
            return
        raise
    if not schema_registry_client.test_compatibility(subject, Schema(schema_str, "AVRO"), version="latest"):
        raise ValueError(f"Avro schema not compatible with latest {subject!r}")


def normalize_schema_registry_compatibility(value: str) -> str:
    normalized = value.strip().upper()
    if normalized not in ALLOWED_SCHEMA_COMPATIBILITY_MODES:
        raise ValueError(f"Unsupported compatibility mode: {value!r}")
    return normalized


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kafka Avro transaction simulator")
    parser.add_argument("--max-events", type=int, default=None, help="Publish a finite number of events and exit.")
    parser.add_argument("--seed", type=int, default=None, help="Deterministic random seed.")
    parser.add_argument("--input-file", type=Path, default=None, help="Publish deterministic records from a JSON file.")
    parser.add_argument("--output-manifest", type=Path, default=None, help="Write summary + records JSON (finite mode).")
    args = parser.parse_args(argv)

    config = SimulatorConfig.from_env()
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    max_events = args.max_events if args.max_events is not None else config.max_events
    seed = args.seed if args.seed is not None else config.seed
    producer = TransactionProducer(config)

    if args.input_file is not None or max_events is not None:
        if args.input_file is not None:
            records = load_fixture_records(args.input_file)
        else:
            factory = TransactionFactory(config.anomaly_rate, seed=seed)
            records = [factory.create() for _ in range(max(0, max_events or 0))]
        summary = publish_finite_batch(producer, records)
        if args.output_manifest is not None:
            write_manifest(args.output_manifest, records, summary)
        return 0 if summary.total_failed == 0 and summary.delivered_count == len(records) else 1

    running = True

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    factory = TransactionFactory(config.anomaly_rate, seed=seed)
    interval = 1.0 / config.target_events_per_second
    last_log = time.monotonic()
    LOGGER.info("Starting simulator topic=%s bootstrap=%s eps=%s", config.topic, config.bootstrap_servers, config.target_events_per_second)

    try:
        while running:
            t0 = time.monotonic()
            producer.produce(factory.create())
            if t0 - last_log >= 5.0:
                LOGGER.info(
                    "Heartbeat: enqueued=%s delivered=%s enqueue_failed=%s delivery_failed=%s",
                    producer.enqueued_count,
                    producer.delivered_count,
                    producer.enqueue_failed_count,
                    producer.delivery_failed_count,
                )
                last_log = t0
            sleep_for = interval - (time.monotonic() - t0)
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        summary = producer.flush()

    return 1 if summary.undelivered_at_shutdown > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
