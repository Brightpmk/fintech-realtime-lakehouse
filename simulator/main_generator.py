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
import threading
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
from faker import Faker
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
        if cast_type is bool:
            return raw.strip().lower() in {"1", "true", "yes", "y", "on"}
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
    schema_registry_subject: str = "financial.transactions-value"
    schema_registry_compatibility: str = "BACKWARD_TRANSITIVE"
    enforce_schema_registry_compatibility: bool = True
    schema_path: Path = DEFAULT_SCHEMA_PATH
    target_events_per_second: int = 75
    worker_count: int = 2
    anomaly_rate: float = 0.05
    linger_ms: int = 20
    batch_num_messages: int = 10_000
    enqueue_max_retries: int = 5
    enqueue_poll_timeout_seconds: float = 0.5
    flush_timeout_seconds: float = 30.0
    max_events: int | None = None
    seed: int | None = None
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "SimulatorConfig":
        topic = os.getenv("KAFKA_TOPIC", cls.topic)
        raw_max_events = os.getenv("SIMULATOR_MAX_EVENTS")
        max_events = _env("SIMULATOR_MAX_EVENTS", None, int) if raw_max_events else None
        raw_seed = os.getenv("SIMULATOR_SEED")
        seed = _env("SIMULATOR_SEED", None, int) if raw_seed else None

        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            schema_registry_url=os.getenv("SCHEMA_REGISTRY_URL", cls.schema_registry_url),
            topic=topic,
            schema_registry_subject=os.getenv("SCHEMA_REGISTRY_SUBJECT", f"{topic}-value"),
            schema_registry_compatibility=os.getenv(
                "SCHEMA_REGISTRY_COMPATIBILITY",
                cls.schema_registry_compatibility,
            ).upper(),
            enforce_schema_registry_compatibility=_env(
                "ENFORCE_SCHEMA_REGISTRY_COMPATIBILITY",
                cls.enforce_schema_registry_compatibility,
                bool,
            ),
            schema_path=Path(os.getenv("TRANSACTION_SCHEMA_PATH", str(DEFAULT_SCHEMA_PATH))),
            target_events_per_second=max(
                1,
                _env("TARGET_EVENTS_PER_SECOND", cls.target_events_per_second, int),
            ),
            worker_count=max(1, _env("SIMULATOR_WORKER_COUNT", cls.worker_count, int)),
            anomaly_rate=_env("ANOMALY_RATE", cls.anomaly_rate, float),
            linger_ms=max(0, _env("KAFKA_LINGER_MS", cls.linger_ms, int)),
            batch_num_messages=max(1, _env("KAFKA_BATCH_NUM_MESSAGES", cls.batch_num_messages, int)),
            enqueue_max_retries=max(1, _env("KAFKA_ENQUEUE_MAX_RETRIES", cls.enqueue_max_retries, int)),
            enqueue_poll_timeout_seconds=max(
                0.05,
                _env("KAFKA_ENQUEUE_POLL_TIMEOUT_SECONDS", cls.enqueue_poll_timeout_seconds, float),
            ),
            flush_timeout_seconds=max(
                1.0,
                _env("KAFKA_FLUSH_TIMEOUT_SECONDS", cls.flush_timeout_seconds, float),
            ),
            max_events=max_events,
            seed=seed,
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
        )


@dataclass(frozen=True)
class DeliverySummary:
    """Final producer outcome reported after shutdown/flush."""

    enqueued_count: int
    delivered_count: int
    enqueue_failed_count: int
    delivery_failed_count: int
    undelivered_at_shutdown: int

    @property
    def total_failed(self) -> int:
        return (
            self.enqueue_failed_count
            + self.delivery_failed_count
            + self.undelivered_at_shutdown
        )


class TransactionFactory:
    """Generates normal and anomalous Avro-compatible financial transaction records."""

    currencies = ("USD", "THB", "EUR", "SGD", "JPY")
    merchant_categories = (
        "grocery",
        "restaurant",
        "ride_hailing",
        "ecommerce",
        "utilities",
        "airline",
        "atm_withdrawal",
        "wire_transfer",
    )
    high_risk_locations = ("Bangkok, TH", "New York, US", "Lagos, NG", "Sao Paulo, BR")

    def __init__(self, anomaly_rate: float, *, seed: int | None = None) -> None:
        self.rng = random.Random(seed)
        self.fake = Faker()
        if seed is not None:
            self.fake.seed_instance(seed)
        self.anomaly_rate = min(max(anomaly_rate, 0.0), 1.0)
        self.hot_accounts = [f"acct_{self._rand_hex(12)}" for _ in range(25)]
        self.hot_devices = [f"dev_{self._rand_hex(12)}" for _ in range(10)]

    def _rand_hex(self, length: int) -> str:
        return f"{self.rng.getrandbits(length * 4):0{length}x}"

    def _rand_uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _base_record(self, *, flagged: bool, event_time: datetime | None = None) -> dict[str, Any]:
        city = self.fake.city().replace(",", "")
        country = self.fake.country_code()
        ts = event_time or datetime.now(UTC)
        return {
            "transaction_id": self._rand_uuid(),
            "account_id": f"acct_{self._rand_hex(12)}",
            "amount": Decimal("0.00"),
            "currency": self.rng.choice(self.currencies),
            "event_time_epoch_us": epoch_microseconds(ts),
            "device_id": f"dev_{self._rand_hex(12)}",
            "location": f"{city}, {country}",
            "is_flagged_suspicious": flagged,
        }

    def create(self, *, event_time: datetime | None = None) -> dict[str, Any]:
        """Create one synthetic normal or anomalous transaction."""

        if self.rng.random() < self.anomaly_rate:
            record = self._base_record(flagged=True, event_time=event_time)
            record["account_id"] = self.rng.choice(self.hot_accounts)
            anomaly_type = self.rng.choice(("high_amount", "rapid_fire", "geo_velocity"))
            if anomaly_type == "high_amount":
                record["amount"] = _money(self.rng.uniform(25_000.0, 500_000.0))
            elif anomaly_type == "rapid_fire":
                record["amount"] = _money(self.rng.uniform(1.0, 250.0))
                record["device_id"] = self.rng.choice(self.hot_devices)
            else:
                record["amount"] = _money(self.rng.uniform(500.0, 8_000.0))
                record["location"] = self.rng.choice(self.high_risk_locations)
            return record

        record = self._base_record(flagged=False, event_time=event_time)
        category = self.rng.choice(self.merchant_categories)
        if category == "wire_transfer":
            amount = self.rng.uniform(250.0, 4_500.0)
        elif category == "airline":
            amount = self.rng.uniform(120.0, 2_800.0)
        elif category == "atm_withdrawal":
            amount = float(self.rng.choice((20, 40, 60, 100, 200, 500)))
        else:
            amount = self.rng.lognormvariate(3.3, 0.75)

        record["amount"] = _money(max(amount, 1.0))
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
                "linger.ms": config.linger_ms,
                "batch.num.messages": config.batch_num_messages,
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
        self._lock = threading.Lock()

    @property
    def failed_count(self) -> int:
        with self._lock:
            return (
                self.enqueue_failed_count
                + self.delivery_failed_count
                + self.undelivered_at_shutdown
            )

    def _build_serializer(self) -> AvroSerializer:
        schema_str = self.config.schema_path.read_text(encoding="utf-8")
        parse_schema(json.loads(schema_str))
        sr_client = SchemaRegistryClient({"url": self.config.schema_registry_url})
        if self.config.enforce_schema_registry_compatibility:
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
            key = self.key_serializer(
                record["transaction_id"],
                SerializationContext(self.config.topic, MessageField.KEY),
            )
            val = self.value_serializer(
                record,
                SerializationContext(self.config.topic, MessageField.VALUE),
            )
        except Exception as exc:
            LOGGER.error(
                "Serialization error for transaction_id=%s (%s): %s",
                tx_id,
                type(exc).__name__,
                exc,
            )
            with self._lock:
                self.enqueue_failed_count += 1
            return False

        for attempt in range(1, self.config.enqueue_max_retries + 1):
            try:
                self.producer.produce(
                    self.config.topic,
                    key=key,
                    value=val,
                    on_delivery=self._delivery_report,
                )
                with self._lock:
                    self.enqueued_count += 1
                self.producer.poll(0)
                return True
            except BufferError:
                LOGGER.warning(
                    "Producer queue saturated for transaction_id=%s (attempt %s/%s); "
                    "polling %.2fs to drain buffer...",
                    tx_id,
                    attempt,
                    self.config.enqueue_max_retries,
                    self.config.enqueue_poll_timeout_seconds,
                )
                self.producer.poll(self.config.enqueue_poll_timeout_seconds)
            except Exception as exc:
                LOGGER.error(
                    "Terminal enqueue failure for transaction_id=%s (%s): %s",
                    tx_id,
                    type(exc).__name__,
                    exc,
                )
                with self._lock:
                    self.enqueue_failed_count += 1
                return False

        LOGGER.error(
            "Exhausted %s BufferError retry attempt(s) for transaction_id=%s; record NOT enqueued.",
            self.config.enqueue_max_retries,
            tx_id,
        )
        with self._lock:
            self.enqueue_failed_count += 1
        return False

    def flush(self, timeout: float | None = None) -> DeliverySummary:
        """Drain pending messages and report any messages still undelivered at shutdown."""

        flush_timeout = (
            self.config.flush_timeout_seconds if timeout is None else max(0.1, timeout)
        )
        remaining = int(self.producer.flush(flush_timeout))
        with self._lock:
            self.undelivered_at_shutdown = remaining
            summary = DeliverySummary(
                enqueued_count=self.enqueued_count,
                delivered_count=self.delivered_count,
                enqueue_failed_count=self.enqueue_failed_count,
                delivery_failed_count=self.delivery_failed_count,
                undelivered_at_shutdown=self.undelivered_at_shutdown,
            )

        if remaining > 0:
            LOGGER.error(
                "Producer shutdown timed out after %.1fs with %s undelivered message(s) "
                "(enqueued=%s delivered=%s enqueue_failed=%s delivery_failed=%s)",
                flush_timeout,
                remaining,
                summary.enqueued_count,
                summary.delivered_count,
                summary.enqueue_failed_count,
                summary.delivery_failed_count,
            )
        else:
            LOGGER.info(
                "Producer flush complete: enqueued=%s delivered=%s enqueue_failed=%s "
                "delivery_failed=%s undelivered=%s",
                summary.enqueued_count,
                summary.delivered_count,
                summary.enqueue_failed_count,
                summary.delivery_failed_count,
                summary.undelivered_at_shutdown,
            )
        return summary

    def _delivery_report(self, err: KafkaError | None, msg: Any) -> None:
        with self._lock:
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
                if self.delivered_count % 1_000 == 0:
                    LOGGER.info(
                        "Delivered %s records to %s [partition=%s offset=%s]",
                        self.delivered_count,
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                    )


def load_fixture_records(input_path: Path) -> list[dict[str, Any]]:
    """Load deterministic transaction records from a JSON array file."""

    raw_records = json.loads(input_path.read_text(encoding="utf-8"))
    if not isinstance(raw_records, list):
        raise ValueError(f"Input fixture {input_path} must contain a JSON array of records")

    records: list[dict[str, Any]] = []
    for item in raw_records:
        record = dict(item)
        record["amount"] = _money(record["amount"])
        record["event_time_epoch_us"] = int(record["event_time_epoch_us"])
        record["is_flagged_suspicious"] = bool(record.get("is_flagged_suspicious", False))
        records.append(record)
    return records


def write_manifest(output_path: Path, records: list[dict[str, Any]], summary: DeliverySummary) -> None:
    """Persist produced records and delivery summary for downstream verification."""

    serializable_records = []
    for rec in records:
        copy = dict(rec)
        if isinstance(copy.get("amount"), Decimal):
            copy["amount"] = str(copy["amount"])
        serializable_records.append(copy)

    payload = {
        "summary": {
            "enqueued_count": summary.enqueued_count,
            "delivered_count": summary.delivered_count,
            "enqueue_failed_count": summary.enqueue_failed_count,
            "delivery_failed_count": summary.delivery_failed_count,
            "undelivered_at_shutdown": summary.undelivered_at_shutdown,
            "total_failed": summary.total_failed,
        },
        "records": serializable_records,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def publish_finite_batch(
    producer: TransactionProducer,
    records: list[dict[str, Any]],
) -> DeliverySummary:
    """Publish a finite deterministic list of records and flush until acknowledged."""

    for record in records:
        producer.produce(record)
    return producer.flush()


def run_worker(
    worker_id: int,
    config: SimulatorConfig,
    producer: TransactionProducer,
    stop_event: threading.Event,
) -> None:
    seed = None if config.seed is None else config.seed + worker_id
    factory = TransactionFactory(config.anomaly_rate, seed=seed)
    per_worker_rate = max(config.target_events_per_second / config.worker_count, 0.1)
    sleep_secs = 1.0 / per_worker_rate
    LOGGER.info("Worker %s started (target=%.2f events/s)", worker_id, per_worker_rate)

    while not stop_event.is_set():
        start = time.perf_counter()
        producer.produce(factory.create())
        elapsed = time.perf_counter() - start
        if stop_event.wait(max(0.0, sleep_secs - elapsed)):
            break

    LOGGER.info("Worker %s stopped", worker_id)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka Avro transaction simulator")
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Publish a finite number of generated events and exit (overrides SIMULATOR_MAX_EVENTS).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Deterministic random seed for synthetic generation.",
    )
    parser.add_argument(
        "--input-file",
        type=Path,
        default=None,
        help="Publish exact deterministic records from a JSON file instead of generating random events.",
    )
    parser.add_argument(
        "--output-manifest",
        type=Path,
        default=None,
        help="Write produced records and delivery summary to a JSON file (finite mode only).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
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
            LOGGER.info("Publishing %s fixture record(s) from %s to topic=%s", len(records), args.input_file, config.topic)
        else:
            assert max_events is not None
            factory = TransactionFactory(config.anomaly_rate, seed=seed)
            records = [factory.create() for _ in range(max(0, max_events))]
            LOGGER.info("Publishing %s deterministic record(s) (seed=%s) to topic=%s", len(records), seed, config.topic)

        summary = publish_finite_batch(producer, records)
        if args.output_manifest is not None:
            write_manifest(args.output_manifest, records, summary)

        if summary.total_failed > 0 or summary.delivered_count != len(records):
            LOGGER.error(
                "Finite publish failed: expected=%s delivered=%s total_failed=%s",
                len(records),
                summary.delivered_count,
                summary.total_failed,
            )
            return 1
        return 0

    LOGGER.info(
        "Starting continuous simulator topic=%s bootstrap=%s eps=%s workers=%s",
        config.topic,
        config.bootstrap_servers,
        config.target_events_per_second,
        config.worker_count,
    )
    stop_event = threading.Event()
    signal.signal(signal.SIGINT, lambda s, f: stop_event.set())
    signal.signal(signal.SIGTERM, lambda s, f: stop_event.set())

    threads = [
        threading.Thread(
            target=run_worker,
            name=f"worker-{i}",
            args=(i, config, producer, stop_event),
            daemon=True,
        )
        for i in range(1, config.worker_count + 1)
    ]
    for thread in threads:
        thread.start()

    try:
        while not stop_event.is_set():
            if stop_event.wait(5.0):
                break
            LOGGER.info(
                "Heartbeat: enqueued=%s delivered=%s enqueue_failed=%s delivery_failed=%s",
                producer.enqueued_count,
                producer.delivered_count,
                producer.enqueue_failed_count,
                producer.delivery_failed_count,
            )
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=10)
        summary = producer.flush()

    return 1 if summary.undelivered_at_shutdown > 0 else 0


def ensure_schema_registry_compatibility(
    *,
    schema_registry_client: Any,
    subject: str,
    compatibility: str,
    schema_str: str,
) -> None:
    compatibility = normalize_schema_registry_compatibility(compatibility)
    schema_registry_client.set_compatibility(subject_name=subject, level=compatibility)
    try:
        schema_registry_client.get_latest_version(subject)
    except SchemaRegistryError as exc:
        if getattr(exc, "error_code", None) in {40401, 40403}:
            return
        raise
    if not schema_registry_client.test_compatibility(
        subject,
        Schema(schema_str, "AVRO"),
        version="latest",
    ):
        raise ValueError(f"Avro schema not compatible with latest {subject!r}")


def normalize_schema_registry_compatibility(value: str) -> str:
    normalized = value.strip().upper()
    if normalized not in ALLOWED_SCHEMA_COMPATIBILITY_MODES:
        raise ValueError(f"Unsupported compatibility mode: {value!r}")
    return normalized


if __name__ == "__main__":
    sys.exit(main())
