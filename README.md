# Fintech Real-Time Medallion Lakehouse

![Python Version](https://img.shields.io/badge/python-3.10%2B-blue)
![Apache Flink](https://img.shields.io/badge/flink-1.20.4-orange)
![Apache Iceberg](https://img.shields.io/badge/iceberg-v2-blue)
![Trino](https://img.shields.io/badge/trino-481-vibrant)
![License](https://img.shields.io/badge/license-MIT-green)
![Status](https://img.shields.io/badge/status-phase%202%20streaming%20correctness-blue)

A local, reproducible real-time Medallion Lakehouse (Bronze → Silver → Gold) built with Kafka (KRaft), Confluent Schema Registry, PyFlink, Apache Iceberg v2 on MinIO, Trino, and dbt.

> [!NOTE]
> **Project Scope & Disclosure**  
> This repository is a local educational engineering project validated end-to-end on Docker Desktop and Linux CI. The single-broker Kafka setup does **not** provide broker failover or high availability. See **Remaining Limitations** for Gold analytics and maintenance topics deferred to Phase 3.

---

## Streaming & Lakehouse Semantics

- **Transaction Contract & Precision:** Avro `TransactionEvent` (`simulator/schemas/transaction.avsc`) enforces `DECIMAL(18, 2)` amounts (`bytes` logical decimal) and exact UTC Unix epoch microsecond timestamps (`event_time_epoch_us`), decoded into exact microsecond `TIMESTAMP(6)` values in Flink and Iceberg under `BACKWARD_TRANSITIVE` Schema Registry compatibility.
- **Bronze (`iceberg.bronze.transactions`):** Append-only history of all **successfully Avro-decoded** Kafka events—retaining exact duplicates, conflicting duplicates, and business-invalid decoded records—along with Kafka traceability columns (`kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingest_time`). Bronze contains synthetic raw identifiers (`account_id`, `device_id`) and does **not** store undecodable raw Kafka bytes.
- **Rejected (`iceberg.bronze.transactions_rejected`):** Captures every Avro-decoded record violating business rules (`EMPTY_TRANSACTION_ID`, `EMPTY_ACCOUNT_ID`, `EMPTY_DEVICE_ID`, `INVALID_AMOUNT` for `amount <= 0`, `UNSUPPORTED_CURRENCY` outside `USD/THB/EUR/SGD/JPY`, or `INVALID_EVENT_TIME_EPOCH_US`) with Kafka partition/offset/timestamp metadata.
- **Malformed Wire-Level Avro:** Flink 1.20's `avro-confluent` format does not support ignoring parse errors. Malformed wire payloads are **never silently discarded**: the Flink job fails explicitly after bounded fixed-delay retries (`FLINK_RESTART_ATTEMPTS=3`), surfacing the deserialization error in `/jobs/<jid>/exceptions`.
- **Silver (`iceberg.silver.transactions`):** Unpartitioned Iceberg v2 upsert table created by Flink with `PRIMARY KEY (transaction_id) NOT ENFORCED` and `write.upsert.enabled=true` (retaining `year`, `month`, `day`, `hour` as non-partition columns for Gold compatibility).
  - **Deduplication & Conflict Policy:** Native Flink keyed deduplication (`ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY proctime ASC)` bounded by `FLINK_TABLE_STATE_TTL`, default `1 h`) absorbs duplicates in RocksDB so the **first-seen complete record wins** within TTL without constructing mixed/fabricated payloads. After state TTL expiration or stateless replay, **Iceberg v2 equality deletes** on `transaction_id` guarantee global uniqueness (latest replayed complete record wins). Identical `transaction_id`s are expected to represent the same business transaction; Bronze preserves every conflicting payload for audit/reconciliation.
  - **Late & Out-of-Order Events:** Silver no longer depends on closing a tumbling event-time window. Valid late or out-of-order events are committed immediately on the next checkpoint with their exact original UTC `event_time` without silent watermark drops.
- **Keyed HMAC-SHA256 Pseudonymization:** A minimal JVM `ScalarFunction` (`docker/flink/udf/HmacPseudonymizeFunction.java`) computes deterministic `ACC-HMAC-<sha256>` and `DEV-HMAC-<sha256>` identifiers using `PII_HMAC_KEY` loaded strictly from TaskManager environment variables inside `open()`. The secret never enters SQL text, Flink execution plans, serialized `Configuration`, or logs. Note that deterministic HMAC is **pseudonymization** (stable joinable tokens reversible/linkable with key access), not irreversible anonymization, and Bronze retains raw synthetic source identifiers.
- **Durable Checkpoint Recovery:** RocksDB incremental checkpoints write to a dedicated `s3://flink-checkpoints/` bucket (isolated from `s3://warehouse/`) with `RETAIN_ON_CANCELLATION`. Automatic task failures retry via bounded `fixed-delay` restarts; planned stops or cluster restarts restore exact Kafka offsets and RocksDB dedup state via `submit_job.py --restore-path <chk_uri>`. A fresh submission without `--restore-path` resumes from committed Kafka group offsets with empty RocksDB state while Iceberg v2 upserts preserve Silver uniqueness.

---

## Tech Stack

| Component | Technology | Version / Notes |
|---|---|---|
| **Message Broker** | Apache Kafka (KRaft) + Schema Registry | `confluentinc/cp-kafka:8.2.1` (single broker, 3 partitions, no failover/HA) |
| **Stream Processing** | Apache Flink / PyFlink + JVM HMAC UDF | `1.20.4` (RocksDB incremental backend, S3 checkpoints, `fintech-udfs.jar`) |
| **Table Format & Catalog** | Apache Iceberg v2 + REST Catalog | `1.10.1` REST fixture + PostgreSQL 16 JDBC (`42.7.4`) |
| **Object Storage** | MinIO | S3-compatible local storage via pinned `pgsty/minio` & `pgsty/mc` drop-in images (`warehouse` & `flink-checkpoints` buckets) |
| **Query Engine** | Trino | `481` (Iceberg catalog connector) |
| **Transformations** | dbt-core / dbt-trino | `dbt-core==1.11.11`, `dbt-trino==1.10.2` (`/opt/venv` isolated container) |
| **Python Packaging** | Python 3.12 + `uv` | Pinned via `pyproject.toml` and `uv.lock` |
| **Orchestration & CI** | Docker Compose v2 + GitHub Actions | Isolated Compose project support + clean-checkout E2E acceptance suite |

---

## Setup & Local Workflow

Routine startup commands preserve existing persistent volumes and tables.

### 1. Clone and install host dependencies

```bash
git clone https://github.com/Brightpmk/fintech-realtime-lakehouse.git
cd fintech-realtime-lakehouse
uv sync --frozen
```

### 2. Configure environment variables

Copy `.env.example` to `.env` and populate all required secrets (`PII_HMAC_KEY`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `ICEBERG_CATALOG_DB_PASSWORD`; existing `.env` files using `PII_HASH_SALT` remain supported as a fallback):

```bash
cp .env.example .env
python -c "import secrets; print(f'AWS_ACCESS_KEY_ID=admin\nAWS_SECRET_ACCESS_KEY={secrets.token_urlsafe(32)}\nAWS_REGION=us-east-1\nAWS_DEFAULT_REGION=us-east-1\nPII_HMAC_KEY={secrets.token_hex(32)}\nICEBERG_CATALOG_DB_NAME=iceberg\nICEBERG_CATALOG_DB_USER=iceberg\nICEBERG_CATALOG_DB_PASSWORD={secrets.token_urlsafe(24)}\nTRINO_USER=admin')"
```

### 3. Build images and start the stack

```bash
docker compose -f docker/docker-compose.yml --profile dbt build
docker compose -f docker/docker-compose.yml up -d
```

### 4. Initialize Iceberg namespaces and Bronze tables

```bash
uv run python storage/iceberg_init.py
```

### 5. Submit the PyFlink job (idempotent; initializes Iceberg v2 Silver upsert table)

```bash
docker compose -f docker/docker-compose.yml exec -T flink-jobmanager python3 /opt/flink/jobs/submit_job.py
```

### 6. Produce transactions

```bash
# Continuous synthetic stream (Ctrl+C drains and flushes gracefully):
uv run python simulator/main_generator.py

# Deterministic finite batch:
uv run python simulator/main_generator.py --max-events 50 --seed 42
```

### 7. Run dbt Gold models and Silver/Gold data quality tests

```bash
docker compose -f docker/docker-compose.yml --profile dbt run --rm dbt-runner
```

### 8. Verify data in Trino & stop gracefully

```bash
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT count(*) FROM iceberg.bronze.transactions"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT count(*) FROM iceberg.silver.transactions"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT reject_reason, count(*) FROM iceberg.bronze.transactions_rejected GROUP BY 1"
docker compose -f docker/docker-compose.yml down
```

---

## Recovery & Malformed Avro Procedures

### Checkpoint Restoration (Planned Stop / Failure Recovery)

1. Identify the latest completed externalized checkpoint path from Flink REST (`http://localhost:8082/jobs/<jid>/checkpoints`, field `latest.completed.external_path`, e.g. `s3://flink-checkpoints/kafka-to-iceberg/<jid>/chk-<N>`).
2. Cancel the active job if still running: `curl -X PATCH "http://localhost:8082/jobs/<jid>?mode=cancel"`.
3. Restore the job from the retained checkpoint:
   ```bash
   docker compose -f docker/docker-compose.yml exec -T flink-jobmanager \
     python3 /opt/flink/jobs/submit_job.py --restore-path "s3://flink-checkpoints/kafka-to-iceberg/<jid>/chk-<N>"
   ```

### Diagnosing & Recovering from Malformed Avro Poison Pills

1. Inspect `/jobs/<jid>/exceptions` on Flink Web UI (`http://localhost:8082`) to confirm the Avro/Schema Registry deserialization error.
2. Identify the stalled partition and uncommitted offset with `kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group flink-kafka-to-iceberg`, then inspect and archive the single bad record with `kafka-console-consumer --bootstrap-server kafka:29092 --topic financial.transactions --partition <P> --offset <O> --max-messages 1 --formatter-property print.key=true --formatter-property print.offset=true`.
3. Reset **only the affected partition** past the bad offset (`kafka-consumer-groups --bootstrap-server kafka:29092 --group flink-kafka-to-iceberg --topic financial.transactions:<P> --reset-offsets --to-offset <O+1> --execute`) and resubmit the job cleanly (`submit_job.py`).

### Rebuilding Pre-Phase-2 Persistent Environments

Phase 2 changes the Bronze/Rejected schemas (adding Kafka traceability columns), converts Silver to an unpartitioned Iceberg v2 primary-key upsert table, and changes pseudonymization to HMAC-SHA256. Existing volumes are **never** deleted automatically. To start fresh on this project only:

```bash
docker compose -f docker/docker-compose.yml --profile dbt --profile maintenance down -v
```
Then repeat Steps 3–7 above.

---

## Automated Verification

```bash
# Offline behavioral unit tests + dbt parse
uv run python -m unittest discover -s tests -p "test_*.py" -v
cd dbt_lakehouse && uv run dbt parse --profiles-dir . && cd ..

# Full isolated clean-checkout Phase 2 acceptance suite (disposable Compose project)
uv run python scripts/smoke_test.py --clean-checkout
```

---

## Remaining Limitations (Deferred to Phase 3)

- **Single-broker Kafka:** No broker failover or high availability.
- **Gold analytics & backfills:** `gold_fraud_alerts` thresholds are not currency-normalized, `gold_hourly_liquidity` assumes UTC session timezone in Trino, and incremental backfill vars interact with the 48-hour lookback window.
- **Iceberg maintenance:** `remove_orphan_files` remains disabled by default (`ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=false`) until full maintenance validation and equality-delete compaction strategy in Phase 3.
- **Local security posture:** Trino (`ALLOW_ALL`), Kafka (`PLAINTEXT`), Schema Registry, Iceberg REST, and Flink Web UI are unauthenticated localhost services.

---

## License

MIT — see [LICENSE](LICENSE).
