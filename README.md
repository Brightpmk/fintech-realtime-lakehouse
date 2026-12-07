# Fintech Real-Time Medallion Lakehouse

![Python Version](https://img.shields.io/badge/python-3.10%2B-blue)
![Apache Flink](https://img.shields.io/badge/flink-1.20.4-orange)
![Apache Iceberg](https://img.shields.io/badge/iceberg-v2-blue)
![Trino](https://img.shields.io/badge/trino-481-vibrant)
![License](https://img.shields.io/badge/license-MIT-green)
![Status](https://img.shields.io/badge/status-phase%201%20baseline-blue)

A local, reproducible sandbox for a real-time Medallion Lakehouse (Bronze → Silver → Gold). This project simulates Avro-encoded financial transactions into Kafka, processes them with PyFlink into Apache Iceberg v2 tables on MinIO, and computes Gold analytical marts with dbt on Trino.

> [!NOTE]
> **Project Scope & Disclosure**  
> This repository is an active educational engineering project designed to run locally on Docker Desktop or Linux CI. It prioritizes reproducibility and verified baseline behavior over simulated multi-node high availability. See **Remaining Limitations** below for streaming and analytics semantics scheduled for Phases 2 and 3.

---

## Architecture & Core Capabilities

- **Single-Broker Kafka (KRaft) + Confluent Schema Registry:** Single-broker local KRaft deployment with explicit idempotent topic initialization (`financial.transactions`, 3 partitions, replication factor 1) and `BACKWARD_TRANSITIVE` Avro compatibility enforcement. **This local deployment does not provide broker failover or high availability.**
- **Reliable Avro Producer:** Multi-threaded Python simulator (`simulator/main_generator.py`) with Kafka producer idempotence (`enable.idempotence=True`, `acks=all`), bounded `BufferError` backpressure retries, delivery/failure accounting, graceful shutdown draining, and a deterministic finite publishing mode for integration testing.
- **Self-Contained PyFlink Image & Idempotent Submission:** Custom Flink `1.20.4` image downloads and SHA-256-verifies Hadoop, Kafka, Confluent Avro, Iceberg Flink runtime, and Iceberg AWS bundle JARs at build time and packages `streaming/jobs/` directly into `/opt/flink/jobs/` (no manual JAR downloads or `docker cp`). `submit_job.py` prevents duplicate submissions and verifies the job reaches `RUNNING`.
- **Isolated Apache Iceberg v2 Storage on MinIO + PostgreSQL Catalog:** Each Iceberg table uses its catalog-assigned isolated storage path under `s3://warehouse/<schema>/<table>/`, while Flink RocksDB checkpoints write to a separate `s3://flink-checkpoints/` bucket. Unsafe orphan-file deletion is disabled by default pending Phase 3 validation.
- **Containerized dbt-Trino Gold Layer:** The `dbt-runner` container installs its `uv` virtual environment at `/opt/venv` (outside the `/workspace` bind mount) so it works identically on Windows Docker Desktop and Linux CI without relying on a host `.venv`.
- **Shared Trino Statement Client & Verified Readiness:** `storage/trino_client.py` handles Trino `/v1/statement` `nextUri` pagination, intermediate result accumulation, SQL error detection, and bounded timeouts across `iceberg_init.py`, `wait_for_silver.py`, and `iceberg_maintenance.py`.

---

## Tech Stack

| Component | Technology | Version / Notes |
|---|---|---|
| **Message Broker** | Apache Kafka (KRaft) + Schema Registry | `confluentinc/cp-kafka:8.2.1` (single broker, 3 partitions) |
| **Stream Processing** | Apache Flink / PyFlink | `1.20.4` (RocksDB incremental backend, S3 checkpoints) |
| **Table Format & Catalog** | Apache Iceberg v2 + REST Catalog | `1.10.1` REST fixture + PostgreSQL 16 JDBC (`42.7.4`) |
| **Object Storage** | MinIO | S3-compatible local storage via pinned `pgsty/minio` & `pgsty/mc` drop-in images (`warehouse` & `flink-checkpoints` buckets) |
| **Query Engine** | Trino | `481` (Iceberg catalog connector) |
| **Transformations** | dbt-core / dbt-trino | `dbt-core==1.11.11`, `dbt-trino==1.10.2` |
| **Python Packaging** | Python 3.12 + `uv` | Pinned via `pyproject.toml` and `uv.lock` |
| **Local Orchestration & CI** | Docker Compose v2 + GitHub Actions | Isolated Compose project support + repeatable E2E smoke test |

---

## Prerequisites

- **Docker Desktop** (Windows/macOS) or **Docker Engine + Compose v2** (Linux)
- **Python 3.12** and **[uv](https://docs.astral.sh/uv/)** on the host machine

---

## Setup & Local Workflow

All routine startup commands preserve existing persistent volumes and tables.

### 1. Clone and install host dependencies

```bash
git clone https://github.com/Brightpmk/fintech-realtime-lakehouse.git
cd fintech-realtime-lakehouse
uv sync --frozen
```

### 2. Configure environment variables

Copy `.env.example` to `.env` and populate all required secrets (there are no hardcoded fallback passwords for MinIO, Postgres, or `PII_HASH_SALT`):

```bash
cp .env.example .env
```

You can generate valid local development values in one command (do not commit `.env`):

```bash
python -c "import secrets; print(f'AWS_ACCESS_KEY_ID=admin\nAWS_SECRET_ACCESS_KEY={secrets.token_urlsafe(32)}\nAWS_REGION=us-east-1\nAWS_DEFAULT_REGION=us-east-1\nPII_HASH_SALT={secrets.token_hex(32)}\nICEBERG_CATALOG_DB_NAME=iceberg\nICEBERG_CATALOG_DB_USER=iceberg\nICEBERG_CATALOG_DB_PASSWORD={secrets.token_urlsafe(24)}\nTRINO_USER=admin')"
```

### 3. Build custom images and start the stack

```bash
docker compose -f docker/docker-compose.yml --profile dbt build
docker compose -f docker/docker-compose.yml up -d
docker compose -f docker/docker-compose.yml ps
```

Starting the stack automatically runs:
- `minio-init` (creates isolated `warehouse` and `flink-checkpoints` buckets)
- `kafka-init` (idempotently creates `financial.transactions` with 3 partitions and replication factor 1)

### 4. Initialize Iceberg namespaces and streaming tables

```bash
uv run python storage/iceberg_init.py
```

### 5. Submit the PyFlink streaming job (idempotent)

```bash
docker compose -f docker/docker-compose.yml exec -T flink-jobmanager python3 /opt/flink/jobs/submit_job.py
```

Running this command again while `fintech-kafka-to-iceberg` is active safely skips duplicate submission.

### 6. Produce transactions

Continuous stream (stop with `Ctrl+C` for graceful drain and flush):

```bash
uv run python simulator/main_generator.py
```

Or deterministic finite batch (e.g., 50 seeded events):

```bash
uv run python simulator/main_generator.py --max-events 50 --seed 42
```

### 7. Run dbt Gold models and Silver/Gold data quality tests

```bash
docker compose -f docker/docker-compose.yml --profile dbt run --rm dbt-runner
```

`dbt-runner` waits for committed Silver rows (`storage/wait_for_silver.py`), then runs `dbt debug`, `dbt run --select gold`, and `dbt test --select source:silver gold`.

### 8. Verify data in Trino

```bash
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT count(*) FROM iceberg.bronze.transactions"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT count(*) FROM iceberg.silver.transactions"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT * FROM iceberg.gold.gold_hourly_liquidity ORDER BY hour_bucket DESC, currency LIMIT 10"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT alert_reason, count(*) FROM iceberg.gold.gold_fraud_alerts GROUP BY 1"
```

### 9. Graceful shutdown (preserves persistent volumes)

```bash
docker compose -f docker/docker-compose.yml down
```

---

## Automated Verification & End-to-End Smoke Test

### Offline behavioral unit tests & static checks

```bash
uv run python -m unittest discover -s tests -p "test_*.py" -v
cd dbt_lakehouse && uv run dbt parse --profiles-dir . && cd ..
```

### Full isolated clean-checkout end-to-end smoke test

Runs the entire pipeline (`Simulator → Schema Registry → Kafka → PyFlink → Iceberg Bronze/Silver → Trino → dbt Gold + Tests`) in a disposable Compose project with ephemeral secrets and free host ports, then cleans up only the disposable project:

```bash
uv run python scripts/smoke_test.py --clean-checkout
```

---

## Rebuilding Pre-Phase-1 Tables for Isolated Storage Paths

`CREATE TABLE IF NOT EXISTS` in `storage/iceberg_init.py` does not alter existing tables created before Phase 1 (which previously shared `write.data.path = 's3://warehouse/data'`). Existing persistent volumes are never deleted automatically.

If you have an older local `fintech-realtime-lakehouse` environment and want fresh isolated table locations:

1. Stop only this project's stack and explicitly remove only this project's volumes:
   ```bash
   docker compose -f docker/docker-compose.yml --profile dbt --profile maintenance down -v
   ```
2. Rebuild images and follow Steps 3–7 above.

---

## Project Structure

```text
.
├── .github/workflows/ci.yml       # Static checks (PR/push) + manual E2E smoke test
├── dbt_lakehouse/                 # dbt project for Gold models & Silver/Gold tests on Trino
│   ├── macros/                    # Schema naming and sargable partition pruning macros
│   ├── models/gold/               # gold_fraud_alerts, gold_hourly_liquidity, schema.yml
│   └── tests/                     # Singular SQL assertions on Gold tables
├── docker/                        # Container definitions & Docker Compose topology
│   ├── dbt/Dockerfile             # Python 3.12 + uv dbt runner (/opt/venv isolated)
│   ├── flink/Dockerfile           # Flink 1.20.4 + PyFlink + verified JARs + streaming jobs
│   ├── iceberg-rest/Dockerfile    # Iceberg REST catalog + verified Postgres JDBC driver
│   ├── trino/catalog/             # Trino Iceberg REST + MinIO catalog properties
│   └── docker-compose.yml         # Local services topology (project-scoped, configurable ports)
├── scripts/
│   └── smoke_test.py              # Repeatable isolated end-to-end verification harness
├── simulator/
│   ├── schemas/transaction.avsc   # Avro transaction event contract
│   └── main_generator.py          # Kafka Avro producer (continuous & finite modes)
├── storage/
│   ├── trino_client.py            # Shared Trino /v1/statement HTTP client
│   ├── iceberg_init.py            # Isolated Iceberg v2 namespace and table initializer
│   ├── iceberg_maintenance.py     # Trino Iceberg compaction/expiration (orphan cleanup disabled)
│   └── wait_for_silver.py         # Condition-based Silver readiness gate
├── streaming/jobs/
│   ├── config.py                  # Flink job environment configuration and validation
│   ├── kafka_to_iceberg.py        # PyFlink Table API Bronze/Rejected/Silver streaming job
│   └── submit_job.py              # Idempotent Flink job submitter with RUNNING verification
└── tests/                         # Offline behavioral unit tests (unittest)
```

---

## Remaining Limitations (Deferred to Phases 2 & 3)

- **Single-broker Kafka:** No broker failover or high availability.
- **Window-scoped Silver deduplication:** `kafka_to_iceberg.py` deduplicates within a 1-minute event-time `TUMBLE` window (`GROUP BY window_start, window_end, transaction_id`); duplicates spanning window boundaries or late arrivals past the watermark are not yet addressed (Phase 2).
- **Malformed Avro rejection:** `bronze.transactions_rejected` only captures SQL-level contract violations (e.g., out-of-range `event_time_epoch_us`); corrupted Avro wire payloads still fail deserialization at the Kafka source (Phase 2).
- **PII pseudonymization:** Salted SHA-256 is interpolated in Flink SQL (visible in the Flink job graph); HMAC/vault-backed pseudonymization is deferred to Phase 2.
- **Gold modeling & backfills:** `gold_fraud_alerts` thresholds are not yet currency-normalized, `gold_hourly_liquidity` assumes UTC session timezone in Trino, and incremental backfill vars interact with the 48-hour lookback cutoff (Phase 2).
- **Iceberg orphan-file cleanup & full maintenance:** `remove_orphan_files` is disabled by default (`ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=false`) until full maintenance validation in Phase 3.
- **Local-only security posture:** Trino (`ALLOW_ALL`), Kafka (`PLAINTEXT`), Schema Registry, Iceberg REST, and Flink Web UI are unauthenticated and intended strictly for localhost development.

---

## License

MIT — see [LICENSE](LICENSE).
