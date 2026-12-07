# Fintech Real-Time Medallion Lakehouse

![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![Apache Flink](https://img.shields.io/badge/flink-1.20.4-orange)
![Apache Iceberg](https://img.shields.io/badge/iceberg-v2-blue)
![Trino](https://img.shields.io/badge/trino-481-vibrant)
![License](https://img.shields.io/badge/license-MIT-green)

A reproducible, local real-time Medallion Lakehouse (**Bronze → Silver → Gold**) built with Apache Kafka (KRaft), Confluent Schema Registry, PyFlink, Apache Iceberg v2 on MinIO, Trino, and dbt.

> [!NOTE]
> **Scope Disclosure:** This repository is a local, limited-scale engineering project verified end to end in disposable Docker environments. Real-time streaming ingestion (Kafka → Flink → Bronze/Rejected/Silver) runs continuously, while Gold analytics (`dbt-runner`) and Iceberg table maintenance (`iceberg-maintenance`) execute separately as on-demand batch jobs. It does not provide production high availability, authentication, broker failover, or immutable financial ledger guarantees.

---

## Architecture & Component Responsibilities

```text
[simulator/main_generator.py]  ──(Avro / Schema Registry)──▶  [Kafka (KRaft, 3 partitions)]
                                                                       │
                                                                       ▼
                                                       [PyFlink + JVM HMAC UDF]
                                                       (RocksDB + S3 checkpoints)
                                                          │        │        │
                                       ┌──────────────────┘        │        └──────────────────┐
                                       ▼                           ▼                           ▼
                          iceberg.bronze.transactions   bronze.transactions_rejected   iceberg.silver.transactions
                          (append-only, day(event_time))     (business-invalid)        (unpartitioned Iceberg v2 PK)
                                                                                               │
                                                             ┌─────────────────────────────────┘
                                                             ▼ (on-demand batch via Trino)
                                                     [dbt-runner (Gold)]
                                                     ├─ gold_fraud_alerts
                                                     └─ gold_hourly_transaction_metrics
```

| Component | Technology | Role |
| --- | --- | --- |
| **Producer** | Python 3.12 + `confluent-kafka[avro]==2.8.2` | Generates synthetic or fixture Avro transactions, enforces `BACKWARD_TRANSITIVE` compatibility, handles `BufferError` backpressure, and tracks delivery outcomes (`simulator/main_generator.py`). |
| **Broker & Registry** | `confluentinc/cp-kafka:8.2.1` + `cp-schema-registry:8.2.1` | Single-broker KRaft Kafka with explicit 3-partition topic creation (`kafka-init`) and Avro schema management. |
| **Stream Processing** | Apache Flink `1.20.4` + JVM HMAC UDF | Decodes Avro with exact microsecond UTC `TIMESTAMP(6)`, validates business rules, deduplicates Silver with RocksDB + Iceberg v2 upserts, and checkpoints to `s3://flink-checkpoints/`. Connector JARs are SHA-256 verified at build time (`docker/flink/install_jars.py`). |
| **Catalog & Storage** | Iceberg REST `1.10.1` + PostgreSQL 16 + MinIO | PostgreSQL-backed Iceberg REST catalog (`postgresql-42.7.4.jar`, SHA-256 verified) over MinIO (`pgsty/minio` & `pgsty/mc` community rebuilds pinned by immutable SHA-256 digest since upstream MinIO discontinued pre-built Community images in Oct 2025). |
| **Query & Analytics** | Trino `481` + `dbt-core==1.11.11` / `dbt-trino==1.10.2` | Serves interactive SQL queries, builds Gold analytical tables atomically, runs Silver/Gold data tests, and executes Iceberg maintenance procedures. |

---

## Medallion Data Semantics

### Contract & Time Semantics
- `simulator/schemas/transaction.avsc` defines `amount` as Avro `bytes` logical `decimal(18, 2)` and `event_time_epoch_us` as UTC Unix epoch microseconds (`long`).
- Flink, Trino, and dbt all operate in canonical **UTC** with microsecond `TIMESTAMP(6)` precision (`event_time`) and no manual `year/month/day/hour` columns.

### Bronze, Rejected, and Silver (Continuous Streaming)
- **`iceberg.bronze.transactions`:** Append-only history of every successfully Avro-decoded Kafka event (including duplicates and business-invalid records) with `kafka_partition`, `kafka_offset`, `kafka_timestamp`, and `ingest_time`. Uses native Iceberg hidden daily partitioning (`day(event_time)`). Contains raw synthetic source identifiers and does not capture undecodable wire bytes.
- **`iceberg.bronze.transactions_rejected`:** Unpartitioned table storing decoded records that fail business validation (`EMPTY_TRANSACTION_ID`, `EMPTY_ACCOUNT_ID`, `EMPTY_DEVICE_ID`, `INVALID_AMOUNT` for `amount <= 0`, `UNSUPPORTED_CURRENCY` outside `USD/THB/EUR/SGD/JPY`, or `INVALID_EVENT_TIME_EPOCH_US`) with Kafka traceability metadata.
- **`iceberg.silver.transactions`:** Unpartitioned Iceberg v2 upsert table (`PRIMARY KEY (transaction_id) NOT ENFORCED`, `write.upsert.enabled=true`) with keyed HMAC-SHA256 pseudonymized `account_id` (`ACC-HMAC-...`) and `device_id` (`DEV-HMAC-...`).
  - **Deduplication & Conflict Policy:** Native Flink keyed deduplication (`ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY proctime ASC)` bounded by `FLINK_TABLE_STATE_TTL`, default `1 h`) retains the **first-seen complete record** within TTL. After state TTL expiry or stateless replay, **Iceberg v2 equality deletes** on `transaction_id` enforce global uniqueness (the latest complete replayed record replaces the prior row without mixing fields). Bronze retains every conflicting arrival for auditability.
  - **Late & Out-of-Order Events:** Valid late or out-of-order events are committed on the next checkpoint with their exact original UTC `event_time`; no event-time watermark drops exist.
  - **Pseudonymization Boundary:** `docker/flink/udf/HmacPseudonymizeFunction.java` reads `PII_HMAC_KEY` strictly from TaskManager container environment variables in `open()`, keeping the key out of SQL text, execution plans, serialized config, and logs. Deterministic HMAC provides joinable pseudonymization (not irreversible anonymization), and Bronze retains raw synthetic identifiers.

### Gold Analytics (Separate On-Demand Batch via dbt)
- **Refresh & Backfill Strategy:** Both Gold models use atomic full-table replacement (`materialized='table'` via Iceberg `CREATE OR REPLACE TABLE`). At this project's local scale, full rebuilds guarantee idempotent reruns and ensure that Silver upserts changing amount, suspicious flag, fraud eligibility, currency, or UTC event hour never leave stale fraud alerts, stale aggregate groups, or double-counted metrics. Historical backfills of any age ingested into Silver automatically appear on the next `dbt run` with no lookback cutoff overriding them.
- **`iceberg.gold.gold_fraud_alerts`:** Transparent deterministic rule alerts using explicitly synthetic currency-specific thresholds (not an FX conversion pipeline or ML fraud detector), separating independent rule matches (`fraud_rule_matched`, `fraud_rule_reason`) from simulator metadata (`is_simulator_flagged`, `alert_source` in `RULE_ONLY`, `SIMULATOR_ONLY`, `RULE_AND_SIMULATOR`):
  - High-amount thresholds: `USD > 10,000`, `EUR > 9,000`, `SGD > 13,500`, `THB > 350,000`, `JPY > 1,500,000` (`HIGH_AMOUNT` / `HIGH_AMOUNT_HIGH_RISK_LOCATION`).
  - Elevated + synthetic high-risk location (`lagos`, `sao paulo`, `new york`, `bangkok`): `USD > 5,000`, `EUR > 4,500`, `SGD > 6,750`, `THB > 175,000`, `JPY > 750,000` (`ELEVATED_AMOUNT_HIGH_RISK_LOCATION`).
- **`iceberg.gold.gold_hourly_transaction_metrics`:** One row per UTC hour and currency (`hourly_metric_key = YYYY-MM-DDTHH:00:00Z|CURRENCY`) with exact decimal `transaction_count`, `total_transaction_amount`, `avg_transaction_amount`, `flagged_transaction_count`, and `flagged_transaction_rate`. Monetary amounts are never summed across currencies.

---

## Quickstart

Routine startup commands preserve existing persistent volumes and tables.

### 1. Install host dependencies and configure `.env`

```bash
uv sync --frozen
cp .env.example .env
python -c "import secrets; print(f'AWS_ACCESS_KEY_ID=admin\nAWS_SECRET_ACCESS_KEY={secrets.token_urlsafe(32)}\nAWS_REGION=us-east-1\nAWS_DEFAULT_REGION=us-east-1\nPII_HMAC_KEY={secrets.token_hex(32)}\nICEBERG_CATALOG_DB_NAME=iceberg\nICEBERG_CATALOG_DB_USER=iceberg\nICEBERG_CATALOG_DB_PASSWORD={secrets.token_urlsafe(24)}\nTRINO_USER=admin')"
```

Paste the generated values into `.env` (never commit `.env`).

### 2. Build images, start the stack, initialize Iceberg, and submit Flink

```bash
docker compose -f docker/docker-compose.yml --profile dbt build
docker compose -f docker/docker-compose.yml up -d
uv run python storage/iceberg_init.py
docker compose -f docker/docker-compose.yml exec -T flink-jobmanager python3 /opt/flink/jobs/submit_job.py
```

### 3. Produce transactions and build Gold analytics

```bash
# Finite deterministic batch (or omit --max-events for continuous stream; Ctrl+C flushes gracefully)
uv run python simulator/main_generator.py --max-events 100 --seed 42

# Run Gold models + Silver/Gold dbt tests
docker compose -f docker/docker-compose.yml --profile dbt run --rm dbt-runner
```

### 4. Query results and stop gracefully

```bash
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT * FROM iceberg.gold.gold_hourly_transaction_metrics ORDER BY event_hour_utc DESC, currency LIMIT 10"
docker compose -f docker/docker-compose.yml exec -T trino trino --execute "SELECT transaction_id, currency, amount, fraud_rule_reason, alert_source FROM iceberg.gold.gold_fraud_alerts LIMIT 10"
docker compose -f docker/docker-compose.yml down
```

---

## Recovery & Maintenance Procedures

### Checkpoint Restoration (Planned Stop or JobManager Restart)
1. Locate `latest.completed.external_path` from `http://localhost:8082/jobs/<jid>/checkpoints` (e.g., `s3://flink-checkpoints/kafka-to-iceberg/<jid>/chk-<N>`).
2. Cancel the job if running: `curl -X PATCH "http://localhost:8082/jobs/<jid>?mode=cancel"`.
3. Restore offsets and RocksDB state:
   ```bash
   docker compose -f docker/docker-compose.yml exec -T flink-jobmanager \
     python3 /opt/flink/jobs/submit_job.py --restore-path "s3://flink-checkpoints/kafka-to-iceberg/<jid>/chk-<N>"
   ```

### Malformed Avro Poison-Pill Recovery
Flink's `avro-confluent` format fails explicitly after bounded retries (`FLINK_RESTART_ATTEMPTS=3`) rather than silently dropping bad bytes:
1. Inspect `http://localhost:8082/jobs/<jid>/exceptions` to confirm the Avro/Schema Registry deserialization error.
2. Identify the stalled partition `<P>` and uncommitted offset `<O>` (`kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group flink-kafka-to-iceberg`), and archive the bad record:
   ```bash
   docker compose -f docker/docker-compose.yml exec -T kafka kafka-console-consumer \
     --bootstrap-server kafka:29092 --topic financial.transactions \
     --partition <P> --offset <O> --max-messages 1 \
     --formatter-property print.key=true --formatter-property print.offset=true
   ```
3. Reset **only the affected partition** past `<O>` and resubmit cleanly:
   ```bash
   docker compose -f docker/docker-compose.yml exec -T kafka kafka-consumer-groups \
     --bootstrap-server kafka:29092 --group flink-kafka-to-iceberg \
     --topic financial.transactions:<P> --reset-offsets --to-offset <O+1> --execute
   docker compose -f docker/docker-compose.yml exec -T flink-jobmanager python3 /opt/flink/jobs/submit_job.py
   ```

### Iceberg Maintenance
`storage/iceberg_maintenance.py` runs one deterministic maintenance pass over all five tables (`bronze.transactions`, `bronze.transactions_rejected`, `silver.transactions`, `gold_fraud_alerts`, `gold_hourly_transaction_metrics`):
1. `optimize(file_size_threshold => '128MB')` (compacts small Parquet files and materializes Silver equality delete files into compacted data files)
2. `optimize_manifests`
3. `expire_snapshots(retention_threshold => '7d', retain_last => 10)` (enforcing the Trino catalog `7d` floor)
4. `remove_orphan_files(retention_threshold => '7d')` — **disabled by default** (`ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=false`). When explicitly enabled, a pre-flight check verifies every target table lives under its own isolated `s3://warehouse/<schema>/<table>-.../` root with no legacy `s3://warehouse/data/` path, external `write.data.path`, or cross-table overlap; unsafe legacy layouts abort before any files are deleted.

```bash
# Safe default pass (optimize + optimize_manifests + expire_snapshots)
docker compose -f docker/docker-compose.yml --profile maintenance run --rm iceberg-maintenance

# Explicit pass including isolation-guarded remove_orphan_files (>= 7d floor)
docker compose -f docker/docker-compose.yml --profile maintenance run --rm \
  -e ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=true iceberg-maintenance
```

### Rebuilding Older Persistent Volumes
Schema changes removing manual `year/month/day/hour` columns and replacing `gold_hourly_liquidity` with `gold_hourly_transaction_metrics` are not auto-migrated. Existing volumes are never deleted automatically; to reset **this project only**:
```bash
docker compose -f docker/docker-compose.yml --profile dbt --profile maintenance down -v
```

---

## Automated Verification

```bash
# Offline static & behavioral unit checks (CI default)
uv run python -m unittest discover -s tests -p "test_*.py" -v
cd dbt_lakehouse && uv run dbt parse --profiles-dir . && cd ..

# Full clean-checkout end-to-end acceptance suite in a disposable Compose project
uv run python scripts/smoke_test.py --clean-checkout
```

GitHub Actions (`.github/workflows/ci.yml`) runs static compilation, Compose validation, unit tests, and `dbt parse` on every push/PR, and exposes a manual `workflow_dispatch` job (`lakehouse-smoke`) for the full end-to-end clean-checkout suite.

---

## Known Limitations

- **Single-node / no HA:** Single-broker KRaft Kafka, single Flink JobManager (no ZooKeeper/K8s HA), and single-node Trino/MinIO/PostgreSQL. TaskManager crashes recover automatically via JobManager; JobManager crashes require manual `--restore-path` resubmission.
- **Recovery semantics:** TaskManager crash recovery restores committed checkpoints (`EXACTLY_ONCE` Flink checkpointing + Iceberg commits). Poison-pill recovery requires starting fresh from consumer-group offsets (clearing RocksDB dedup state); Silver uniqueness remains enforced by Iceberg v2 primary-key upserts, though post-reset duplicates of pre-reset IDs overwrite rather than retain first-seen.
- **Gold scaling boundary:** Atomic full-table Gold rebuilds are simple and exact at local project scale; multi-terabyte production tables would require incremental CDC or partitioned immutable-cutoff strategies.
- **Unauthenticated localhost services:** Trino (`ALLOW_ALL`), Kafka (`PLAINTEXT`), Schema Registry, Iceberg REST, and Flink Web UI have no authentication and must not be exposed outside localhost.
- **Orphan-file & delete-file retention:** Trino enforces a 7-day minimum retention floor (`iceberg.remove-orphan-files.min-retention=7d`, `iceberg.expire-snapshots.min-retention=7d`), so files younger than 7 days remain on object storage until snapshots expire, and a single Trino 481 `optimize` pass reduces (rather than always eliminating to zero) active Silver equality-delete files.

## License

MIT — see [LICENSE](LICENSE).
