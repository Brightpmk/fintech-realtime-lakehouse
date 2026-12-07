"""Repeatable isolated end-to-end acceptance test for the FinTech Real-Time Lakehouse.

Validates Phase 1 and Phase 2 correctness, storage, security, schema evolution,
transient crash recovery, checkpoint restoration, and poison-pill recovery in a
disposable Docker Compose project:
  1. Valid transactions, exact duplicates, cross-window duplicates, conflicting duplicates
  2. Business-invalid Avro-valid records routed to bronze.transactions_rejected with Kafka metadata
  3. Out-of-order and late valid events (no silent watermark drops)
  4. Microsecond TIMESTAMP(6) and DECIMAL(18, 2) precision preservation
  5. Unexpected TaskManager SIGKILL recovery with in-flight uncommitted events + Bronze offset multiplicity
  6. Planned cancel + produce-while-down + explicit --restore-path checkpoint restoration
  7. Live Schema Registry BACKWARD_TRANSITIVE evolution (breaking rejection + v2 produce/consume)
  8. Keyed HMAC-SHA256 pseudonymization stability and zero secret leakage in plans/logs
  9. dbt Gold models + Silver/Gold tests + per-table Iceberg storage root isolation
 10. Malformed wire-level Avro failure + documented diagnosis/quarantine/partition-offset recovery
 11. State-TTL expiry / repeated-key Iceberg v2 equality-delete upsert verification (content = 2)
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from simulator.main_generator import (  # noqa: E402
    ensure_schema_registry_compatibility,
    epoch_microseconds,
)
from storage.trino_client import TrinoClient, TrinoConfig  # noqa: E402


def allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_json(url: str, *, method: str = "GET", timeout: float = 10.0) -> Any:
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8").strip()
        return json.loads(body) if body else {}


def wait_for(description: str, check_fn, *, timeout: float, interval: float = 2.0) -> Any:
    deadline = time.monotonic() + timeout
    last_err = "condition returned falsy"
    while True:
        try:
            res = check_fn()
            if res:
                return res
        except Exception as exc:
            last_err = str(exc)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out after {timeout:.0f}s waiting for {description} ({last_err})")
        time.sleep(interval)


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout: float = 600.0,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (exit={proc.returncode}): {' '.join(cmd)}\n"
            f"--- STDOUT ---\n{proc.stdout}\n--- STDERR ---\n{proc.stderr}"
        )
    return proc


def prepare_clean_checkout(source_root: Path, dest_dir: Path) -> Path:
    """Copy only tracked/non-ignored files (skipping unrelated nested Git repos)."""

    res = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=str(source_root),
        capture_output=True,
        text=True,
        check=True,
    )
    copied = 0
    for rel in res.stdout.splitlines():
        rel = rel.strip()
        if not rel or rel.endswith("/"):
            continue
        top = rel.split("/", 1)[0]
        if (source_root / top / ".git").exists():
            continue
        src = source_root / rel
        if not src.is_file():
            continue
        dst = dest_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        copied += 1

    for forbidden in ("tmp", ".env", ".venv"):
        if (dest_dir / forbidden).exists():
            raise RuntimeError(f"Clean checkout snapshot unexpectedly contains {forbidden}")

    print(f"[smoke] Clean checkout snapshot ready at {dest_dir} ({copied} files)", flush=True)
    return dest_dir


def expected_hmac(prefix: str, key: str, raw_value: str) -> str:
    digest = hmac.new(
        key.encode("utf-8"),
        f"{prefix}{raw_value}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return f"{prefix}{digest}"


def build_phase2_batches(
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Build deterministic Batch 1, Crash-In-Flight Batch, and Planned-Restore Batch 2."""

    base_hour = now_utc.replace(minute=0, second=0, microsecond=0)
    if now_utc.minute < 10:
        base_hour = base_hour - timedelta(hours=1)
        t0 = base_hour.replace(minute=40)
    else:
        t0 = base_hour.replace(minute=now_utc.minute - 8)

    t_valid_1 = t0.replace(second=10, microsecond=123456)
    t_valid_2 = t0.replace(second=15, microsecond=654321)
    t_valid_2_cross_window = t_valid_2 + timedelta(minutes=5)
    t_valid_3 = t0.replace(second=20, microsecond=111111)
    t_high_1 = t0.replace(second=25, microsecond=222222)
    t_late_1 = t0 - timedelta(hours=2)
    t_ooo_1 = t0 - timedelta(minutes=45)
    t_crash_1 = t0.replace(second=35, microsecond=444555)
    t_post_1 = t0.replace(second=40, microsecond=789012)

    rec_valid_1 = {
        "transaction_id": "tx-valid-1",
        "account_id": "acct_000000000001",
        "amount": "100.00",
        "currency": "USD",
        "event_time_epoch_us": epoch_microseconds(t_valid_1),
        "device_id": "dev_000000000001",
        "location": "Austin, US",
        "is_flagged_suspicious": False,
    }
    rec_valid_2 = {
        "transaction_id": "tx-valid-2",
        "account_id": "acct_000000000002",
        "amount": "250.50",
        "currency": "USD",
        "event_time_epoch_us": epoch_microseconds(t_valid_2),
        "device_id": "dev_000000000002",
        "location": "London, GB",
        "is_flagged_suspicious": False,
    }
    rec_valid_3 = {
        "transaction_id": "tx-valid-3",
        "account_id": "acct_000000000003",
        "amount": "1500.00",
        "currency": "USD",
        "event_time_epoch_us": epoch_microseconds(t_valid_3),
        "device_id": "dev_000000000003",
        "location": "Tokyo, JP",
        "is_flagged_suspicious": True,
    }

    batch1 = [
        rec_valid_1,
        dict(rec_valid_1),  # Exact duplicate
        rec_valid_2,
        {**rec_valid_2, "event_time_epoch_us": epoch_microseconds(t_valid_2_cross_window)},  # Cross-window dup
        rec_valid_3,
        {**rec_valid_3, "amount": "9999.99", "location": "Lagos, NG", "is_flagged_suspicious": False},  # Conflict dup
        {
            "transaction_id": "tx-high-1",
            "account_id": "acct_000000000004",
            "amount": "12500.75",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t_high_1),
            "device_id": "dev_000000000004",
            "location": "New York, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "tx-late-1",
            "account_id": "acct_000000000005",
            "amount": "400.25",
            "currency": "EUR",
            "event_time_epoch_us": epoch_microseconds(t_late_1),
            "device_id": "dev_000000000005",
            "location": "Berlin, DE",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "tx-ooo-1",
            "account_id": "acct_000000000006",
            "amount": "6000.00",
            "currency": "THB",
            "event_time_epoch_us": epoch_microseconds(t_ooo_1),
            "device_id": "dev_000000000006",
            "location": "Bangkok, TH",
            "is_flagged_suspicious": False,
        },
        # 4 Avro-valid business-invalid records
        {
            "transaction_id": "tx-inv-amt",
            "account_id": "acct_invalid00001",
            "amount": "-25.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t0),
            "device_id": "dev_invalid00001",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "tx-inv-ccy",
            "account_id": "acct_invalid00002",
            "amount": "50.00",
            "currency": "BTC",
            "event_time_epoch_us": epoch_microseconds(t0),
            "device_id": "dev_invalid00002",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "",
            "account_id": "acct_invalid00003",
            "amount": "50.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t0),
            "device_id": "dev_invalid00003",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "tx-inv-ts",
            "account_id": "acct_invalid00004",
            "amount": "50.00",
            "currency": "USD",
            "event_time_epoch_us": 12345,
            "device_id": "dev_invalid00004",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
    ]

    # Produced immediately after chk-1 and BEFORE SIGKILL of flink-taskmanager
    crash_batch = [
        {
            "transaction_id": "tx-crash-1",
            "account_id": "acct_000000000008",
            "amount": "420.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t_crash_1),
            "device_id": "dev_000000000008",
            "location": "Seattle, US",
            "is_flagged_suspicious": False,
        },
        dict(rec_valid_1),  # Exact dup during crash recovery
        {**rec_valid_3, "amount": "6666.66", "location": "Lagos, NG", "is_flagged_suspicious": False},  # Conflict dup
    ]

    # Produced while Flink job is stopped between planned cancel and --restore-path
    batch2 = [
        {
            "transaction_id": "tx-post-1",
            "account_id": "acct_000000000007",
            "amount": "300.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t_post_1),
            "device_id": "dev_000000000007",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
        dict(rec_valid_1),
        {**rec_valid_3, "amount": "7777.77", "location": "Sao Paulo, BR", "is_flagged_suspicious": False},
    ]

    return batch1, crash_batch, batch2, t0


def publish_fixture(
    records: list[dict[str, Any]],
    *,
    work_dir: Path,
    temp_root: Path,
    name: str,
    sim_env: dict[str, str],
) -> dict[str, Any]:
    fixture_path = temp_root / f"{name}.json"
    manifest_path = temp_root / f"{name}_manifest.json"
    fixture_path.write_text(json.dumps(records, indent=2), encoding="utf-8")
    run_cmd(
        [
            sys.executable,
            str(work_dir / "simulator" / "main_generator.py"),
            "--input-file",
            str(fixture_path),
            "--output-manifest",
            str(manifest_path),
        ],
        cwd=work_dir,
        env=sim_env,
        timeout=120.0,
    )
    summary = json.loads(manifest_path.read_text(encoding="utf-8"))["summary"]
    assert summary["delivered_count"] == len(records) and summary["total_failed"] == 0, summary
    return summary


def assert_no_bronze_duplicate_offsets(trino: TrinoClient, expected_count: int) -> None:
    """Assert every (kafka_partition, kafka_offset) in Bronze appears strictly once."""

    total = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
    assert total == expected_count, f"Expected {expected_count} Bronze rows, got {total}"
    dups = trino.execute(
        "SELECT kafka_partition, kafka_offset, count(*) "
        "FROM iceberg.bronze.transactions "
        "GROUP BY kafka_partition, kafka_offset "
        "HAVING count(*) > 1"
    ).rows
    assert dups == [], f"Duplicate Bronze source offsets detected: {dups}"


def verify_and_publish_evolved_schema(
    *,
    kafka_bootstrap: str,
    sr_url: str,
    schema_path: Path,
    event_time: datetime,
) -> dict[str, Any]:
    """Verify BACKWARD_TRANSITIVE compatibility AND publish an event with the evolved v2 schema."""

    base_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    sr_client = SchemaRegistryClient({"url": sr_url})
    subject = "financial.transactions-value"

    compatible = json.loads(json.dumps(base_schema))
    compatible["fields"].append(
        {"name": "merchant_category", "type": ["null", "string"], "default": None}
    )
    compatible_str = json.dumps(compatible)
    compatible_ok = bool(sr_client.test_compatibility(subject, Schema(compatible_str, "AVRO"), version="latest"))
    assert compatible_ok, "Expected compatible additive union field to pass BACKWARD_TRANSITIVE"

    incompatible = json.loads(json.dumps(base_schema))
    for field in incompatible["fields"]:
        if field["name"] == "amount":
            field["type"] = "double"
    incompatible_rejected = False
    try:
        ensure_schema_registry_compatibility(
            schema_registry_client=sr_client,
            subject=subject,
            compatibility="BACKWARD_TRANSITIVE",
            schema_str=json.dumps(incompatible),
        )
    except ValueError:
        incompatible_rejected = True
    assert incompatible_rejected, "Expected breaking decimal->double change to be rejected"

    # Publish a live event encoded with the compatible evolved v2 schema
    evolved_record = {
        "transaction_id": "tx-evolved-1",
        "account_id": "acct_000000000009",
        "amount": Decimal("77.77"),
        "currency": "EUR",
        "event_time_epoch_us": epoch_microseconds(event_time),
        "device_id": "dev_000000000009",
        "location": "Munich, DE",
        "is_flagged_suspicious": False,
        "merchant_category": "ecommerce",
    }
    key_ser = StringSerializer("utf_8")
    val_ser = AvroSerializer(sr_client, compatible_str, conf={"auto.register.schemas": True})
    producer = Producer({"bootstrap.servers": kafka_bootstrap, "enable.idempotence": True, "acks": "all"})
    delivered: list[tuple[int, int]] = []

    def _on_delivery(err, msg):
        assert err is None, f"Evolved record delivery failed: {err}"
        delivered.append((msg.partition(), msg.offset()))

    producer.produce(
        "financial.transactions",
        key=key_ser(evolved_record["transaction_id"], SerializationContext("financial.transactions", MessageField.KEY)),
        value=val_ser(evolved_record, SerializationContext("financial.transactions", MessageField.VALUE)),
        on_delivery=_on_delivery,
    )
    assert producer.flush(15.0) == 0 and len(delivered) == 1
    del producer

    latest = http_json(f"{sr_url}/subjects/{subject}/versions/latest")
    assert int(latest["version"]) >= 2, f"Expected evolved schema version >= 2, got {latest}"
    return {
        "compatible_accepted": compatible_ok,
        "incompatible_rejected": incompatible_rejected,
        "registered_version": int(latest["version"]),
        "registered_schema_id": int(latest["id"]),
        "published_partition": delivered[0][0],
        "published_offset": delivered[0][1],
    }


def describe_consumer_group(
    compose_base: list[str],
    work_dir: Path,
    env: dict[str, str],
    group_id: str,
) -> dict[int, dict[str, int]]:
    proc = run_cmd(
        [
            *compose_base,
            "exec",
            "-T",
            "kafka",
            "kafka-consumer-groups",
            "--bootstrap-server",
            "kafka:29092",
            "--describe",
            "--group",
            group_id,
        ],
        cwd=work_dir,
        env=env,
        check=False,
    )
    info: dict[int, dict[str, int]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group_id and parts[1] == "financial.transactions":
            try:
                part_id = int(parts[2])
                cur = int(parts[3]) if parts[3].isdigit() else 0
                end = int(parts[4]) if parts[4].isdigit() else 0
                lag = int(parts[5]) if parts[5].isdigit() else max(0, end - cur)
                info[part_id] = {"current": cur, "end": end, "lag": lag}
            except ValueError:
                continue
    return info


def collect_diagnostics(compose_base: list[str], work_dir: Path, env: dict[str, str], flink_url: str) -> None:
    print("\n================ FAILURE DIAGNOSTICS ================", file=sys.stderr)
    ps = run_cmd([*compose_base, "ps", "-a"], cwd=work_dir, env=env, check=False)
    print(ps.stdout, file=sys.stderr)
    try:
        jobs = http_json(f"{flink_url}/jobs/overview")
        print(f"Flink /jobs/overview: {json.dumps(jobs)}", file=sys.stderr)
        for item in jobs.get("jobs") or []:
            jid = item.get("jid")
            if jid:
                excs = http_json(f"{flink_url}/jobs/{jid}/exceptions")
                print(f"Flink exceptions ({jid}): {json.dumps(excs)[:2000]}", file=sys.stderr)
    except Exception as exc:
        print(f"Could not query Flink diagnostics: {exc}", file=sys.stderr)

    for service in ("kafka", "kafka-init", "schema-registry", "flink-jobmanager", "flink-taskmanager", "iceberg-rest", "trino"):
        logs = run_cmd([*compose_base, "logs", "--tail", "40", service], cwd=work_dir, env=env, check=False)
        sanitized = logs.stdout[-2500:]
        for secret_key in ("AWS_SECRET_ACCESS_KEY", "PII_HMAC_KEY", "ICEBERG_CATALOG_DB_PASSWORD"):
            val = env.get(secret_key)
            if val:
                sanitized = sanitized.replace(val, "<REDACTED>")
        print(f"\n--- logs: {service} ---\n{sanitized}", file=sys.stderr)


def run_smoke_test(*, clean_checkout: bool, no_cache: bool, keep_on_failure: bool) -> dict[str, Any]:
    run_id = secrets.token_hex(4)
    project_name = f"fintech-smoke-{run_id}"
    temp_root = Path(tempfile.mkdtemp(prefix=f"fintech-smoke-{run_id}-"))

    ports = {
        "KAFKA_HOST_PORT": str(allocate_free_port()),
        "SCHEMA_REGISTRY_HOST_PORT": str(allocate_free_port()),
        "FLINK_UI_HOST_PORT": str(allocate_free_port()),
        "MINIO_API_HOST_PORT": str(allocate_free_port()),
        "MINIO_CONSOLE_HOST_PORT": str(allocate_free_port()),
        "ICEBERG_REST_HOST_PORT": str(allocate_free_port()),
        "TRINO_HOST_PORT": str(allocate_free_port()),
    }

    ephemeral_hmac_key = secrets.token_hex(32)
    env = os.environ.copy()
    env.update(ports)
    env.update(
        {
            "AWS_ACCESS_KEY_ID": "smokeadmin",
            "AWS_SECRET_ACCESS_KEY": secrets.token_urlsafe(24),
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "PII_HMAC_KEY": ephemeral_hmac_key,
            "ICEBERG_CATALOG_DB_NAME": "iceberg",
            "ICEBERG_CATALOG_DB_USER": "iceberg",
            "ICEBERG_CATALOG_DB_PASSWORD": secrets.token_urlsafe(20),
            "TRINO_USER": "admin",
            "FLINK_CHECKPOINT_INTERVAL_MS": "20000",
            "FLINK_TABLE_STATE_TTL": "30 min",
            "FLINK_RESTART_ATTEMPTS": "3",
            "FLINK_RESTART_DELAY_SECONDS": "3",
            "DBT_SILVER_WAIT_TIMEOUT_SECONDS": "180",
            "DBT_SILVER_MIN_ROWS": "9",
            "DBT_SILVER_POLL_INTERVAL_SECONDS": "3",
            "FLINK_IMAGE": f"fintech-smoke-flink:{run_id}",
            "ICEBERG_REST_IMAGE": f"fintech-smoke-iceberg-rest:{run_id}",
            "DBT_RUNNER_IMAGE": f"fintech-smoke-dbt:{run_id}",
        }
    )

    work_dir = prepare_clean_checkout(REPO_ROOT, temp_root / "repo") if clean_checkout else REPO_ROOT
    compose_file = work_dir / "docker" / "docker-compose.yml"
    compose_base = ["docker", "compose", "-p", project_name, "-f", str(compose_file)]

    kafka_bootstrap = f"localhost:{ports['KAFKA_HOST_PORT']}"
    sr_url = f"http://localhost:{ports['SCHEMA_REGISTRY_HOST_PORT']}"
    flink_url = f"http://localhost:{ports['FLINK_UI_HOST_PORT']}"
    iceberg_rest_url = f"http://localhost:{ports['ICEBERG_REST_HOST_PORT']}"
    trino_statement_url = f"http://localhost:{ports['TRINO_HOST_PORT']}/v1/statement"

    trino = TrinoClient(
        TrinoConfig(
            statement_url=trino_statement_url,
            user="admin",
            catalog="iceberg",
            source="fintech-smoke-test",
            query_timeout_seconds=60.0,
        )
    )
    sim_env = {**env, "KAFKA_BOOTSTRAP_SERVERS": kafka_bootstrap, "SCHEMA_REGISTRY_URL": sr_url}

    failed = False
    try:
        print(f"[smoke] Project={project_name} clean_checkout={clean_checkout}", flush=True)

        # 1. Build & start infrastructure
        build_cmd = [*compose_base, "--profile", "dbt", "build"]
        if no_cache:
            build_cmd.append("--no-cache")
        run_cmd(build_cmd, cwd=work_dir, env=env, timeout=900.0)
        run_cmd([*compose_base, "up", "-d"], cwd=work_dir, env=env, timeout=300.0)

        # 2. Readiness checks
        wait_for("Schema Registry", lambda: isinstance(http_json(f"{sr_url}/subjects"), list), timeout=120.0)
        wait_for("Iceberg REST", lambda: "defaults" in http_json(f"{iceberg_rest_url}/v1/config"), timeout=120.0)
        wait_for(
            "Flink TaskManager slots",
            lambda: (ov := http_json(f"{flink_url}/overview"))
            and int(ov.get("taskmanagers", 0)) >= 1
            and int(ov.get("slots-available", 0)) >= 2,
            timeout=120.0,
        )
        wait_for("Trino iceberg catalog", lambda: trino.execute("SHOW SCHEMAS FROM iceberg").state == "FINISHED", timeout=120.0)

        topic_desc = run_cmd(
            [*compose_base, "exec", "-T", "kafka", "kafka-topics", "--bootstrap-server", "kafka:29092", "--describe", "--topic", "financial.transactions"],
            cwd=work_dir,
            env=env,
        )
        assert "PartitionCount: 3" in topic_desc.stdout, topic_desc.stdout

        # 3. Initialize Iceberg namespaces & Bronze tables
        run_cmd(
            [sys.executable, str(work_dir / "storage" / "iceberg_init.py")],
            cwd=work_dir,
            env={**env, "TRINO_STATEMENT_URL": trino_statement_url},
            timeout=120.0,
        )

        # 4. Submit PyFlink job + verify duplicate skip + verify Iceberg v2 Silver metadata
        sub1 = run_cmd(
            [*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        sub1_info = json.loads(sub1.stdout.strip().splitlines()[-1])
        assert sub1_info["submitted"] is True and sub1_info["state"] == "RUNNING", sub1_info
        job1_id = sub1_info["jid"]

        sub2 = run_cmd(
            [*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
            cwd=work_dir,
            env=env,
            timeout=60.0,
        )
        assert json.loads(sub2.stdout.strip().splitlines()[-1])["submitted"] is False

        silver_meta = http_json(f"{iceberg_rest_url}/v1/namespaces/silver/tables/transactions")["metadata"]
        current_schema = next(s for s in silver_meta["schemas"] if s["schema-id"] == silver_meta["current-schema-id"])
        tx_field_id = next(f["id"] for f in current_schema["fields"] if f["name"] == "transaction_id")
        current_spec = next(p for p in silver_meta["partition-specs"] if p["spec-id"] == silver_meta["default-spec-id"])
        assert silver_meta["format-version"] == 2
        assert current_schema.get("identifier-field-ids") == [tx_field_id]
        assert silver_meta["properties"].get("write.upsert.enabled") == "true"
        assert current_spec["fields"] == []

        # 5. Produce Batch 1 (13 events) and wait for first completed checkpoint
        batch1, crash_batch, batch2, t0 = build_phase2_batches(datetime.now(UTC))
        b1_summary = publish_fixture(batch1, work_dir=work_dir, temp_root=temp_root, name="batch1", sim_env=sim_env)

        def batch1_committed() -> dict[str, Any] | None:
            cp = http_json(f"{flink_url}/jobs/{job1_id}/checkpoints")
            latest_cp = (cp.get("latest") or {}).get("completed")
            if not latest_cp or not latest_cp.get("external_path"):
                return None
            b_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
            r_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions_rejected").rows[0][0])
            s_cnt = int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0])
            if b_cnt == 13 and r_cnt == 4 and s_cnt == 6:
                return {"checkpoint": latest_cp, "bronze": b_cnt, "rejected": r_cnt, "silver": s_cnt}
            return None

        b1_state = wait_for("Batch 1 checkpoint + Iceberg commit", batch1_committed, timeout=180.0, interval=2.0)
        cp_before_crash = b1_state["checkpoint"]
        offsets_before_crash = wait_for(
            "Batch 1 Kafka consumer group offsets committed (13)",
            lambda: (
                (g := describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg"))
                and sum(v["current"] for v in g.values()) == 13
                and g
            ),
            timeout=30.0,
            interval=1.0,
        )
        assert_no_bronze_duplicate_offsets(trino, 13)
        print(f"[smoke] Batch 1 committed at chk-{cp_before_crash['id']} offsets={offsets_before_crash}", flush=True)

        # 6. UNEXPECTED FAILURE RECOVERY: publish crash_batch (3 events) NOT yet in chk-N, then SIGKILL TaskManager
        crash_summary = publish_fixture(crash_batch, work_dir=work_dir, temp_root=temp_root, name="crash_batch", sim_env=sim_env)
        cp_at_kill = (http_json(f"{flink_url}/jobs/{job1_id}/checkpoints").get("latest") or {}).get("completed")
        assert cp_at_kill and cp_at_kill["id"] == cp_before_crash["id"], (
            f"Checkpoint advanced before SIGKILL could fire (before={cp_before_crash['id']}, at_kill={cp_at_kill})"
        )
        run_cmd([*compose_base, "kill", "-s", "SIGKILL", "flink-taskmanager"], cwd=work_dir, env=env)
        # Note: `docker compose kill` suppresses Docker's restart policy, so we explicitly start
        # the container back up to simulate node/container replacement while Flink JobManager
        # performs automatic job recovery without manual resubmission.
        run_cmd([*compose_base, "start", "flink-taskmanager"], cwd=work_dir, env=env)
        print(f"[smoke] Injected SIGKILL + restart on flink-taskmanager while crash_batch uncommitted (chk-{cp_at_kill['id']}).", flush=True)

        def auto_recovered() -> dict[str, Any] | None:
            job_info = http_json(f"{flink_url}/jobs/{job1_id}")
            if job_info.get("state") != "RUNNING":
                return None
            cp = http_json(f"{flink_url}/jobs/{job1_id}/checkpoints")
            restored = (cp.get("latest") or {}).get("restored")
            completed = (cp.get("latest") or {}).get("completed")
            if not restored or not completed or int(completed["id"]) <= int(cp_before_crash["id"]):
                return None
            b_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
            r_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions_rejected").rows[0][0])
            s_cnt = int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0])
            if b_cnt == 16 and r_cnt == 4 and s_cnt == 7:
                return {"restored": restored, "completed": completed, "bronze": b_cnt, "rejected": r_cnt, "silver": s_cnt}
            return None

        crash_state = wait_for("Automatic TaskManager crash recovery + commit", auto_recovered, timeout=180.0, interval=3.0)
        assert crash_state["restored"]["external_path"] == cp_before_crash["external_path"], crash_state["restored"]
        assert_no_bronze_duplicate_offsets(trino, 16)
        offsets_after_crash = wait_for(
            "Post-crash Kafka consumer group offsets committed (16)",
            lambda: (
                (g := describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg"))
                and sum(v["current"] for v in g.values()) == 16
                and g
            ),
            timeout=30.0,
            interval=1.0,
        )
        tx_crash_row = trino.execute(
            "SELECT CAST(amount AS VARCHAR), location, CAST(event_time AS VARCHAR) "
            "FROM iceberg.silver.transactions WHERE transaction_id = 'tx-crash-1'"
        ).rows
        assert len(tx_crash_row) == 1 and tx_crash_row[0][0] == "420.00" and tx_crash_row[0][2].endswith(".444555"), tx_crash_row
        print(
            f"[smoke] Unexpected TaskManager SIGKILL auto-recovery verified "
            f"(same jid={job1_id}, restored={crash_state['restored']['external_path']}, Bronze dup offsets=0).",
            flush=True,
        )

        # Verify zero secret exposure in Flink REST endpoints & logs
        for endpoint in (f"/jobs/{job1_id}", f"/jobs/{job1_id}/plan", f"/jobs/{job1_id}/config"):
            assert ephemeral_hmac_key not in json.dumps(http_json(f"{flink_url}{endpoint}")), f"HMAC key leaked in {endpoint}"
        for svc in ("flink-jobmanager", "flink-taskmanager"):
            log_txt = run_cmd([*compose_base, "logs", svc], cwd=work_dir, env=env).stdout
            assert ephemeral_hmac_key not in log_txt, f"HMAC key leaked in {svc} logs"

        # 7. PLANNED CANCEL + EXPLICIT CHECKPOINT RESTORATION (--restore-path)
        chk_before_cancel = crash_state["completed"]["external_path"]
        http_json(f"{flink_url}/jobs/{job1_id}?mode=cancel", method="PATCH")
        wait_for("job1 CANCELED", lambda: http_json(f"{flink_url}/jobs/{job1_id}").get("state") == "CANCELED", timeout=60.0)
        cp_ls = run_cmd([*compose_base, "exec", "-T", "minio", "ls", "-R", "/data/flink-checkpoints"], cwd=work_dir, env=env)
        assert "_metadata" in cp_ls.stdout and job1_id in cp_ls.stdout

        b2_summary = publish_fixture(batch2, work_dir=work_dir, temp_root=temp_root, name="batch2", sim_env=sim_env)
        sub_restore = run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
                "flink-jobmanager",
                "python3",
                "/opt/flink/jobs/submit_job.py",
                "--restore-path",
                chk_before_cancel,
            ],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        job2_id = json.loads(sub_restore.stdout.strip().splitlines()[-1])["jid"]

        def batch2_recovered() -> dict[str, Any] | None:
            cp = http_json(f"{flink_url}/jobs/{job2_id}/checkpoints")
            restored = (cp.get("latest") or {}).get("restored")
            completed = (cp.get("latest") or {}).get("completed")
            if not restored or not completed:
                return None
            b_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
            s_cnt = int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0])
            if b_cnt == 19 and s_cnt == 8:
                return {"restored": restored, "completed": completed, "bronze": b_cnt, "silver": s_cnt}
            return None

        b2_state = wait_for("Restored job checkpoint + Batch 2 commit", batch2_recovered, timeout=180.0, interval=3.0)
        assert b2_state["restored"]["external_path"] == chk_before_cancel
        assert_no_bronze_duplicate_offsets(trino, 19)

        # 8. LIVE SCHEMA EVOLUTION: verify compatibility + publish & consume v2 evolved Avro record
        t_evolved = t0.replace(second=45, microsecond=654987)
        schema_evo = verify_and_publish_evolved_schema(
            kafka_bootstrap=kafka_bootstrap,
            sr_url=sr_url,
            schema_path=work_dir / "simulator" / "schemas" / "transaction.avsc",
            event_time=t_evolved,
        )
        wait_for(
            "Evolved v2 Avro event committed in Bronze & Silver",
            lambda: (
                int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-evolved-1'").rows[0][0]) == 1
                and int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-evolved-1'").rows[0][0]) == 1
            ),
            timeout=120.0,
            interval=3.0,
        )
        assert_no_bronze_duplicate_offsets(trino, 20)
        evolved_bronze = trino.execute(
            "SELECT CAST(amount AS VARCHAR), currency, CAST(event_time AS VARCHAR), kafka_partition, kafka_offset "
            "FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-evolved-1'"
        ).rows[0]
        evolved_silver = trino.execute(
            "SELECT account_id, device_id, CAST(amount AS VARCHAR), currency, CAST(event_time AS VARCHAR) "
            "FROM iceberg.silver.transactions WHERE transaction_id = 'tx-evolved-1'"
        ).rows[0]
        assert evolved_bronze == ["77.77", "EUR", evolved_bronze[2], schema_evo["published_partition"], schema_evo["published_offset"]]
        assert evolved_bronze[2].endswith(".654987"), evolved_bronze
        assert evolved_silver[0] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000009")
        assert evolved_silver[1] == expected_hmac("DEV-HMAC-", ephemeral_hmac_key, "dev_000000000009")
        assert evolved_silver[2:4] == ["77.77", "EUR"] and evolved_silver[4].endswith(".654987"), evolved_silver
        print(f"[smoke] Live evolved v2 Avro record verified in Bronze & Silver: {schema_evo}", flush=True)

        # 9. Exact Bronze, Rejected, Silver, HMAC, Conflict, Precision assertions
        tx3_bronze_amounts = sorted(
            r[0] for r in trino.execute("SELECT CAST(amount AS VARCHAR) FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-valid-3'").rows
        )
        assert tx3_bronze_amounts == ["1500.00", "6666.66", "7777.77", "9999.99"], tx3_bronze_amounts

        rejected_rows = trino.execute(
            "SELECT transaction_id, reject_reason, kafka_partition, kafka_offset "
            "FROM iceberg.bronze.transactions_rejected ORDER BY reject_reason"
        ).rows
        assert [(r[0], r[1]) for r in rejected_rows] == [
            ("", "EMPTY_TRANSACTION_ID"),
            ("tx-inv-amt", "INVALID_AMOUNT"),
            ("tx-inv-ts", "INVALID_EVENT_TIME_EPOCH_US"),
            ("tx-inv-ccy", "UNSUPPORTED_CURRENCY"),
        ], rejected_rows
        assert all(r[2] is not None and r[3] is not None for r in rejected_rows)

        silver_by_id = {
            r[0]: r
            for r in trino.execute(
                "SELECT transaction_id, account_id, device_id, CAST(amount AS VARCHAR), currency, "
                "location, is_flagged_suspicious, CAST(event_time AS VARCHAR) "
                "FROM iceberg.silver.transactions"
            ).rows
        }
        expected_silver_ids = [
            "tx-crash-1", "tx-evolved-1", "tx-high-1", "tx-late-1",
            "tx-ooo-1", "tx-post-1", "tx-valid-1", "tx-valid-2", "tx-valid-3",
        ]
        assert sorted(silver_by_id.keys()) == expected_silver_ids, silver_by_id.keys()
        assert silver_by_id["tx-valid-1"][7].endswith(".123456")
        assert silver_by_id["tx-valid-2"][7].endswith(".654321")
        assert silver_by_id["tx-post-1"][7].endswith(".789012")
        assert Decimal(silver_by_id["tx-high-1"][3]) == Decimal("12500.75")
        assert (silver_by_id["tx-valid-3"][3], silver_by_id["tx-valid-3"][5], bool(silver_by_id["tx-valid-3"][6])) == ("1500.00", "Tokyo, JP", True)
        assert silver_by_id["tx-valid-1"][1] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000001")
        assert silver_by_id["tx-post-1"][1] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000007")

        # 10. Run dbt-runner + Gold + Iceberg root isolation
        dbt_proc = run_cmd([*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"], cwd=work_dir, env=env, timeout=300.0)
        gold_alerts = trino.execute(
            "SELECT transaction_id, alert_reason, CAST(amount AS VARCHAR), currency "
            "FROM iceberg.gold.gold_fraud_alerts ORDER BY transaction_id"
        ).rows
        assert gold_alerts == [
            ["tx-high-1", "HIGH_AMOUNT_HIGH_RISK_LOCATION", "12500.75", "USD"],
            ["tx-ooo-1", "ELEVATED_AMOUNT_HIGH_RISK_LOCATION", "6000.00", "THB"],
            ["tx-valid-3", "SIMULATOR_FLAG", "1500.00", "USD"],
        ], gold_alerts

        gold_liq_totals = trino.execute(
            "SELECT currency, SUM(transaction_count), SUM(suspicious_transaction_count), "
            "CAST(SUM(total_amount) AS VARCHAR), CAST(SUM(net_amount) AS VARCHAR) "
            "FROM iceberg.gold.gold_hourly_liquidity GROUP BY currency ORDER BY currency"
        ).rows
        assert gold_liq_totals == [
            ["EUR", 2, 0, "478.02", "478.02"],
            ["THB", 1, 0, "6000.00", "6000.00"],
            ["USD", 6, 1, "15071.25", "13571.25"],
        ], gold_liq_totals

        table_roots: dict[str, set[str]] = {}
        for tbl in (
            '"iceberg"."bronze"."transactions$files"',
            '"iceberg"."bronze"."transactions_rejected$files"',
            '"iceberg"."silver"."transactions$files"',
            '"iceberg"."gold"."gold_fraud_alerts$files"',
            '"iceberg"."gold"."gold_hourly_liquidity$files"',
        ):
            files = [r[0] for r in trino.execute(f"SELECT file_path FROM {tbl}").rows]
            assert files
            table_roots[tbl] = {fp.split("/data/", 1)[0] for fp in files}
            for fp in files:
                assert not fp.startswith("s3://warehouse/data/"), fp
        all_roots = [root for roots in table_roots.values() for root in roots]
        assert len(all_roots) == len(set(all_roots)), table_roots

        # 11. MALFORMED AVRO POISON-PILL DIAGNOSIS & DOCUMENTED RECOVERY PROCEDURE
        wait_for(
            "Consumer group offsets committed at 20 before poison pill",
            lambda: sum(v["current"] for v in describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg").values()) == 20,
            timeout=60.0,
        )

        # Publish poison pill + a valid follow-up record on the EXACT same partition (poison_offset + 1)
        poison_meta: list[tuple[int, int]] = []
        raw_producer = Producer({"bootstrap.servers": kafka_bootstrap})
        raw_producer.produce(
            "financial.transactions",
            key=b"poison-avro",
            value=b"\xff\x00not-valid-confluent-avro",
            on_delivery=lambda err, msg: (assert_delivery(err), poison_meta.append((msg.partition(), msg.offset()))),
        )
        assert raw_producer.flush(15.0) == 0 and len(poison_meta) == 1
        poison_partition, poison_offset = poison_meta[0]

        sr_client = SchemaRegistryClient({"url": sr_url})
        base_schema_str = (work_dir / "simulator" / "schemas" / "transaction.avsc").read_text(encoding="utf-8")
        followup_ser = AvroSerializer(sr_client, base_schema_str, conf={"auto.register.schemas": False})
        key_ser = StringSerializer("utf_8")
        t_after_poison = t0.replace(second=50, microsecond=333444)
        followup_record = {
            "transaction_id": "tx-after-poison",
            "account_id": "acct_000000000010",
            "amount": Decimal("88.88"),
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(t_after_poison),
            "device_id": "dev_000000000010",
            "location": "Denver, US",
            "is_flagged_suspicious": False,
        }
        followup_meta: list[tuple[int, int]] = []
        raw_producer.produce(
            "financial.transactions",
            partition=poison_partition,
            key=key_ser(followup_record["transaction_id"], SerializationContext("financial.transactions", MessageField.KEY)),
            value=followup_ser(followup_record, SerializationContext("financial.transactions", MessageField.VALUE)),
            on_delivery=lambda err, msg: (assert_delivery(err), followup_meta.append((msg.partition(), msg.offset()))),
        )
        assert raw_producer.flush(15.0) == 0 and followup_meta == [(poison_partition, poison_offset + 1)]
        del raw_producer

        # Step A: Verify explicit job FAILED state & deserialization exception
        def job2_failed() -> str | None:
            if http_json(f"{flink_url}/jobs/{job2_id}").get("state") == "FAILED":
                exc_payload = http_json(f"{flink_url}/jobs/{job2_id}/exceptions")
                return str(exc_payload.get("root-exception") or exc_payload)
            return None

        avro_failure = wait_for("Flink explicit FAILED on malformed Avro", job2_failed, timeout=90.0, interval=2.0)
        assert any(tok in avro_failure.lower() for tok in ("avro", "magic", "deserializ", "schema")), avro_failure

        # Step B: Diagnose stalled partition via kafka-consumer-groups --describe
        group_at_failure = describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg")
        assert group_at_failure[poison_partition]["current"] == poison_offset, group_at_failure
        assert group_at_failure[poison_partition]["lag"] == 2, group_at_failure

        # Step C: Explicitly inspect & account for the quarantined poison record via kafka-console-consumer
        quarantine = run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
                "kafka",
                "kafka-console-consumer",
                "--bootstrap-server",
                "kafka:29092",
                "--topic",
                "financial.transactions",
                "--partition",
                str(poison_partition),
                "--offset",
                str(poison_offset),
                "--max-messages",
                "1",
                "--formatter-property",
                "print.key=true",
                "--formatter-property",
                "print.offset=true",
                "--timeout-ms",
                "15000",
            ],
            cwd=work_dir,
            env=env,
        )
        assert f"offset:{poison_offset}" in quarantine.stdout.lower() and "poison-avro" in quarantine.stdout, quarantine.stdout

        # Step D: Reset ONLY the affected partition to poison_offset + 1 & resubmit cleanly
        run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
                "kafka",
                "kafka-consumer-groups",
                "--bootstrap-server",
                "kafka:29092",
                "--group",
                "flink-kafka-to-iceberg",
                "--topic",
                f"financial.transactions:{poison_partition}",
                "--reset-offsets",
                "--to-offset",
                str(poison_offset + 1),
                "--execute",
            ],
            cwd=work_dir,
            env=env,
        )
        sub_after_poison = run_cmd(
            [*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        job3_id = json.loads(sub_after_poison.stdout.strip().splitlines()[-1])["jid"]

        wait_for(
            "tx-after-poison committed in Bronze & Silver after poison-pill recovery",
            lambda: (
                int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-after-poison'").rows[0][0]) == 1
                and int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-after-poison'").rows[0][0]) == 1
            ),
            timeout=120.0,
            interval=3.0,
        )
        assert_no_bronze_duplicate_offsets(trino, 21)
        after_poison_bronze = trino.execute(
            "SELECT CAST(amount AS VARCHAR), CAST(event_time AS VARCHAR), kafka_partition, kafka_offset "
            "FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-after-poison'"
        ).rows[0]
        assert after_poison_bronze[0] == "88.88" and after_poison_bronze[1].endswith(".333444")
        assert (after_poison_bronze[2], after_poison_bronze[3]) == (poison_partition, poison_offset + 1)
        after_poison_silver = trino.execute(
            "SELECT account_id, CAST(amount AS VARCHAR), CAST(event_time AS VARCHAR) "
            "FROM iceberg.silver.transactions WHERE transaction_id = 'tx-after-poison'"
        ).rows[0]
        assert after_poison_silver[0] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000010")
        assert after_poison_silver[1] == "88.88" and after_poison_silver[2].endswith(".333444")
        print(
            f"[smoke] Poison-pill recovery verified: quarantined ({poison_partition}, {poison_offset}), "
            f"reset to {poison_offset + 1}, processed tx-after-poison cleanly.",
            flush=True,
        )

        # 12. STATE EXPIRATION (TTL=2s) + ICEBERG V2 EQUALITY-DELETE UPSERT VERIFICATION
        http_json(f"{flink_url}/jobs/{job3_id}?mode=cancel", method="PATCH")
        wait_for("job3 CANCELED", lambda: http_json(f"{flink_url}/jobs/{job3_id}").get("state") == "CANCELED", timeout=60.0)

        sub_ttl = run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
                "-e",
                "FLINK_CHECKPOINT_INTERVAL_MS=10000",
                "-e",
                "FLINK_TABLE_STATE_TTL=2 s",
                "-e",
                "FLINK_CONSUMER_GROUP_ID=flink-ttl-upsert-verify",
                "-e",
                "FLINK_STARTUP_MODE=latest-offset",
                "-e",
                "FLINK_JOB_NAME=fintech-kafka-to-iceberg-ttl",
                "flink-jobmanager",
                "python3",
                "/opt/flink/jobs/submit_job.py",
            ],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        assert json.loads(sub_ttl.stdout.strip().splitlines()[-1])["state"] == "RUNNING"

        replay_1 = {**batch1[0], "amount": "555.55", "location": "Singapore, SG", "event_time_epoch_us": epoch_microseconds(datetime.now(UTC))}
        publish_fixture([replay_1], work_dir=work_dir, temp_root=temp_root, name="ttl_replay_1", sim_env=sim_env)
        wait_for(
            "TTL replay 1 upsert",
            lambda: trino.execute("SELECT CAST(amount AS VARCHAR) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows == [["555.55"]],
            timeout=90.0,
        )
        time.sleep(3.5)
        replay_2 = {**batch1[0], "amount": "888.88", "location": "Paris, FR", "event_time_epoch_us": epoch_microseconds(datetime.now(UTC))}
        publish_fixture([replay_2], work_dir=work_dir, temp_root=temp_root, name="ttl_replay_2", sim_env=sim_env)
        wait_for(
            "TTL replay 2 upsert",
            lambda: trino.execute("SELECT CAST(amount AS VARCHAR), location FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows == [["888.88", "Paris, FR"]],
            timeout=90.0,
        )
        silver_tx1_count = int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows[0][0])
        eq_delete_files = int(trino.execute('SELECT count(*) FROM "iceberg"."silver"."transactions$files" WHERE content = 2').rows[0][0])
        assert silver_tx1_count == 1 and eq_delete_files >= 1

        report = {
            "project_name": project_name,
            "producer_summaries": {"batch1": b1_summary, "crash_batch": crash_summary, "batch2": b2_summary},
            "unexpected_crash_recovery": {
                "job_id": job1_id,
                "checkpoint_before_kill": cp_before_crash["external_path"],
                "restored_checkpoint": crash_state["restored"]["external_path"],
                "post_recovery_checkpoint": crash_state["completed"]["external_path"],
                "offsets_before_crash": offsets_before_crash,
                "offsets_after_crash": offsets_after_crash,
                "bronze_duplicate_offsets": 0,
                "tx_crash_1_silver": tx_crash_row[0],
            },
            "planned_checkpoint_recovery": {
                "restored_from": chk_before_cancel,
                "job2_id": job2_id,
                "bronze_count": b2_state["bronze"],
                "silver_count": b2_state["silver"],
            },
            "schema_evolution": {
                **schema_evo,
                "bronze_record": evolved_bronze,
                "silver_amount_currency_time": evolved_silver[2:],
            },
            "malformed_avro_recovery": {
                "failed_job_id": job2_id,
                "error_line": avro_failure.splitlines()[0],
                "poison_partition": poison_partition,
                "poison_offset": poison_offset,
                "group_state_at_failure": group_at_failure[poison_partition],
                "quarantined_record": quarantine.stdout.strip(),
                "reset_to_offset": poison_offset + 1,
                "recovered_job_id": job3_id,
                "followup_bronze": after_poison_bronze,
                "followup_silver_amount_time": after_poison_silver[1:],
                "bronze_duplicate_offsets": 0,
            },
            "ttl_upsert_verification": {
                "tx_valid_1_count": silver_tx1_count,
                "tx_valid_1_final_payload": ["888.88", "Paris, FR"],
                "equality_delete_file_count": eq_delete_files,
            },
            "gold_fraud_alerts": gold_alerts,
            "gold_hourly_liquidity_totals": gold_liq_totals,
            "dbt_output_tail": dbt_proc.stdout.strip().splitlines()[-6:],
        }
        print("\n[smoke] ALL PHASE 2 + TARGETED FOLLOW-UP SCENARIOS PASSED!", flush=True)
        print(json.dumps(report, indent=2), flush=True)
        return report
    except Exception:
        failed = True
        collect_diagnostics(compose_base, work_dir, env, flink_url)
        raise
    finally:
        if not (failed and keep_on_failure):
            print(f"[smoke] Cleaning up disposable project {project_name}...", flush=True)
            run_cmd(
                [*compose_base, "--profile", "dbt", "--profile", "maintenance", "down", "-v", "--remove-orphans"],
                cwd=work_dir,
                env=env,
                check=False,
                timeout=180.0,
            )
            for img in (env["FLINK_IMAGE"], env["ICEBERG_REST_IMAGE"], env["DBT_RUNNER_IMAGE"]):
                run_cmd(["docker", "rmi", "-f", img], cwd=REPO_ROOT, env=env, check=False, timeout=60.0)
            shutil.rmtree(temp_root, ignore_errors=True)
        else:
            print(f"[smoke] Leaving {project_name} running for inspection (--keep-on-failure).", file=sys.stderr)


def assert_delivery(err: Any) -> None:
    if err is not None:
        raise AssertionError(f"Kafka delivery failed: {err}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run isolated end-to-end FinTech lakehouse acceptance suite")
    parser.add_argument("--clean-checkout", action="store_true", help="Run from a clean tracked-file snapshot.")
    parser.add_argument("--no-cache", action="store_true", help="Disable Docker build cache.")
    parser.add_argument("--keep-on-failure", action="store_true", help="Keep containers running on failure.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        run_smoke_test(
            clean_checkout=args.clean_checkout,
            no_cache=args.no_cache,
            keep_on_failure=args.keep_on_failure,
        )
        return 0
    except Exception as exc:
        print(f"[smoke] FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
