"""Repeatable isolated end-to-end acceptance test for the FinTech Real-Time Lakehouse.

Validates all Phase 1 and Phase 2 correctness, storage, security, schema evolution,
and checkpoint recovery guarantees in a disposable Docker Compose project:
  1. Valid transactions, exact duplicates, cross-window duplicates, conflicting duplicates
  2. Business-invalid Avro-valid records routed to bronze.transactions_rejected with Kafka metadata
  3. Out-of-order and late valid events (no silent watermark drops)
  4. Microsecond TIMESTAMP(6) and DECIMAL(18, 2) precision preservation
  5. Live Schema Registry BACKWARD_TRANSITIVE compatible & incompatible schema evolution
  6. Keyed HMAC-SHA256 pseudonymization stability and zero secret leakage in plans/logs
  7. Real job cancel + produce-while-down + checkpoint restoration (offset & RocksDB state proof)
  8. dbt Gold models + Silver/Gold tests + per-table Iceberg storage root isolation
  9. State-TTL expiry / repeated-key Iceberg v2 equality-delete upsert verification (content = 2)
 10. Malformed wire-level Avro explicit failure behavior (never silently dropped)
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
    proc = subprocess.run(cmd, cwd=str(cwd), env=env, capture_output=True, text=True, timeout=timeout)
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


def build_phase2_batches(now_utc: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Build deterministic Batch 1 (pre-recovery) and Batch 2 (produced while job is stopped)."""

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
        # Exact duplicate of tx-valid-1
        dict(rec_valid_1),
        rec_valid_2,
        # Duplicate across former 1-minute window boundary (+5 min)
        {**rec_valid_2, "event_time_epoch_us": epoch_microseconds(t_valid_2_cross_window)},
        rec_valid_3,
        # Conflicting duplicate of tx-valid-3 within TTL (must NOT mix fields in Silver)
        {
            **rec_valid_3,
            "amount": "9999.99",
            "location": "Lagos, NG",
            "is_flagged_suspicious": False,
        },
        # High-value alert + exact decimal precision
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
        # Late valid event (2 hours earlier)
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
        # Out-of-order valid event (45 minutes earlier, triggers elevated high-risk location alert)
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
        # 4 Avro-valid but business-invalid events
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

    # Batch 2 produced WHILE the Flink job is stopped between cancel and checkpoint restore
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
        # Exact duplicate of Batch 1 tx-valid-1 (tests restored RocksDB dedup state)
        dict(rec_valid_1),
        # Conflicting duplicate of Batch 1 tx-valid-3 (restored RocksDB must keep first-seen 1500.00)
        {
            **rec_valid_3,
            "amount": "7777.77",
            "location": "Sao Paulo, BR",
            "is_flagged_suspicious": False,
        },
    ]

    return batch1, batch2, t0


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


def verify_schema_evolution(sr_url: str, schema_path: Path) -> dict[str, bool]:
    """Verify compatible evolution is accepted and breaking changes are rejected."""

    base_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    sr_client = SchemaRegistryClient({"url": sr_url})
    subject = "financial.transactions-value"

    compatible = json.loads(json.dumps(base_schema))
    compatible["fields"].append(
        {"name": "merchant_category", "type": ["null", "string"], "default": None}
    )
    compatible_ok = bool(
        sr_client.test_compatibility(subject, Schema(json.dumps(compatible), "AVRO"), version="latest")
    )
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
    return {"compatible_accepted": compatible_ok, "incompatible_rejected": incompatible_rejected}


def get_consumer_group_committed_total(
    compose_base: list[str],
    work_dir: Path,
    env: dict[str, str],
    group_id: str,
) -> dict[int, int]:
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
    offsets: dict[int, int] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0] == group_id and parts[1] == "financial.transactions":
            try:
                part_id = int(parts[2])
                cur_offset = int(parts[3]) if parts[3].isdigit() else 0
                offsets[part_id] = cur_offset
            except ValueError:
                continue
    return offsets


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
            "FLINK_CHECKPOINT_INTERVAL_MS": "10000",
            "FLINK_TABLE_STATE_TTL": "30 min",
            "FLINK_RESTART_ATTEMPTS": "2",
            "FLINK_RESTART_DELAY_SECONDS": "2",
            "DBT_SILVER_WAIT_TIMEOUT_SECONDS": "180",
            "DBT_SILVER_MIN_ROWS": "7",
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

        # 4. Submit PyFlink job (creates Iceberg v2 Silver upsert table) + verify duplicate skip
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
        sub2_info = json.loads(sub2.stdout.strip().splitlines()[-1])
        assert sub2_info["submitted"] is False and sub2_info["jid"] == job1_id, sub2_info

        # Verify Iceberg v2 Silver metadata (unpartitioned, PK=transaction_id, upsert=true)
        silver_meta = http_json(f"{iceberg_rest_url}/v1/namespaces/silver/tables/transactions")["metadata"]
        assert silver_meta["format-version"] == 2, silver_meta
        current_schema = next(s for s in silver_meta["schemas"] if s["schema-id"] == silver_meta["current-schema-id"])
        tx_field_id = next(f["id"] for f in current_schema["fields"] if f["name"] == "transaction_id")
        assert current_schema.get("identifier-field-ids") == [tx_field_id], current_schema
        assert silver_meta["properties"].get("write.upsert.enabled") == "true", silver_meta["properties"]
        current_spec = next(p for p in silver_meta["partition-specs"] if p["spec-id"] == silver_meta["default-spec-id"])
        assert current_spec["fields"] == [], f"Expected unpartitioned Silver table, got {current_spec}"
        print("[smoke] Verified Iceberg v2 Silver metadata (unpartitioned, PK=transaction_id, write.upsert.enabled=true).", flush=True)

        # 5. Produce Batch 1 (13 events: valid, exact dup, cross-window dup, conflicting dup, late, ooo, 4 invalid)
        batch1, batch2, _ = build_phase2_batches(datetime.now(UTC))
        b1_summary = publish_fixture(batch1, work_dir=work_dir, temp_root=temp_root, name="batch1", sim_env=sim_env)

        # Verify Schema Evolution against live Schema Registry after subject registration
        schema_evo = verify_schema_evolution(sr_url, work_dir / "simulator" / "schemas" / "transaction.avsc")
        print(f"[smoke] Schema evolution verified: {schema_evo}", flush=True)

        # Wait for Batch 1 commit + completed externalized checkpoint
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

        b1_state = wait_for("Batch 1 checkpoint + Iceberg commit", batch1_committed, timeout=180.0, interval=3.0)
        chk_path = b1_state["checkpoint"]["external_path"]
        offsets_before = get_consumer_group_committed_total(compose_base, work_dir, env, "flink-kafka-to-iceberg")
        print(f"[smoke] Batch 1 committed at checkpoint={chk_path} offsets={offsets_before}", flush=True)

        # Verify zero secret exposure in Flink REST endpoints & logs
        for endpoint in (f"/jobs/{job1_id}", f"/jobs/{job1_id}/plan", f"/jobs/{job1_id}/config"):
            assert ephemeral_hmac_key not in json.dumps(http_json(f"{flink_url}{endpoint}")), f"HMAC key leaked in {endpoint}"
        for svc in ("flink-jobmanager", "flink-taskmanager"):
            log_txt = run_cmd([*compose_base, "logs", svc], cwd=work_dir, env=env).stdout
            assert ephemeral_hmac_key not in log_txt, f"HMAC key leaked in {svc} logs"
        print("[smoke] Verified zero PII_HMAC_KEY leakage in Flink REST endpoints and logs.", flush=True)

        # 6. Checkpoint recovery test: cancel job -> produce Batch 2 while down -> restore from chk_path
        http_json(f"{flink_url}/jobs/{job1_id}?mode=cancel", method="PATCH")
        wait_for(
            "job1 CANCELED",
            lambda: http_json(f"{flink_url}/jobs/{job1_id}").get("state") == "CANCELED",
            timeout=60.0,
            interval=1.5,
        )

        # Confirm checkpoint retained in MinIO flink-checkpoints bucket
        cp_ls = run_cmd([*compose_base, "exec", "-T", "minio", "ls", "-R", "/data/flink-checkpoints"], cwd=work_dir, env=env)
        assert "_metadata" in cp_ls.stdout and job1_id in cp_ls.stdout, cp_ls.stdout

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
                chk_path,
            ],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        restore_info = json.loads(sub_restore.stdout.strip().splitlines()[-1])
        assert restore_info["submitted"] is True and restore_info["state"] == "RUNNING", restore_info
        job2_id = restore_info["jid"]

        def batch2_recovered() -> dict[str, Any] | None:
            cp = http_json(f"{flink_url}/jobs/{job2_id}/checkpoints")
            restored = (cp.get("latest") or {}).get("restored")
            completed = (cp.get("latest") or {}).get("completed")
            if not restored or not completed:
                return None
            b_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
            r_cnt = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions_rejected").rows[0][0])
            s_cnt = int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0])
            if b_cnt == 16 and r_cnt == 4 and s_cnt == 7:
                return {"restored": restored, "completed": completed, "bronze": b_cnt, "rejected": r_cnt, "silver": s_cnt}
            return None

        b2_state = wait_for("Restored job checkpoint + Batch 2 commit", batch2_recovered, timeout=180.0, interval=3.0)
        assert b2_state["restored"]["external_path"] == chk_path, b2_state["restored"]
        offsets_after = get_consumer_group_committed_total(compose_base, work_dir, env, "flink-kafka-to-iceberg")
        assert sum(offsets_after.values()) == 16, f"Expected 16 total committed offsets, got {offsets_after}"
        print(f"[smoke] Checkpoint recovery verified (restored_from={chk_path}, offsets_after={offsets_after}).", flush=True)

        # 7. Exact Bronze, Rejected, Silver data + precision + HMAC + conflict-policy assertions
        bronze_meta_nulls = int(
            trino.execute(
                "SELECT count(*) FROM iceberg.bronze.transactions "
                "WHERE kafka_partition IS NULL OR kafka_offset IS NULL OR kafka_timestamp IS NULL"
            ).rows[0][0]
        )
        assert bronze_meta_nulls == 0

        tx3_bronze_amounts = sorted(
            r[0] for r in trino.execute(
                "SELECT CAST(amount AS VARCHAR) FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-valid-3'"
            ).rows
        )
        assert tx3_bronze_amounts == ["1500.00", "7777.77", "9999.99"], tx3_bronze_amounts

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
        assert all(r[2] is not None and r[3] is not None for r in rejected_rows), rejected_rows

        silver_rows = trino.execute(
            "SELECT transaction_id, account_id, device_id, CAST(amount AS VARCHAR), currency, "
            "location, is_flagged_suspicious, CAST(event_time AS VARCHAR), event_time_epoch_us "
            "FROM iceberg.silver.transactions ORDER BY transaction_id"
        ).rows
        silver_by_id = {r[0]: r for r in silver_rows}
        expected_silver_ids = ["tx-high-1", "tx-late-1", "tx-ooo-1", "tx-post-1", "tx-valid-1", "tx-valid-2", "tx-valid-3"]
        assert sorted(silver_by_id.keys()) == expected_silver_ids, silver_by_id.keys()

        # Exact microsecond precision & decimal precision
        assert silver_by_id["tx-valid-1"][7].endswith(".123456"), silver_by_id["tx-valid-1"][7]
        assert silver_by_id["tx-valid-2"][7].endswith(".654321"), silver_by_id["tx-valid-2"][7]
        assert silver_by_id["tx-post-1"][7].endswith(".789012"), silver_by_id["tx-post-1"][7]
        assert Decimal(silver_by_id["tx-high-1"][3]) == Decimal("12500.75")

        # Conflicting duplicate policy: complete first-seen record retained across both Batch 1 and post-recovery Batch 2
        tx3_silver = silver_by_id["tx-valid-3"]
        assert (tx3_silver[3], tx3_silver[5], bool(tx3_silver[6])) == ("1500.00", "Tokyo, JP", True), tx3_silver

        # Deterministic HMAC-SHA256 verification (pre- and post-recovery records)
        assert silver_by_id["tx-valid-1"][1] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000001")
        assert silver_by_id["tx-valid-1"][2] == expected_hmac("DEV-HMAC-", ephemeral_hmac_key, "dev_000000000001")
        assert silver_by_id["tx-post-1"][1] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000007")

        # 8. Run dbt-runner (wait_for_silver + debug + run --select gold + test --select source:silver gold)
        dbt_proc = run_cmd(
            [*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"],
            cwd=work_dir,
            env=env,
            timeout=300.0,
        )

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
            ["EUR", 1, 0, "400.25", "400.25"],
            ["THB", 1, 0, "6000.00", "6000.00"],
            ["USD", 5, 1, "14651.25", "13151.25"],
        ], gold_liq_totals

        # Verify isolated per-table Iceberg storage roots
        table_roots: dict[str, set[str]] = {}
        for tbl in (
            '"iceberg"."bronze"."transactions$files"',
            '"iceberg"."bronze"."transactions_rejected$files"',
            '"iceberg"."silver"."transactions$files"',
            '"iceberg"."gold"."gold_fraud_alerts$files"',
            '"iceberg"."gold"."gold_hourly_liquidity$files"',
        ):
            files = [r[0] for r in trino.execute(f"SELECT file_path FROM {tbl}").rows]
            assert files, f"No files for {tbl}"
            table_roots[tbl] = {fp.split("/data/", 1)[0] for fp in files}
            for fp in files:
                assert not fp.startswith("s3://warehouse/data/"), fp
        all_roots = [root for roots in table_roots.values() for root in roots]
        assert len(all_roots) == len(set(all_roots)), f"Overlapping table roots: {table_roots}"

        # 9. State expiration + Iceberg v2 equality-delete upsert verification
        http_json(f"{flink_url}/jobs/{job2_id}?mode=cancel", method="PATCH")
        wait_for("job2 CANCELED", lambda: http_json(f"{flink_url}/jobs/{job2_id}").get("state") == "CANCELED", timeout=60.0)

        sub_ttl = run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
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
        ttl_job_id = json.loads(sub_ttl.stdout.strip().splitlines()[-1])["jid"]

        replay_ts = datetime.now(UTC)
        replay_1 = {
            **batch1[0],
            "amount": "555.55",
            "location": "Singapore, SG",
            "event_time_epoch_us": epoch_microseconds(replay_ts),
        }
        publish_fixture([replay_1], work_dir=work_dir, temp_root=temp_root, name="ttl_replay_1", sim_env=sim_env)
        wait_for(
            "TTL replay 1 upsert visible",
            lambda: trino.execute(
                "SELECT CAST(amount AS VARCHAR) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'"
            ).rows == [["555.55"]],
            timeout=90.0,
            interval=2.0,
        )
        # Wait past the 2s state TTL so Flink evicts tx-valid-1 and Iceberg equality delete handles the next write
        time.sleep(3.5)
        replay_2 = {
            **batch1[0],
            "amount": "888.88",
            "location": "Paris, FR",
            "event_time_epoch_us": epoch_microseconds(datetime.now(UTC)),
        }
        publish_fixture([replay_2], work_dir=work_dir, temp_root=temp_root, name="ttl_replay_2", sim_env=sim_env)
        wait_for(
            "TTL replay 2 upsert visible",
            lambda: trino.execute(
                "SELECT CAST(amount AS VARCHAR), location FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'"
            ).rows == [["888.88", "Paris, FR"]],
            timeout=90.0,
            interval=2.0,
        )
        silver_tx1_count = int(
            trino.execute("SELECT count(*) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows[0][0]
        )
        assert silver_tx1_count == 1, f"Expected 1 canonical row after TTL upsert, got {silver_tx1_count}"
        eq_delete_files = int(
            trino.execute('SELECT count(*) FROM "iceberg"."silver"."transactions$files" WHERE content = 2').rows[0][0]
        )
        assert eq_delete_files >= 1, "Expected >= 1 Iceberg v2 equality-delete file (content=2) in silver.transactions$files"
        print(f"[smoke] Verified post-TTL Iceberg v2 equality-delete upsert (tx-valid-1 count=1, eq_delete_files={eq_delete_files}).", flush=True)

        # 10. Malformed wire-level Avro payload explicit failure verification
        raw_producer = Producer({"bootstrap.servers": kafka_bootstrap})
        raw_producer.produce("financial.transactions", key=b"poison-avro", value=b"\xff\x00not-valid-confluent-avro")
        assert raw_producer.flush(15.0) == 0

        def job_failed_on_malformed_avro() -> str | None:
            state = http_json(f"{flink_url}/jobs/{ttl_job_id}").get("state")
            if state == "FAILED":
                exc_payload = http_json(f"{flink_url}/jobs/{ttl_job_id}/exceptions")
                return str(exc_payload.get("root-exception") or exc_payload)
            return None

        avro_failure = wait_for("Flink explicit failure on malformed Avro", job_failed_on_malformed_avro, timeout=90.0, interval=2.0)
        assert any(tok in avro_failure.lower() for tok in ("avro", "magic", "deserializ", "schema")), avro_failure
        print(f"[smoke] Verified explicit failure on malformed Avro: {avro_failure.splitlines()[0]}", flush=True)

        report = {
            "project_name": project_name,
            "clean_checkout": clean_checkout,
            "batch1_producer": b1_summary,
            "batch2_producer": b2_summary,
            "schema_evolution": schema_evo,
            "silver_iceberg_metadata": {
                "format_version": silver_meta["format-version"],
                "identifier_field_ids": current_schema.get("identifier-field-ids"),
                "write_upsert_enabled": silver_meta["properties"].get("write.upsert.enabled"),
                "partition_fields": current_spec["fields"],
            },
            "checkpoint_recovery": {
                "job1_id": job1_id,
                "retained_checkpoint": chk_path,
                "job2_id": job2_id,
                "restored_from": b2_state["restored"]["external_path"],
                "offsets_before_cancel": offsets_before,
                "offsets_after_recovery": offsets_after,
            },
            "post_recovery_counts": {
                "bronze": b2_state["bronze"],
                "rejected": b2_state["rejected"],
                "silver": b2_state["silver"],
                "gold_fraud_alerts": len(gold_alerts),
                "gold_hourly_liquidity_currencies": len(gold_liq_totals),
            },
            "rejected_reasons": [(r[0], r[1]) for r in rejected_rows],
            "gold_fraud_alerts": gold_alerts,
            "gold_hourly_liquidity_totals": gold_liq_totals,
            "ttl_upsert_verification": {
                "tx_valid_1_count": silver_tx1_count,
                "tx_valid_1_final_payload": ["888.88", "Paris, FR"],
                "equality_delete_file_count": eq_delete_files,
            },
            "malformed_avro_error": avro_failure.splitlines()[0],
            "table_storage_roots": {k: sorted(v) for k, v in table_roots.items()},
            "dbt_output_tail": dbt_proc.stdout.strip().splitlines()[-8:],
        }
        print("\n[smoke] ALL PHASE 2 ACCEPTANCE SCENARIOS PASSED!", flush=True)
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
