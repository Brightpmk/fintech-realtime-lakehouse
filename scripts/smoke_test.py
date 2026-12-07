"""Repeatable isolated end-to-end smoke test for the FinTech Real-Time Lakehouse.

Validates the full pipeline in a disposable Docker Compose project with
ephemeral secrets and dynamically allocated host ports so existing user
containers, volumes, networks, and data are never modified:

  Python Simulator -> Avro + Schema Registry -> Kafka (3 partitions)
    -> PyFlink (RocksDB + S3 checkpoints) -> Iceberg Bronze & Silver
    -> Trino -> dbt Gold Models + Silver/Gold dbt Tests
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from simulator.main_generator import epoch_microseconds  # noqa: E402
from storage.trino_client import TrinoClient, TrinoConfig, TrinoError  # noqa: E402


def allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_get_json(url: str, *, timeout: float = 5.0) -> Any:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_for_condition(
    description: str,
    check_fn,
    *,
    timeout_seconds: float,
    poll_interval_seconds: float = 2.0,
) -> Any:
    deadline = time.monotonic() + timeout_seconds
    last_error: str = "condition returned falsy"
    while True:
        try:
            result = check_fn()
            if result:
                return result
        except Exception as exc:
            last_error = str(exc)

        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout_seconds:.0f}s waiting for {description} "
                f"(last status: {last_error})"
            )
        time.sleep(poll_interval_seconds)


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
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (exit={proc.returncode}): {' '.join(cmd)}\n"
            f"--- STDOUT ---\n{proc.stdout}\n--- STDERR ---\n{proc.stderr}"
        )
    return proc


def prepare_clean_checkout(source_root: Path, dest_dir: Path) -> Path:
    """Create a clean copy containing only tracked/non-ignored repository files."""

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
        if not rel:
            continue
        src = source_root / rel
        if not src.is_file():
            continue
        dst = dest_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        copied += 1

    if (dest_dir / "tmp").exists() or (dest_dir / ".env").exists() or (dest_dir / ".venv").exists():
        raise RuntimeError("Clean checkout snapshot unexpectedly contains ignored artifacts")

    print(f"[smoke] Prepared clean checkout snapshot at {dest_dir} ({copied} tracked/non-ignored files)")
    return dest_dir


def build_deterministic_fixture(now_utc: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Build 6 primary W1 events + 3 watermark-advancing W2 events in one UTC hour."""

    if now_utc.minute < 6:
        base_hour = (now_utc - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
        w1_start = base_hour.replace(minute=50)
    else:
        base_hour = now_utc.replace(minute=0, second=0, microsecond=0)
        w1_start = base_hour.replace(minute=now_utc.minute - 5)

    w2_start = w1_start + timedelta(minutes=2)

    primary = [
        {
            "transaction_id": "smoke-tx-001",
            "account_id": "acct_000000000001",
            "amount": "100.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=10)),
            "device_id": "dev_000000000001",
            "location": "Austin, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "smoke-tx-002",
            "account_id": "acct_000000000002",
            "amount": "250.50",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=15)),
            "device_id": "dev_000000000002",
            "location": "London, GB",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "smoke-tx-003",
            "account_id": "acct_000000000003",
            "amount": "1500.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=20)),
            "device_id": "dev_000000000003",
            "location": "Tokyo, JP",
            "is_flagged_suspicious": True,
        },
        {
            "transaction_id": "smoke-tx-004",
            "account_id": "acct_000000000004",
            "amount": "12500.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=25)),
            "device_id": "dev_000000000004",
            "location": "New York, US",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "smoke-tx-005",
            "account_id": "acct_000000000005",
            "amount": "400.25",
            "currency": "EUR",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=30)),
            "device_id": "dev_000000000005",
            "location": "Berlin, DE",
            "is_flagged_suspicious": False,
        },
        {
            "transaction_id": "smoke-tx-006",
            "account_id": "acct_000000000006",
            "amount": "6000.00",
            "currency": "THB",
            "event_time_epoch_us": epoch_microseconds(w1_start + timedelta(seconds=35)),
            "device_id": "dev_000000000006",
            "location": "Bangkok, TH",
            "is_flagged_suspicious": False,
        },
    ]

    # Watermark-advancing events in W2 = W1 + 2m close the 1-minute W1 window
    # deterministically once source idle timeout / watermarks advance past W1_end + 5s.
    watermark_advancers = [
        {
            "transaction_id": f"smoke-wm-00{i}",
            "account_id": f"acct_wm000000000{i}",
            "amount": "10.00",
            "currency": "USD",
            "event_time_epoch_us": epoch_microseconds(w2_start + timedelta(seconds=10 + i * 5)),
            "device_id": f"dev_wm000000000{i}",
            "location": "Zurich, CH",
            "is_flagged_suspicious": False,
        }
        for i in range(1, 4)
    ]

    return primary, watermark_advancers, base_hour


def expected_masked_id(prefix: str, salt: str, raw_value: str) -> str:
    digest = hashlib.sha256(f"{salt}:{raw_value}".encode("utf-8")).hexdigest()[:32]
    return f"{prefix}{digest}"


def extract_table_data_root(file_path: str) -> str:
    """Return the Iceberg table root prefix before '/data/'."""

    if "/data/" not in file_path:
        raise AssertionError(f"Unexpected Iceberg data file path without '/data/': {file_path}")
    return file_path.split("/data/", 1)[0]


def collect_diagnostics(compose_base: list[str], work_dir: Path, env: dict[str, str], flink_url: str) -> None:
    print("\n================ FAILURE DIAGNOSTICS ================", file=sys.stderr)
    ps = run_cmd([*compose_base, "ps", "-a"], cwd=work_dir, env=env, check=False)
    print(ps.stdout, file=sys.stderr)

    try:
        jobs = http_get_json(f"{flink_url}/jobs/overview")
        print(f"Flink /jobs/overview: {json.dumps(jobs)}", file=sys.stderr)
        for job_item in jobs.get("jobs") or []:
            jid = job_item.get("jid")
            if jid:
                excs = http_get_json(f"{flink_url}/jobs/{jid}/exceptions")
                print(f"Flink exceptions ({jid}): {json.dumps(excs)[:2000]}", file=sys.stderr)
    except Exception as exc:
        print(f"Could not query Flink diagnostics: {exc}", file=sys.stderr)

    for service in ("kafka", "kafka-init", "schema-registry", "flink-jobmanager", "flink-taskmanager", "iceberg-rest", "trino"):
        logs = run_cmd([*compose_base, "logs", "--tail", "40", service], cwd=work_dir, env=env, check=False)
        sanitized = logs.stdout[-2500:]
        for secret_key in ("AWS_SECRET_ACCESS_KEY", "PII_HASH_SALT", "ICEBERG_CATALOG_DB_PASSWORD"):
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

    ephemeral_salt = secrets.token_hex(32)
    env = os.environ.copy()
    env.update(ports)
    env.update(
        {
            "AWS_ACCESS_KEY_ID": "smokeadmin",
            "AWS_SECRET_ACCESS_KEY": secrets.token_urlsafe(24),
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "PII_HASH_SALT": ephemeral_salt,
            "ICEBERG_CATALOG_DB_NAME": "iceberg",
            "ICEBERG_CATALOG_DB_USER": "iceberg",
            "ICEBERG_CATALOG_DB_PASSWORD": secrets.token_urlsafe(20),
            "TRINO_USER": "admin",
            "FLINK_CHECKPOINT_INTERVAL_MS": "15000",
            "FLINK_DEDUP_WINDOW_MINUTES": "1",
            "FLINK_WATERMARK_LATENESS_SECONDS": "5",
            "FLINK_SOURCE_IDLE_TIMEOUT": "10 s",
            "DBT_SILVER_WAIT_TIMEOUT_SECONDS": "180",
            "DBT_SILVER_MIN_ROWS": "6",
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

    trino_client = TrinoClient(
        TrinoConfig(
            statement_url=trino_statement_url,
            user="admin",
            catalog="iceberg",
            source="fintech-smoke-test",
            query_timeout_seconds=60.0,
        )
    )

    failed = False
    try:
        print(f"[smoke] Project={project_name} clean_checkout={clean_checkout} ports={ports}")

        # 1. Build images (including dbt-runner profile image)
        build_cmd = [*compose_base, "--profile", "dbt", "build"]
        if no_cache:
            build_cmd.append("--no-cache")
        print("[smoke] Building Docker images...")
        run_cmd(build_cmd, cwd=work_dir, env=env, timeout=900.0)

        # 2. Start infrastructure
        print("[smoke] Starting infrastructure services...")
        run_cmd([*compose_base, "up", "-d"], cwd=work_dir, env=env, timeout=300.0)

        # 3. Wait for actual service readiness
        print("[smoke] Waiting for Schema Registry, Iceberg REST, Flink TaskManager, and Trino...")
        wait_for_condition(
            "Schema Registry /subjects",
            lambda: isinstance(http_get_json(f"{sr_url}/subjects"), list),
            timeout_seconds=120.0,
        )
        wait_for_condition(
            "Iceberg REST /v1/config",
            lambda: "defaults" in http_get_json(f"{iceberg_rest_url}/v1/config"),
            timeout_seconds=120.0,
        )
        wait_for_condition(
            "Flink cluster >= 1 TaskManager and >= 2 slots",
            lambda: (
                (ov := http_get_json(f"{flink_url}/overview"))
                and int(ov.get("taskmanagers", 0)) >= 1
                and int(ov.get("slots-available", 0)) >= 2
            ),
            timeout_seconds=120.0,
        )
        wait_for_condition(
            "Trino iceberg catalog readiness",
            lambda: trino_client.execute("SHOW SCHEMAS FROM iceberg").state == "FINISHED",
            timeout_seconds=120.0,
        )

        # 4. Verify Kafka topic exists with 3 partitions
        topic_desc = run_cmd(
            [
                *compose_base,
                "exec",
                "-T",
                "kafka",
                "kafka-topics",
                "--bootstrap-server",
                "kafka:29092",
                "--describe",
                "--topic",
                "financial.transactions",
            ],
            cwd=work_dir,
            env=env,
        )
        if "PartitionCount: 3" not in topic_desc.stdout:
            raise AssertionError(f"Expected PartitionCount: 3 for financial.transactions:\n{topic_desc.stdout}")
        print("[smoke] Verified Kafka topic financial.transactions has 3 partitions.")

        # 5. Initialize Iceberg schemas and tables
        init_env = env.copy()
        init_env["TRINO_STATEMENT_URL"] = trino_statement_url
        run_cmd(
            [sys.executable, str(work_dir / "storage" / "iceberg_init.py")],
            cwd=work_dir,
            env=init_env,
            timeout=120.0,
        )
        print("[smoke] Initialized Iceberg bronze/silver/gold schemas and streaming tables.")

        # 6. Submit Flink job idempotently and verify duplicate protection
        sub1 = run_cmd(
            [*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
            cwd=work_dir,
            env=env,
            timeout=180.0,
        )
        sub1_info = json.loads(sub1.stdout.strip().splitlines()[-1])
        assert sub1_info["submitted"] is True and sub1_info["state"] == "RUNNING", sub1_info
        job_id = sub1_info["jid"]

        sub2 = run_cmd(
            [*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
            cwd=work_dir,
            env=env,
            timeout=60.0,
        )
        sub2_info = json.loads(sub2.stdout.strip().splitlines()[-1])
        assert sub2_info["submitted"] is False and sub2_info["jid"] == job_id, sub2_info
        print(f"[smoke] Flink job RUNNING (jid={job_id}) and duplicate submission skipped cleanly.")

        # 7. Produce deterministic transactions through simulator
        primary_records, wm_records, expected_hour_bucket = build_deterministic_fixture(datetime.now(UTC))
        all_records = primary_records + wm_records
        fixture_path = temp_root / "fixture.json"
        manifest_path = temp_root / "manifest.json"
        fixture_path.write_text(json.dumps(all_records, indent=2), encoding="utf-8")

        sim_env = env.copy()
        sim_env["KAFKA_BOOTSTRAP_SERVERS"] = kafka_bootstrap
        sim_env["SCHEMA_REGISTRY_URL"] = sr_url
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
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        summary = manifest["summary"]
        assert summary["delivered_count"] == len(all_records), summary
        assert summary["total_failed"] == 0, summary
        print(f"[smoke] Simulator delivered {summary['delivered_count']}/{len(all_records)} messages with 0 failures.")

        # 8. Wait for successful Flink checkpoint + committed Bronze (9) and Silver (6) rows
        def bronze_and_silver_ready() -> dict[str, Any] | None:
            cp = http_get_json(f"{flink_url}/jobs/{job_id}/checkpoints")
            completed_cps = int((cp.get("counts") or {}).get("completed", 0))
            if completed_cps < 1:
                return None

            bronze_cnt = int(trino_client.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
            silver_cnt = int(trino_client.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0])
            rejected_cnt = int(trino_client.execute("SELECT count(*) FROM iceberg.bronze.transactions_rejected").rows[0][0])
            if bronze_cnt == len(all_records) and silver_cnt == len(primary_records):
                return {
                    "completed_checkpoints": completed_cps,
                    "latest_checkpoint": (cp.get("latest") or {}).get("completed"),
                    "bronze_count": bronze_cnt,
                    "silver_count": silver_cnt,
                    "rejected_count": rejected_cnt,
                }
            return None

        commit_status = wait_for_condition(
            f"Flink checkpoints + Bronze={len(all_records)} & Silver={len(primary_records)} rows",
            bronze_and_silver_ready,
            timeout_seconds=180.0,
            poll_interval_seconds=3.0,
        )
        print(f"[smoke] Committed in Iceberg: {commit_status}")

        # 9. Verify Iceberg snapshots & Flink checkpoints in MinIO
        bronze_snapshots = int(
            trino_client.execute('SELECT count(*) FROM "iceberg"."bronze"."transactions$snapshots"').rows[0][0]
        )
        silver_snapshots = int(
            trino_client.execute('SELECT count(*) FROM "iceberg"."silver"."transactions$snapshots"').rows[0][0]
        )
        assert bronze_snapshots >= 1 and silver_snapshots >= 1

        cp_ls = run_cmd(
            [*compose_base, "exec", "-T", "minio", "ls", "-R", "/data/flink-checkpoints"],
            cwd=work_dir,
            env=env,
        )
        assert "kafka-to-iceberg" in cp_ls.stdout and "_metadata" in cp_ls.stdout, cp_ls.stdout

        # 10. Run dbt-runner container (wait_for_silver + dbt debug + dbt run + dbt test)
        print("[smoke] Running dbt-runner container (wait_for_silver + debug + run + test)...")
        dbt_proc = run_cmd(
            [*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"],
            cwd=work_dir,
            env=env,
            timeout=300.0,
        )
        print("[smoke] dbt-runner completed successfully.")

        # 11. Verify exact Bronze, Silver, Rejected, and Gold data
        bronze_ids = sorted(
            r[0] for r in trino_client.execute("SELECT transaction_id FROM iceberg.bronze.transactions").rows
        )
        expected_bronze_ids = sorted(r["transaction_id"] for r in all_records)
        assert bronze_ids == expected_bronze_ids, (bronze_ids, expected_bronze_ids)

        silver_rows = trino_client.execute(
            "SELECT transaction_id, account_id, device_id, CAST(amount AS VARCHAR), currency, is_flagged_suspicious "
            "FROM iceberg.silver.transactions ORDER BY transaction_id"
        ).rows
        silver_ids = [r[0] for r in silver_rows]
        expected_silver_ids = sorted(r["transaction_id"] for r in primary_records)
        assert silver_ids == expected_silver_ids, (silver_ids, expected_silver_ids)

        primary_by_id = {r["transaction_id"]: r for r in primary_records}
        for tx_id, masked_acct, masked_dev, amount_str, currency, flagged in silver_rows:
            src = primary_by_id[tx_id]
            assert masked_acct == expected_masked_id("ACC-SHA256-", ephemeral_salt, src["account_id"]), (tx_id, masked_acct)
            assert masked_dev == expected_masked_id("DEV-SHA256-", ephemeral_salt, src["device_id"]), (tx_id, masked_dev)
            assert Decimal(amount_str) == Decimal(src["amount"]), (tx_id, amount_str, src["amount"])
            assert currency == src["currency"]
            assert bool(flagged) is bool(src["is_flagged_suspicious"])

        assert commit_status["rejected_count"] == 0

        gold_alerts_rows = trino_client.execute(
            "SELECT transaction_id, alert_reason, CAST(amount AS VARCHAR), currency "
            "FROM iceberg.gold.gold_fraud_alerts ORDER BY transaction_id"
        ).rows
        expected_alerts = [
            ["smoke-tx-003", "SIMULATOR_FLAG", "1500.00", "USD"],
            ["smoke-tx-004", "HIGH_AMOUNT_HIGH_RISK_LOCATION", "12500.00", "USD"],
            ["smoke-tx-006", "ELEVATED_AMOUNT_HIGH_RISK_LOCATION", "6000.00", "THB"],
        ]
        assert gold_alerts_rows == expected_alerts, (gold_alerts_rows, expected_alerts)

        gold_liq_rows = trino_client.execute(
            "SELECT currency, transaction_count, suspicious_transaction_count, "
            "CAST(total_amount AS VARCHAR), CAST(net_amount AS VARCHAR) "
            "FROM iceberg.gold.gold_hourly_liquidity ORDER BY currency"
        ).rows
        expected_liq = [
            ["EUR", 1, 0, "400.25", "400.25"],
            ["THB", 1, 0, "6000.00", "6000.00"],
            ["USD", 4, 1, "14350.50", "12850.50"],
        ]
        assert gold_liq_rows == expected_liq, (gold_liq_rows, expected_liq)

        # 12. Verify per-table Iceberg storage isolation at runtime
        table_roots: dict[str, set[str]] = {}
        for tbl in (
            '"iceberg"."bronze"."transactions$files"',
            '"iceberg"."silver"."transactions$files"',
            '"iceberg"."gold"."gold_fraud_alerts$files"',
            '"iceberg"."gold"."gold_hourly_liquidity$files"',
        ):
            files = [r[0] for r in trino_client.execute(f"SELECT file_path FROM {tbl}").rows]
            assert files, f"No files reported for {tbl}"
            roots = {extract_table_data_root(p) for p in files}
            for fp in files:
                assert not fp.startswith("s3://warehouse/data/"), f"Shared warehouse/data path detected: {fp}"
                assert not fp.startswith("s3://flink-checkpoints/"), f"Checkpoint bucket overlap: {fp}"
            table_roots[tbl] = roots

        all_roots = [root for roots in table_roots.values() for root in roots]
        assert len(all_roots) == len(set(all_roots)), f"Overlapping Iceberg table data roots: {table_roots}"

        report = {
            "project_name": project_name,
            "clean_checkout": clean_checkout,
            "intended_transactions": len(all_records),
            "primary_window_transactions": len(primary_records),
            "watermark_advancer_transactions": len(wm_records),
            "expected_hour_bucket_utc": expected_hour_bucket.isoformat(),
            "producer_summary": summary,
            "flink_job_id": job_id,
            "duplicate_submission_prevented": sub2_info["submitted"] is False,
            "completed_checkpoints": commit_status["completed_checkpoints"],
            "bronze_snapshots": bronze_snapshots,
            "silver_snapshots": silver_snapshots,
            "counts": {
                "bronze": len(bronze_ids),
                "silver": len(silver_ids),
                "rejected": commit_status["rejected_count"],
                "gold_fraud_alerts": len(gold_alerts_rows),
                "gold_hourly_liquidity": len(gold_liq_rows),
            },
            "bronze_ids": bronze_ids,
            "silver_ids": silver_ids,
            "gold_fraud_alerts": gold_alerts_rows,
            "gold_hourly_liquidity": gold_liq_rows,
            "table_storage_roots": {k: sorted(v) for k, v in table_roots.items()},
            "dbt_output_tail": dbt_proc.stdout.strip().splitlines()[-15:],
        }
        print("\n[smoke] ALL END-TO-END ASSERTIONS PASSED!")
        print(json.dumps(report, indent=2))
        return report
    except Exception:
        failed = True
        collect_diagnostics(compose_base, work_dir, env, flink_url)
        raise
    finally:
        if not (failed and keep_on_failure):
            print(f"[smoke] Cleaning up disposable project {project_name}...")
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
    parser = argparse.ArgumentParser(description="Run isolated end-to-end FinTech lakehouse smoke test")
    parser.add_argument(
        "--clean-checkout",
        action="store_true",
        help="Copy only tracked/non-ignored files to a temporary directory before building and running.",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Pass --no-cache to docker compose build.",
    )
    parser.add_argument(
        "--keep-on-failure",
        action="store_true",
        help="Keep disposable containers running if the smoke test fails.",
    )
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
