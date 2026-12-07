"""Isolated end-to-end acceptance test for the FinTech Real-Time Lakehouse.

Validates all Phase 1, Phase 2, and Phase 3 guarantees in a disposable Compose project:
  1. Valid/invalid Avro records, exact/cross-window/conflicting duplicates, late/OOO events
  2. Native Iceberg day(event_time) Bronze partitioning + unpartitioned Iceberg v2 Silver PK upsert
  3. Microsecond TIMESTAMP(6), DECIMAL(18, 2), keyed HMAC-SHA256, zero secret leakage
  4. Unexpected TaskManager SIGKILL auto-recovery + Bronze (partition, offset) multiplicity = 0
  5. Planned cancel + produce-while-down + explicit --restore-path checkpoint restoration
  6. Live Schema Registry BACKWARD_TRANSITIVE evolution (breaking rejection + v2 produce/consume)
  7. Currency-specific Gold fraud rules, UTC hourly transaction metrics, 10d historical backfill, idempotent rerun
  8. Malformed wire-level Avro diagnosis, single-record quarantine, partition-scoped offset reset, recovery
  9. State TTL=2s expiry + Iceberg v2 equality-delete upserts + mutable-Silver Gold stale-record cleanup
 10. Live Iceberg maintenance (optimize, optimize_manifests, expire_snapshots, isolated remove_orphan_files)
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

from simulator.main_generator import ensure_schema_registry_compatibility, epoch_microseconds  # noqa: E402
from storage.trino_client import TrinoClient, TrinoConfig  # noqa: E402


def allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_json(url: str, *, method: str = "GET", timeout: float = 10.0) -> Any:
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=timeout) as resp:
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


def run_cmd(cmd: list[str], *, cwd: Path, env: dict[str, str], timeout: float = 600.0, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, cwd=str(cwd), env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(f"Command failed (exit={proc.returncode}): {' '.join(cmd)}\n--- STDOUT ---\n{proc.stdout}\n--- STDERR ---\n{proc.stderr}")
    return proc


def prepare_clean_checkout(source_root: Path, dest_dir: Path) -> Path:
    """Copy only Git-tracked files (excluding untracked files, .env, or nested repos)."""

    res = subprocess.run(["git", "ls-files"], cwd=str(source_root), capture_output=True, text=True, encoding="utf-8", check=True)
    for rel in (line.strip() for line in res.stdout.splitlines() if line.strip()):
        src = source_root / rel
        if src.is_file():
            dst = dest_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
    return dest_dir


def expected_hmac(prefix: str, key: str, raw_value: str) -> str:
    return f"{prefix}{hmac.new(key.encode('utf-8'), f'{prefix}{raw_value}'.encode('utf-8'), hashlib.sha256).hexdigest()}"


def _tx(tx_id: str, acct: str, amount: str, currency: str, ts: datetime | int, dev: str, loc: str, flagged: bool = False) -> dict[str, Any]:
    return {
        "transaction_id": tx_id,
        "account_id": acct,
        "amount": amount,
        "currency": currency,
        "event_time_epoch_us": ts if isinstance(ts, int) else epoch_microseconds(ts),
        "device_id": dev,
        "location": loc,
        "is_flagged_suspicious": flagged,
    }


def build_batches(now_utc: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], datetime]:
    base = now_utc.replace(minute=0, second=0, microsecond=0)
    t0 = base - timedelta(hours=1) if now_utc.minute < 10 else base

    r1 = _tx("tx-valid-1", "acct_000000000001", "100.00", "USD", t0.replace(second=10, microsecond=123456), "dev_000000000001", "Austin, US")
    r2 = _tx("tx-valid-2", "acct_000000000002", "250.50", "USD", t0.replace(second=15, microsecond=654321), "dev_000000000002", "London, GB")
    r3 = _tx("tx-valid-3", "acct_000000000003", "1500.00", "USD", t0.replace(second=20, microsecond=111111), "dev_000000000003", "Tokyo, JP", flagged=True)

    batch1 = [
        r1,
        dict(r1),  # Exact duplicate
        r2,
        {**r2, "event_time_epoch_us": epoch_microseconds(t0.replace(minute=6, second=15, microsecond=654321))},  # Cross-window dup
        r3,
        {**r3, "amount": "9999.99", "location": "Lagos, NG", "is_flagged_suspicious": False},  # Conflicting dup
        _tx("tx-high-1", "acct_000000000004", "12500.75", "USD", t0.replace(second=25, microsecond=222222), "dev_000000000004", "New York, US"),
        _tx("tx-thb-ok", "acct_000000000005", "6000.00", "THB", t0 - timedelta(minutes=45), "dev_000000000005", "Bangkok, TH"),
        _tx("tx-thb-alert", "acct_000000000006", "200000.00", "THB", t0 - timedelta(minutes=40), "dev_000000000006", "Bangkok, TH"),
        _tx("tx-jpy-alert", "acct_000000000007", "1600000.00", "JPY", t0.replace(second=30), "dev_000000000007", "Tokyo, JP", flagged=True),
        _tx("tx-late-1", "acct_000000000008", "400.25", "EUR", t0 - timedelta(hours=2), "dev_000000000008", "Berlin, DE"),
        _tx("tx-hist-1", "acct_000000000009", "15000.00", "JPY", t0 - timedelta(days=10), "dev_000000000009", "Osaka, JP"),
        # 4 Avro-valid business-invalid records
        _tx("tx-inv-amt", "acct_invalid00001", "-25.00", "USD", t0, "dev_invalid00001", "Austin, US"),
        _tx("tx-inv-ccy", "acct_invalid00002", "50.00", "BTC", t0, "dev_invalid00002", "Austin, US"),
        _tx("", "acct_invalid00003", "50.00", "USD", t0, "dev_invalid00003", "Austin, US"),
        _tx("tx-inv-ts", "acct_invalid00004", "50.00", "USD", 12345, "dev_invalid00004", "Austin, US"),
    ]
    crash_batch = [
        _tx("tx-crash-1", "acct_000000000010", "420.00", "USD", t0.replace(second=35, microsecond=444555), "dev_000000000010", "Seattle, US"),
        dict(r1),
        {**r3, "amount": "6666.66", "location": "Lagos, NG", "is_flagged_suspicious": False},
    ]
    batch2 = [
        _tx("tx-post-1", "acct_000000000011", "300.00", "USD", t0.replace(second=40, microsecond=789012), "dev_000000000011", "Austin, US"),
        dict(r1),
        {**r3, "amount": "7777.77", "location": "Sao Paulo, BR", "is_flagged_suspicious": False},
    ]
    return batch1, crash_batch, batch2, t0


def publish_fixture(records: list[dict[str, Any]], *, work_dir: Path, temp_root: Path, name: str, sim_env: dict[str, str]) -> dict[str, Any]:
    fixture, manifest = temp_root / f"{name}.json", temp_root / f"{name}_manifest.json"
    fixture.write_text(json.dumps(records, indent=2), encoding="utf-8")
    run_cmd(
        [sys.executable, str(work_dir / "simulator" / "main_generator.py"), "--input-file", str(fixture), "--output-manifest", str(manifest)],
        cwd=work_dir,
        env=sim_env,
        timeout=120.0,
    )
    summary = json.loads(manifest.read_text(encoding="utf-8"))["summary"]
    assert summary["delivered_count"] == len(records) and summary["total_failed"] == 0, summary
    return summary


def assert_no_bronze_duplicate_offsets(trino: TrinoClient, expected_count: int) -> None:
    total = int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0])
    assert total == expected_count, f"Expected {expected_count} Bronze rows, got {total}"
    dups = trino.execute(
        "SELECT kafka_partition, kafka_offset, count(*) FROM iceberg.bronze.transactions GROUP BY 1, 2 HAVING count(*) > 1"
    ).rows
    assert dups == [], f"Duplicate Bronze source offsets detected: {dups}"


def describe_consumer_group(compose_base: list[str], work_dir: Path, env: dict[str, str], group_id: str) -> dict[int, dict[str, int]]:
    proc = run_cmd(
        [*compose_base, "exec", "-T", "kafka", "kafka-consumer-groups", "--bootstrap-server", "kafka:29092", "--describe", "--group", group_id],
        cwd=work_dir,
        env=env,
        check=False,
    )
    info: dict[int, dict[str, int]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group_id and parts[1] == "financial.transactions" and parts[2].isdigit():
            cur = int(parts[3]) if parts[3].isdigit() else 0
            end = int(parts[4]) if parts[4].isdigit() else 0
            lag = int(parts[5]) if parts[5].isdigit() else max(0, end - cur)
            info[int(parts[2])] = {"current": cur, "end": end, "lag": lag}
    return info


def verify_and_publish_evolved_schema(*, kafka_bootstrap: str, sr_url: str, schema_path: Path, event_time: datetime) -> dict[str, Any]:
    base_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    sr_client = SchemaRegistryClient({"url": sr_url})
    subject = "financial.transactions-value"

    compatible = json.loads(json.dumps(base_schema))
    compatible["fields"].append({"name": "merchant_category", "type": ["null", "string"], "default": None})
    compatible_str = json.dumps(compatible)
    assert sr_client.test_compatibility(subject, Schema(compatible_str, "AVRO"), version="latest")

    incompatible = json.loads(json.dumps(base_schema))
    for field in incompatible["fields"]:
        if field["name"] == "amount":
            field["type"] = "double"
    rejected = False
    try:
        ensure_schema_registry_compatibility(
            schema_registry_client=sr_client,
            subject=subject,
            compatibility="BACKWARD_TRANSITIVE",
            schema_str=json.dumps(incompatible),
        )
    except ValueError:
        rejected = True
    assert rejected, "Expected breaking decimal->double change to be rejected"

    evolved = {
        **_tx("tx-evolved-1", "acct_000000000012", "77.77", "EUR", event_time, "dev_000000000012", "Munich, DE"),
        "amount": Decimal("77.77"),
        "merchant_category": "ecommerce",
    }
    producer = Producer({"bootstrap.servers": kafka_bootstrap, "enable.idempotence": True, "acks": "all"})
    delivered: list[tuple[int, int]] = []
    producer.produce(
        "financial.transactions",
        key=StringSerializer("utf_8")(evolved["transaction_id"], SerializationContext("financial.transactions", MessageField.KEY)),
        value=AvroSerializer(sr_client, compatible_str, conf={"auto.register.schemas": True})(
            evolved, SerializationContext("financial.transactions", MessageField.VALUE)
        ),
        on_delivery=lambda err, msg: (assert_delivery(err), delivered.append((msg.partition(), msg.offset()))),
    )
    assert producer.flush(15.0) == 0 and len(delivered) == 1
    del producer

    latest = http_json(f"{sr_url}/subjects/{subject}/versions/latest")
    assert int(latest["version"]) >= 2, latest
    return {
        "compatible_accepted": True,
        "incompatible_rejected": True,
        "registered_version": int(latest["version"]),
        "registered_schema_id": int(latest["id"]),
        "published_partition": delivered[0][0],
        "published_offset": delivered[0][1],
    }


def query_gold_state(trino: TrinoClient) -> tuple[list[list[Any]], list[list[Any]]]:
    alerts = trino.execute(
        "SELECT transaction_id, CAST(amount AS VARCHAR), currency, is_simulator_flagged, "
        "fraud_rule_matched, fraud_rule_reason, alert_source "
        "FROM iceberg.gold.gold_fraud_alerts ORDER BY transaction_id"
    ).rows
    metrics = trino.execute(
        "SELECT hourly_metric_key, currency, transaction_count, CAST(total_transaction_amount AS VARCHAR), "
        "CAST(avg_transaction_amount AS VARCHAR), flagged_transaction_count, CAST(flagged_transaction_rate AS VARCHAR) "
        "FROM iceberg.gold.gold_hourly_transaction_metrics ORDER BY hourly_metric_key"
    ).rows
    return alerts, metrics


def table_snapshots_summary(trino: TrinoClient) -> dict[str, int]:
    return {
        tbl: int(trino.execute(f"SELECT count(*) FROM {tbl}").rows[0][0])
        for tbl in (
            "iceberg.bronze.transactions",
            "iceberg.bronze.transactions_rejected",
            "iceberg.silver.transactions",
            "iceberg.gold.gold_fraud_alerts",
            "iceberg.gold.gold_hourly_transaction_metrics",
        )
    }


def collect_diagnostics(compose_base: list[str], work_dir: Path, env: dict[str, str], flink_url: str) -> None:
    print("\n================ FAILURE DIAGNOSTICS ================", file=sys.stderr)
    print(run_cmd([*compose_base, "ps", "-a"], cwd=work_dir, env=env, check=False).stdout, file=sys.stderr)
    try:
        jobs = http_json(f"{flink_url}/jobs/overview")
        print(f"Flink /jobs/overview: {json.dumps(jobs)}", file=sys.stderr)
        for item in jobs.get("jobs") or []:
            jid = item.get("jid")
            if jid:
                excs = json.dumps(http_json(f"{flink_url}/jobs/{jid}/exceptions"))[:2000]
                print(f"Flink exceptions ({jid}): {excs}", file=sys.stderr)
    except Exception as exc:
        print(f"Flink diagnostics unavailable: {exc}", file=sys.stderr)
    for svc in ("kafka", "schema-registry", "flink-jobmanager", "flink-taskmanager", "iceberg-rest", "trino"):
        txt = run_cmd([*compose_base, "logs", "--tail", "35", svc], cwd=work_dir, env=env, check=False).stdout[-2000:]
        for k in ("AWS_SECRET_ACCESS_KEY", "PII_HMAC_KEY", "ICEBERG_CATALOG_DB_PASSWORD"):
            if env.get(k):
                txt = txt.replace(env[k], "<REDACTED>")
        print(f"\n--- logs: {svc} ---\n{txt}", file=sys.stderr)


def run_smoke_test(*, clean_checkout: bool, no_cache: bool, keep_on_failure: bool) -> dict[str, Any]:
    run_id = secrets.token_hex(4)
    project_name = f"fintech-smoke-{run_id}"
    temp_root = Path(tempfile.mkdtemp(prefix=f"fintech-smoke-{run_id}-"))
    ports = {
        k: str(allocate_free_port())
        for k in (
            "KAFKA_HOST_PORT",
            "SCHEMA_REGISTRY_HOST_PORT",
            "FLINK_UI_HOST_PORT",
            "MINIO_API_HOST_PORT",
            "MINIO_CONSOLE_HOST_PORT",
            "ICEBERG_REST_HOST_PORT",
            "TRINO_HOST_PORT",
        )
    }
    ephemeral_hmac_key = secrets.token_hex(32)
    env = {
        **os.environ,
        **ports,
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
        "DBT_SILVER_MIN_ROWS": "12",
        "DBT_SILVER_POLL_INTERVAL_SECONDS": "3",
        "FLINK_IMAGE": f"fintech-smoke-flink:{run_id}",
        "ICEBERG_REST_IMAGE": f"fintech-smoke-iceberg-rest:{run_id}",
        "DBT_RUNNER_IMAGE": f"fintech-smoke-dbt:{run_id}",
    }

    work_dir = prepare_clean_checkout(REPO_ROOT, temp_root / "repo") if clean_checkout else REPO_ROOT
    compose_base = ["docker", "compose", "-p", project_name, "-f", str(work_dir / "docker" / "docker-compose.yml")]
    kafka_bootstrap = f"localhost:{ports['KAFKA_HOST_PORT']}"
    sr_url = f"http://localhost:{ports['SCHEMA_REGISTRY_HOST_PORT']}"
    flink_url = f"http://localhost:{ports['FLINK_UI_HOST_PORT']}"
    iceberg_rest_url = f"http://localhost:{ports['ICEBERG_REST_HOST_PORT']}"
    trino_url = f"http://localhost:{ports['TRINO_HOST_PORT']}/v1/statement"
    trino = TrinoClient(TrinoConfig(statement_url=trino_url, source="fintech-smoke-test", query_timeout_seconds=60.0))
    sim_env = {**env, "KAFKA_BOOTSTRAP_SERVERS": kafka_bootstrap, "SCHEMA_REGISTRY_URL": sr_url}

    failed = False
    try:
        print(f"[smoke] Project={project_name} clean_checkout={clean_checkout}", flush=True)
        # 1. Build, start, and verify readiness
        run_cmd([*compose_base, "--profile", "dbt", "build", *(["--no-cache"] if no_cache else [])], cwd=work_dir, env=env, timeout=900.0)
        run_cmd([*compose_base, "up", "-d"], cwd=work_dir, env=env, timeout=300.0)

        wait_for("Schema Registry", lambda: isinstance(http_json(f"{sr_url}/subjects"), list), timeout=120.0)
        wait_for("Iceberg REST", lambda: "defaults" in http_json(f"{iceberg_rest_url}/v1/config"), timeout=120.0)
        wait_for("Flink slots", lambda: (ov := http_json(f"{flink_url}/overview")) and int(ov.get("slots-available", 0)) >= 2, timeout=120.0)
        wait_for("Trino catalog", lambda: trino.execute("SHOW SCHEMAS FROM iceberg").state == "FINISHED", timeout=120.0)

        topic_desc = run_cmd([*compose_base, "exec", "-T", "kafka", "kafka-topics", "--bootstrap-server", "kafka:29092", "--describe", "--topic", "financial.transactions"], cwd=work_dir, env=env).stdout
        assert "PartitionCount: 3" in topic_desc

        # 2. Initialize Bronze (day(event_time) hidden partitioning) + idempotent PyFlink submit + Silver metadata
        run_cmd([sys.executable, str(work_dir / "storage" / "iceberg_init.py")], cwd=work_dir, env={**env, "TRINO_STATEMENT_URL": trino_url}, timeout=120.0)
        sub1 = json.loads(run_cmd([*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"], cwd=work_dir, env=env, timeout=180.0).stdout.strip().splitlines()[-1])
        assert sub1["submitted"] is True and sub1["state"] == "RUNNING"
        job1_id = sub1["jid"]
        sub2 = json.loads(run_cmd([*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"], cwd=work_dir, env=env, timeout=60.0).stdout.strip().splitlines()[-1])
        assert sub2["submitted"] is False

        bronze_meta = http_json(f"{iceberg_rest_url}/v1/namespaces/bronze/tables/transactions")["metadata"]
        bronze_spec = next(p for p in bronze_meta["partition-specs"] if p["spec-id"] == bronze_meta["default-spec-id"])
        assert len(bronze_spec["fields"]) == 1 and bronze_spec["fields"][0]["transform"] == "day", bronze_spec
        silver_meta = http_json(f"{iceberg_rest_url}/v1/namespaces/silver/tables/transactions")["metadata"]
        silver_schema = next(s for s in silver_meta["schemas"] if s["schema-id"] == silver_meta["current-schema-id"])
        silver_cols = {f["name"] for f in silver_schema["fields"]}
        tx_fid = next(f["id"] for f in silver_schema["fields"] if f["name"] == "transaction_id")
        silver_spec = next(p for p in silver_meta["partition-specs"] if p["spec-id"] == silver_meta["default-spec-id"])
        assert silver_meta["format-version"] == 2 and silver_schema.get("identifier-field-ids") == [tx_fid]
        assert silver_meta["properties"].get("write.upsert.enabled") == "true" and silver_spec["fields"] == []
        assert not ({"year", "month", "day", "hour"} & silver_cols)

        # 3. Produce Batch 1 (16 events -> Bronze=16, Rejected=4, Silver=9)
        batch1, crash_batch, batch2, t0 = build_batches(datetime.now(UTC))
        b1_summary = publish_fixture(batch1, work_dir=work_dir, temp_root=temp_root, name="batch1", sim_env=sim_env)

        def _batch_ready(jid: str, b_exp: int, r_exp: int, s_exp: int, *, min_cp_id: int = 0, need_restored: bool = False):
            if http_json(f"{flink_url}/jobs/{jid}").get("state") != "RUNNING":
                return None
            cp = http_json(f"{flink_url}/jobs/{jid}/checkpoints").get("latest") or {}
            completed, restored = cp.get("completed"), cp.get("restored")
            if not completed or not completed.get("external_path") or int(completed["id"]) <= min_cp_id:
                return None
            if need_restored and not restored:
                return None
            counts = (
                int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions").rows[0][0]),
                int(trino.execute("SELECT count(*) FROM iceberg.bronze.transactions_rejected").rows[0][0]),
                int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions").rows[0][0]),
            )
            if counts == (b_exp, r_exp, s_exp):
                return {"completed": completed, "restored": restored, "counts": counts}
            return None

        b1_state = wait_for("Batch 1 checkpoint + Iceberg commit", lambda: _batch_ready(job1_id, 16, 4, 9), timeout=180.0, interval=2.0)
        cp_before_crash = b1_state["completed"]
        offsets_before_crash = wait_for(
            "Batch 1 Kafka offsets committed (16)",
            lambda: (g := describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg")) and sum(v["current"] for v in g.values()) == 16 and g,
            timeout=30.0,
            interval=1.0,
        )
        assert_no_bronze_duplicate_offsets(trino, 16)

        # 4. UNEXPECTED TASKMANAGER SIGKILL RECOVERY (3 uncommitted events in flight)
        crash_summary = publish_fixture(crash_batch, work_dir=work_dir, temp_root=temp_root, name="crash_batch", sim_env=sim_env)
        cp_at_kill = (http_json(f"{flink_url}/jobs/{job1_id}/checkpoints").get("latest") or {}).get("completed")
        assert cp_at_kill and cp_at_kill["id"] == cp_before_crash["id"], f"Checkpoint advanced before kill: {cp_at_kill}"
        run_cmd([*compose_base, "kill", "-s", "SIGKILL", "flink-taskmanager"], cwd=work_dir, env=env)
        run_cmd([*compose_base, "start", "flink-taskmanager"], cwd=work_dir, env=env)

        crash_state = wait_for(
            "TaskManager auto-recovery + crash_batch commit",
            lambda: _batch_ready(job1_id, 19, 4, 10, min_cp_id=int(cp_before_crash["id"]), need_restored=True),
            timeout=180.0,
            interval=3.0,
        )
        assert crash_state["restored"]["external_path"] == cp_before_crash["external_path"]
        assert_no_bronze_duplicate_offsets(trino, 19)
        offsets_after_crash = wait_for(
            "Post-crash Kafka offsets committed (19)",
            lambda: (g := describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg")) and sum(v["current"] for v in g.values()) == 19 and g,
            timeout=30.0,
            interval=1.0,
        )
        tx_crash_row = trino.execute("SELECT CAST(amount AS VARCHAR), location, CAST(event_time AS VARCHAR) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-crash-1'").rows[0]
        assert tx_crash_row[0] == "420.00" and tx_crash_row[2].endswith(".444555"), tx_crash_row
        print(f"[smoke] TaskManager SIGKILL auto-recovery verified (jid={job1_id}, restored={crash_state['restored']['external_path']}).", flush=True)

        # Verify zero HMAC secret exposure in Flink REST & logs
        for ep in (f"/jobs/{job1_id}", f"/jobs/{job1_id}/plan", f"/jobs/{job1_id}/config"):
            assert ephemeral_hmac_key not in json.dumps(http_json(f"{flink_url}{ep}"))
        for svc in ("flink-jobmanager", "flink-taskmanager"):
            assert ephemeral_hmac_key not in run_cmd([*compose_base, "logs", svc], cwd=work_dir, env=env).stdout

        # 5. PLANNED CANCEL + EXPLICIT --restore-path CHECKPOINT RESTORATION
        chk_before_cancel = crash_state["completed"]["external_path"]
        http_json(f"{flink_url}/jobs/{job1_id}?mode=cancel", method="PATCH")
        wait_for("job1 CANCELED", lambda: http_json(f"{flink_url}/jobs/{job1_id}").get("state") == "CANCELED", timeout=60.0)
        b2_summary = publish_fixture(batch2, work_dir=work_dir, temp_root=temp_root, name="batch2", sim_env=sim_env)
        job2_id = json.loads(
            run_cmd([*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py", "--restore-path", chk_before_cancel], cwd=work_dir, env=env, timeout=180.0)
            .stdout.strip()
            .splitlines()[-1]
        )["jid"]
        b2_state = wait_for("Planned checkpoint restore + Batch 2 commit", lambda: _batch_ready(job2_id, 22, 4, 11, need_restored=True), timeout=180.0, interval=3.0)
        assert b2_state["restored"]["external_path"] == chk_before_cancel
        assert_no_bronze_duplicate_offsets(trino, 22)

        # 6. LIVE COMPATIBLE AVRO V2 SCHEMA EVOLUTION
        schema_evo = verify_and_publish_evolved_schema(
            kafka_bootstrap=kafka_bootstrap,
            sr_url=sr_url,
            schema_path=work_dir / "simulator" / "schemas" / "transaction.avsc",
            event_time=t0.replace(second=45, microsecond=654987),
        )
        wait_for("Evolved v2 record in Bronze & Silver", lambda: _batch_ready(job2_id, 23, 4, 12), timeout=120.0, interval=3.0)
        assert_no_bronze_duplicate_offsets(trino, 23)
        evo_bronze = trino.execute("SELECT CAST(amount AS VARCHAR), currency, CAST(event_time AS VARCHAR), kafka_partition, kafka_offset FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-evolved-1'").rows[0]
        evo_silver = trino.execute("SELECT account_id, device_id, CAST(amount AS VARCHAR), currency, CAST(event_time AS VARCHAR) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-evolved-1'").rows[0]
        assert evo_bronze[:2] == ["77.77", "EUR"] and evo_bronze[2].endswith(".654987") and evo_bronze[3:] == [schema_evo["published_partition"], schema_evo["published_offset"]]
        assert evo_silver[0] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000012")
        assert evo_silver[1] == expected_hmac("DEV-HMAC-", ephemeral_hmac_key, "dev_000000000012")

        # Verify Bronze conflict history, Rejected reasons, Silver precision & HMAC
        tx3_amounts = sorted(r[0] for r in trino.execute("SELECT CAST(amount AS VARCHAR) FROM iceberg.bronze.transactions WHERE transaction_id = 'tx-valid-3'").rows)
        assert tx3_amounts == ["1500.00", "6666.66", "7777.77", "9999.99"], tx3_amounts
        rej = trino.execute("SELECT transaction_id, reject_reason FROM iceberg.bronze.transactions_rejected ORDER BY reject_reason").rows
        assert rej == [["", "EMPTY_TRANSACTION_ID"], ["tx-inv-amt", "INVALID_AMOUNT"], ["tx-inv-ts", "INVALID_EVENT_TIME_EPOCH_US"], ["tx-inv-ccy", "UNSUPPORTED_CURRENCY"]], rej
        silver_map = {r[0]: r for r in trino.execute("SELECT transaction_id, account_id, CAST(amount AS VARCHAR), currency, location, is_flagged_suspicious, CAST(event_time AS VARCHAR) FROM iceberg.silver.transactions").rows}
        assert silver_map["tx-valid-1"][6].endswith(".123456") and silver_map["tx-valid-2"][6].endswith(".654321") and silver_map["tx-post-1"][6].endswith(".789012")
        assert (silver_map["tx-valid-3"][2], silver_map["tx-valid-3"][4], bool(silver_map["tx-valid-3"][5])) == ("1500.00", "Tokyo, JP", True)
        assert silver_map["tx-valid-1"][1] == expected_hmac("ACC-HMAC-", ephemeral_hmac_key, "acct_000000000001")

        # 7. GOLD PHASE 3 VERIFICATION: currency rules, UTC hourly metrics, 10d historical backfill, idempotent rerun
        dbt_run1 = run_cmd([*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"], cwd=work_dir, env=env, timeout=300.0)
        assert "MissingArgumentsPropertyInGenericTestDeprecation" not in (dbt_run1.stdout + dbt_run1.stderr)
        gold_alerts_1, gold_metrics_1 = query_gold_state(trino)

        expected_alerts_1 = [
            ["tx-high-1", "12500.75", "USD", False, True, "HIGH_AMOUNT_HIGH_RISK_LOCATION", "RULE_ONLY"],
            ["tx-jpy-alert", "1600000.00", "JPY", True, True, "HIGH_AMOUNT", "RULE_AND_SIMULATOR"],
            ["tx-thb-alert", "200000.00", "THB", False, True, "ELEVATED_AMOUNT_HIGH_RISK_LOCATION", "RULE_ONLY"],
            ["tx-valid-3", "1500.00", "USD", True, False, "NONE", "SIMULATOR_ONLY"],
        ]
        assert gold_alerts_1 == expected_alerts_1, gold_alerts_1

        fmt_key = lambda dt, ccy: f"{dt.strftime('%Y-%m-%dT%H:00:00Z')}|{ccy}"
        expected_metrics_1 = sorted(
            [
                [fmt_key(t0 - timedelta(days=10), "JPY"), "JPY", 1, "15000.00", "15000.00", 0, "0.000000"],
                [fmt_key(t0 - timedelta(hours=2), "EUR"), "EUR", 1, "400.25", "400.25", 0, "0.000000"],
                [fmt_key(t0 - timedelta(hours=1), "THB"), "THB", 2, "206000.00", "103000.00", 0, "0.000000"],
                [fmt_key(t0, "EUR"), "EUR", 1, "77.77", "77.77", 0, "0.000000"],
                [fmt_key(t0, "JPY"), "JPY", 1, "1600000.00", "1600000.00", 1, "1.000000"],
                [fmt_key(t0, "USD"), "USD", 6, "15071.25", "2511.88", 1, "0.166667"],
            ],
            key=lambda row: row[0],
        )
        assert gold_metrics_1 == expected_metrics_1, f"Expected {expected_metrics_1}, got {gold_metrics_1}"

        # Idempotent Gold rerun against unchanged Silver
        run_cmd([*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"], cwd=work_dir, env=env, timeout=300.0)
        assert query_gold_state(trino) == (gold_alerts_1, gold_metrics_1)
        print("[smoke] Gold currency rules, 10d historical backfill, UTC hourly metrics & idempotent rerun verified.", flush=True)

        # 8. MALFORMED AVRO POISON-PILL RECOVERY
        wait_for("Consumer group at 23 before poison pill", lambda: sum(v["current"] for v in describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg").values()) == 23, timeout=60.0)
        raw_p = Producer({"bootstrap.servers": kafka_bootstrap})
        poison_meta: list[tuple[int, int]] = []
        raw_p.produce("financial.transactions", key=b"poison-avro", value=b"\xff\x00not-valid-confluent-avro", on_delivery=lambda err, msg: (assert_delivery(err), poison_meta.append((msg.partition(), msg.offset()))))
        assert raw_p.flush(15.0) == 0 and len(poison_meta) == 1
        p_part, p_off = poison_meta[0]

        followup = {**_tx("tx-after-poison", "acct_000000000013", "88.88", "USD", t0.replace(second=50, microsecond=333444), "dev_000000000013", "Denver, US"), "amount": Decimal("88.88")}
        sr_client = SchemaRegistryClient({"url": sr_url})
        f_ser = AvroSerializer(sr_client, (work_dir / "simulator" / "schemas" / "transaction.avsc").read_text(encoding="utf-8"), conf={"auto.register.schemas": False})
        f_meta: list[tuple[int, int]] = []
        raw_p.produce(
            "financial.transactions",
            partition=p_part,
            key=StringSerializer("utf_8")(followup["transaction_id"], SerializationContext("financial.transactions", MessageField.KEY)),
            value=f_ser(followup, SerializationContext("financial.transactions", MessageField.VALUE)),
            on_delivery=lambda err, msg: (assert_delivery(err), f_meta.append((msg.partition(), msg.offset()))),
        )
        assert raw_p.flush(15.0) == 0 and f_meta == [(p_part, p_off + 1)]
        del raw_p

        avro_err = wait_for(
            "Flink explicit FAILED on malformed Avro",
            lambda: str(http_json(f"{flink_url}/jobs/{job2_id}/exceptions").get("root-exception") or "FAILED") if http_json(f"{flink_url}/jobs/{job2_id}").get("state") == "FAILED" else None,
            timeout=90.0,
        )
        assert any(tok in avro_err.lower() for tok in ("avro", "magic", "deserializ", "schema")), avro_err
        grp_fail = describe_consumer_group(compose_base, work_dir, env, "flink-kafka-to-iceberg")
        assert grp_fail[p_part]["current"] == p_off and grp_fail[p_part]["lag"] == 2, grp_fail

        quarantine = run_cmd(
            [*compose_base, "exec", "-T", "kafka", "kafka-console-consumer", "--bootstrap-server", "kafka:29092", "--topic", "financial.transactions", "--partition", str(p_part), "--offset", str(p_off), "--max-messages", "1", "--formatter-property", "print.key=true", "--formatter-property", "print.offset=true", "--timeout-ms", "15000"],
            cwd=work_dir,
            env=env,
        )
        assert f"offset:{p_off}" in quarantine.stdout.lower() and "poison-avro" in quarantine.stdout, quarantine.stdout

        run_cmd(
            [*compose_base, "exec", "-T", "kafka", "kafka-consumer-groups", "--bootstrap-server", "kafka:29092", "--group", "flink-kafka-to-iceberg", "--topic", f"financial.transactions:{p_part}", "--reset-offsets", "--to-offset", str(p_off + 1), "--execute"],
            cwd=work_dir,
            env=env,
        )
        job3_id = json.loads(run_cmd([*compose_base, "exec", "-T", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"], cwd=work_dir, env=env, timeout=180.0).stdout.strip().splitlines()[-1])["jid"]
        wait_for("tx-after-poison committed", lambda: _batch_ready(job3_id, 24, 4, 13), timeout=120.0, interval=3.0)
        assert_no_bronze_duplicate_offsets(trino, 24)
        print(f"[smoke] Poison-pill recovery verified: quarantined ({p_part}, {p_off}), reset to {p_off + 1}.", flush=True)

        # 9. TTL=2s EQUALITY-DELETE UPSERTS + MUTABLE-SILVER GOLD STALE-RECORD VERIFICATION
        http_json(f"{flink_url}/jobs/{job3_id}?mode=cancel", method="PATCH")
        wait_for("job3 CANCELED", lambda: http_json(f"{flink_url}/jobs/{job3_id}").get("state") == "CANCELED", timeout=60.0)
        ttl_sub = json.loads(
            run_cmd(
                [*compose_base, "exec", "-T", "-e", "FLINK_CHECKPOINT_INTERVAL_MS=10000", "-e", "FLINK_TABLE_STATE_TTL=2 s", "-e", "FLINK_CONSUMER_GROUP_ID=flink-ttl-upsert-verify", "-e", "FLINK_STARTUP_MODE=latest-offset", "-e", "FLINK_JOB_NAME=fintech-kafka-to-iceberg-ttl", "flink-jobmanager", "python3", "/opt/flink/jobs/submit_job.py"],
                cwd=work_dir,
                env=env,
                timeout=180.0,
            ).stdout.strip().splitlines()[-1]
        )
        assert ttl_sub["state"] == "RUNNING"

        publish_fixture([{**batch1[0], "amount": "555.55", "location": "Singapore, SG"}], work_dir=work_dir, temp_root=temp_root, name="ttl_mut_1", sim_env=sim_env)
        wait_for("TTL upsert 1", lambda: trino.execute("SELECT CAST(amount AS VARCHAR) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows == [["555.55"]], timeout=90.0)
        time.sleep(3.5)
        # Second post-TTL mutation:
        # - tx-valid-1: amount -> 888.88, flagged -> True (newly eligible in gold_fraud_alerts)
        # - tx-high-1:  12500.75 USD New York h_cur -> 50.00 EUR Berlin (t0 - 3h) (tests amount, currency, hour, and fraud drop!)
        publish_fixture(
            [
                {**batch1[0], "amount": "888.88", "location": "Paris, FR", "is_flagged_suspicious": True},
                _tx("tx-high-1", "acct_000000000004", "50.00", "EUR", t0 - timedelta(hours=3), "dev_000000000004", "Berlin, DE", flagged=False),
            ],
            work_dir=work_dir,
            temp_root=temp_root,
            name="ttl_mut_2",
            sim_env=sim_env,
        )
        wait_for(
            "TTL mutations committed to Silver",
            lambda: (
                trino.execute("SELECT CAST(amount AS VARCHAR), is_flagged_suspicious FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows == [["888.88", True]]
                and trino.execute("SELECT CAST(amount AS VARCHAR), currency FROM iceberg.silver.transactions WHERE transaction_id = 'tx-high-1'").rows == [["50.00", "EUR"]]
            ),
            timeout=90.0,
        )
        eq_del_before_maint = int(trino.execute('SELECT count(*) FROM "iceberg"."silver"."transactions$files" WHERE content = 2').rows[0][0])
        assert eq_del_before_maint >= 1 and int(trino.execute("SELECT count(*) FROM iceberg.silver.transactions WHERE transaction_id = 'tx-valid-1'").rows[0][0]) == 1

        dbt_after_mut = run_cmd([*compose_base, "--profile", "dbt", "run", "--rm", "dbt-runner"], cwd=work_dir, env=env, timeout=300.0)
        gold_alerts_2, gold_metrics_2 = query_gold_state(trino)
        expected_alerts_2 = [
            ["tx-jpy-alert", "1600000.00", "JPY", True, True, "HIGH_AMOUNT", "RULE_AND_SIMULATOR"],
            ["tx-thb-alert", "200000.00", "THB", False, True, "ELEVATED_AMOUNT_HIGH_RISK_LOCATION", "RULE_ONLY"],
            ["tx-valid-1", "888.88", "USD", True, False, "NONE", "SIMULATOR_ONLY"],
            ["tx-valid-3", "1500.00", "USD", True, False, "NONE", "SIMULATOR_ONLY"],
        ]
        assert gold_alerts_2 == expected_alerts_2, gold_alerts_2  # tx-high-1 stale alert REMOVED, tx-valid-1 ADDED!
        expected_metrics_2 = sorted(
            [
                [fmt_key(t0 - timedelta(days=10), "JPY"), "JPY", 1, "15000.00", "15000.00", 0, "0.000000"],
                [fmt_key(t0 - timedelta(hours=3), "EUR"), "EUR", 1, "50.00", "50.00", 0, "0.000000"],
                [fmt_key(t0 - timedelta(hours=2), "EUR"), "EUR", 1, "400.25", "400.25", 0, "0.000000"],
                [fmt_key(t0 - timedelta(hours=1), "THB"), "THB", 2, "206000.00", "103000.00", 0, "0.000000"],
                [fmt_key(t0, "EUR"), "EUR", 1, "77.77", "77.77", 0, "0.000000"],
                [fmt_key(t0, "JPY"), "JPY", 1, "1600000.00", "1600000.00", 1, "1.000000"],
                [fmt_key(t0, "USD"), "USD", 6, "3448.26", "574.71", 2, "0.333333"],
            ],
            key=lambda row: row[0],
        )
        assert gold_metrics_2 == expected_metrics_2, f"Expected {expected_metrics_2}, got {gold_metrics_2}"
        print("[smoke] Mutable-Silver Gold stale-alert removal & currency/hour metric updates verified.", flush=True)

        # 10. LIVE ICEBERG MAINTENANCE (compaction + equality deletes + snapshot expiry + isolated orphan cleanup)
        http_json(f"{flink_url}/jobs/{ttl_sub['jid']}?mode=cancel", method="PATCH")
        wait_for("ttl job CANCELED", lambda: http_json(f"{flink_url}/jobs/{ttl_sub['jid']}").get("state") == "CANCELED", timeout=60.0)

        counts_before_maint = table_snapshots_summary(trino)
        chk_files_before = run_cmd([*compose_base, "exec", "-T", "minio", "ls", "-R", "/data/flink-checkpoints"], cwd=work_dir, env=env).stdout
        assert "_metadata" in chk_files_before

        run_cmd(
            [*compose_base, "--profile", "maintenance", "run", "--rm", "-e", "ICEBERG_MAINTENANCE_ENABLE_ORPHAN_CLEANUP=true", "iceberg-maintenance"],
            cwd=work_dir,
            env=env,
            timeout=300.0,
        )
        assert table_snapshots_summary(trino) == counts_before_maint
        assert query_gold_state(trino) == (gold_alerts_2, gold_metrics_2)
        eq_del_after_maint = int(trino.execute('SELECT count(*) FROM "iceberg"."silver"."transactions$files" WHERE content = 2').rows[0][0])
        chk_files_after = run_cmd([*compose_base, "exec", "-T", "minio", "ls", "-R", "/data/flink-checkpoints"], cwd=work_dir, env=env).stdout
        assert chk_files_after == chk_files_before, "Maintenance modified flink-checkpoints bucket!"
        print(f"[smoke] Live Iceberg maintenance verified (eq deletes before={eq_del_before_maint}, after={eq_del_after_maint}, checkpoints untouched).", flush=True)

        report = {
            "project_name": project_name,
            "producer_summaries": {"batch1": b1_summary, "crash_batch": crash_summary, "batch2": b2_summary},
            "iceberg_layout": {
                "bronze_partition_transforms": [f["transform"] for f in bronze_spec["fields"]],
                "silver_partition_fields": silver_spec["fields"],
                "silver_manual_time_cols": sorted({"year", "month", "day", "hour"} & silver_cols),
            },
            "unexpected_crash_recovery": {
                "job_id": job1_id,
                "checkpoint_before_kill": cp_before_crash["external_path"],
                "restored_checkpoint": crash_state["restored"]["external_path"],
                "post_recovery_checkpoint": crash_state["completed"]["external_path"],
                "offsets_before_crash": offsets_before_crash,
                "offsets_after_crash": offsets_after_crash,
                "bronze_duplicate_offsets": 0,
                "tx_crash_1_silver": tx_crash_row,
            },
            "planned_checkpoint_recovery": {"restored_from": chk_before_cancel, "job2_id": job2_id, "counts": b2_state["counts"]},
            "schema_evolution": {**schema_evo, "bronze_record": evo_bronze, "silver_amount_currency_time": evo_silver[2:]},
            "malformed_avro_recovery": {
                "failed_job_id": job2_id,
                "error_line": avro_err.splitlines()[0],
                "poison_partition": p_part,
                "poison_offset": p_off,
                "quarantined_record": quarantine.stdout.strip(),
                "recovered_job_id": job3_id,
                "bronze_duplicate_offsets": 0,
            },
            "gold_initial": {"alerts": gold_alerts_1, "metrics": gold_metrics_1},
            "gold_after_silver_mutations": {"alerts": gold_alerts_2, "metrics": gold_metrics_2},
            "iceberg_maintenance": {
                "counts_preserved": counts_before_maint,
                "silver_equality_deletes_before": eq_del_before_maint,
                "silver_equality_deletes_after": eq_del_after_maint,
                "checkpoints_preserved": chk_files_after == chk_files_before,
            },
            "dbt_final_tail": dbt_after_mut.stdout.strip().splitlines()[-4:],
        }
        print("\n[smoke] ALL PHASE 1 + PHASE 2 + PHASE 3 ACCEPTANCE SCENARIOS PASSED!", flush=True)
        print(json.dumps(report, indent=2), flush=True)
        return report
    except Exception:
        failed = True
        collect_diagnostics(compose_base, work_dir, env, flink_url)
        raise
    finally:
        if not (failed and keep_on_failure):
            print(f"[smoke] Cleaning up disposable project {project_name}...", flush=True)
            run_cmd([*compose_base, "--profile", "dbt", "--profile", "maintenance", "down", "-v", "--remove-orphans"], cwd=work_dir, env=env, check=False, timeout=180.0)
            for img in (env["FLINK_IMAGE"], env["ICEBERG_REST_IMAGE"], env["DBT_RUNNER_IMAGE"]):
                run_cmd(["docker", "rmi", "-f", img], cwd=REPO_ROOT, env=env, check=False, timeout=60.0)
            shutil.rmtree(temp_root, ignore_errors=True)
        else:
            print(f"[smoke] Leaving {project_name} running (--keep-on-failure).", file=sys.stderr)


def assert_delivery(err: Any) -> None:
    if err is not None:
        raise AssertionError(f"Kafka delivery failed: {err}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run isolated end-to-end FinTech lakehouse acceptance suite")
    parser.add_argument("--clean-checkout", action="store_true", help="Run from a clean Git-tracked snapshot.")
    parser.add_argument("--no-cache", action="store_true", help="Disable Docker build cache.")
    parser.add_argument("--keep-on-failure", action="store_true", help="Keep containers running on failure.")
    args = parser.parse_args()
    try:
        run_smoke_test(clean_checkout=args.clean_checkout, no_cache=args.no_cache, keep_on_failure=args.keep_on_failure)
        return 0
    except Exception as exc:
        print(f"[smoke] FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
