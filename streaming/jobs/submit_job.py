"""Idempotent submission and checkpoint-restore helper for kafka_to_iceberg.py.

Prevents duplicate submissions by inspecting ``/jobs/overview``, supports
explicit checkpoint/savepoint restoration via ``--restore-path`` (or
``FLINK_RESTORE_PATH``), and verifies the submitted job reaches ``RUNNING``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).parent.resolve()))

from config import JobConfig

LOGGER = logging.getLogger("fintech.flink-submit")
ACTIVE_JOB_STATES = {"CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "RECONCILING"}
TERMINAL_FAILURE_STATES = {"FAILED", "FAILING", "CANCELED", "CANCELLING"}
JOB_ID_PATTERN = re.compile(r"JobID\s+([0-9a-fA-F]{32})")


class FlinkSubmissionError(RuntimeError):
    """Raised when Flink job submission or startup verification fails."""


def fetch_json(url: str, *, timeout: float = 10.0) -> dict[str, Any]:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace").strip()
        raise FlinkSubmissionError(f"Flink REST HTTP {exc.code} at {url}: {body}") from exc
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        raise FlinkSubmissionError(f"Unable to query Flink REST API at {url}: {exc}") from exc


def find_active_job(
    rest_url: str,
    job_name: str,
    *,
    get_json: Callable[[str], dict[str, Any]] = fetch_json,
) -> dict[str, Any] | None:
    payload = get_json(f"{rest_url.rstrip('/')}/jobs/overview")
    for job in payload.get("jobs") or []:
        if job.get("name") == job_name and str(job.get("state", "")).upper() in ACTIVE_JOB_STATES:
            return job
    return None


def wait_for_available_slots(
    rest_url: str,
    required_slots: int,
    *,
    timeout_seconds: float = 60.0,
    poll_interval_seconds: float = 2.0,
    get_json: Callable[[str], dict[str, Any]] = fetch_json,
) -> dict[str, Any]:
    deadline = time.monotonic() + max(0.1, timeout_seconds)
    last_error = "no response yet"

    while True:
        try:
            overview = get_json(f"{rest_url.rstrip('/')}/overview")
            if int(overview.get("taskmanagers", 0)) >= 1 and int(overview.get("slots-available", 0)) >= required_slots:
                return overview
            last_error = (
                f"taskmanagers={overview.get('taskmanagers', 0)}, "
                f"slots-available={overview.get('slots-available', 0)}, required={required_slots}"
            )
        except FlinkSubmissionError as exc:
            last_error = str(exc)

        if time.monotonic() >= deadline:
            raise FlinkSubmissionError(
                f"Flink cluster did not provide {required_slots} free slot(s) within "
                f"{timeout_seconds:.0f}s ({last_error})"
            )
        time.sleep(poll_interval_seconds)


def verify_job_running(
    rest_url: str,
    *,
    job_id: str | None,
    job_name: str,
    timeout_seconds: float = 30.0,
    poll_interval_seconds: float = 1.5,
    get_json: Callable[[str], dict[str, Any]] = fetch_json,
) -> dict[str, Any]:
    base = rest_url.rstrip("/")
    deadline = time.monotonic() + max(0.1, timeout_seconds)
    last_state = "UNKNOWN"

    while True:
        job_info: dict[str, Any] | None = None
        if job_id:
            job_info = get_json(f"{base}/jobs/{job_id}")
        else:
            overview = get_json(f"{base}/jobs/overview")
            matching = [j for j in (overview.get("jobs") or []) if j.get("name") == job_name]
            if matching:
                matching.sort(key=lambda j: int(j.get("start-time", 0)), reverse=True)
                job_info = matching[0]
                job_id = job_info.get("jid")

        if job_info:
            state = str(job_info.get("state", "")).upper()
            last_state = state
            if state == "RUNNING":
                return {
                    "jid": job_info.get("jid") or job_id,
                    "name": job_info.get("name") or job_name,
                    "state": state,
                }
            if state in TERMINAL_FAILURE_STATES or state == "RESTARTING":
                details = _fetch_exception_summary(base, job_info.get("jid") or job_id, get_json)
                raise FlinkSubmissionError(
                    f"Submitted Flink job {job_info.get('jid') or job_id} entered state {state}: {details}"
                )

        if time.monotonic() >= deadline:
            raise FlinkSubmissionError(
                f"Submitted Flink job (jid={job_id}, name={job_name}) did not reach RUNNING "
                f"within {timeout_seconds:.0f}s (last state={last_state})"
            )
        time.sleep(poll_interval_seconds)


def _fetch_exception_summary(
    rest_url: str,
    job_id: str | None,
    get_json: Callable[[str], dict[str, Any]],
) -> str:
    if not job_id:
        return "no job_id available"
    try:
        exc_payload = get_json(f"{rest_url}/jobs/{job_id}/exceptions")
        root = exc_payload.get("root-exception")
        return str(root).splitlines()[0] if root else json.dumps(exc_payload)[:500]
    except Exception as exc:
        return f"unable to fetch exceptions ({exc})"


def submit_job(
    *,
    config: JobConfig,
    rest_url: str,
    job_script: Path,
    restore_path: str | None = None,
    flink_binary: str = "flink",
    slot_wait_timeout_seconds: float = 60.0,
    startup_verify_timeout_seconds: float = 30.0,
    get_json: Callable[[str], dict[str, Any]] = fetch_json,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> dict[str, Any]:
    """Submit ``job_script`` idempotently, optionally restoring from a checkpoint/savepoint."""

    if not job_script.exists():
        raise FlinkSubmissionError(f"PyFlink job script not found: {job_script}")

    existing = find_active_job(rest_url, config.job_name, get_json=get_json)
    if existing is not None:
        LOGGER.info(
            "Flink job '%s' is already active (jid=%s, state=%s); skipping duplicate submission.",
            config.job_name,
            existing.get("jid"),
            existing.get("state"),
        )
        return {
            "submitted": False,
            "jid": existing.get("jid"),
            "name": existing.get("name"),
            "state": existing.get("state"),
            "restored_from": None,
        }

    wait_for_available_slots(
        rest_url,
        required_slots=config.parallelism,
        timeout_seconds=slot_wait_timeout_seconds,
        get_json=get_json,
    )

    cmd = [flink_binary, "run", "-d"]
    if restore_path:
        cmd.extend(["-s", restore_path])
    cmd.extend(["-py", str(job_script)])

    LOGGER.info("Submitting PyFlink job '%s': %s", config.job_name, " ".join(cmd))
    proc = run_cmd(cmd, capture_output=True, text=True, timeout=180)
    combined_output = "\n".join(part for part in (proc.stdout, proc.stderr) if part).strip()

    if proc.returncode != 0:
        raise FlinkSubmissionError(
            f"flink run exited with code {proc.returncode}:\n{combined_output}"
        )

    match = JOB_ID_PATTERN.search(combined_output)
    job_id = match.group(1) if match else None
    running = verify_job_running(
        rest_url,
        job_id=job_id,
        job_name=config.job_name,
        timeout_seconds=startup_verify_timeout_seconds,
        get_json=get_json,
    )
    LOGGER.info("Flink job '%s' is RUNNING (jid=%s).", running["name"], running["jid"])
    return {
        "submitted": True,
        "jid": running["jid"],
        "name": running["name"],
        "state": running["state"],
        "restored_from": restore_path,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Submit or restore the PyFlink streaming job")
    parser.add_argument(
        "--restore-path",
        default=os.getenv("FLINK_RESTORE_PATH") or None,
        help="Optional Flink checkpoint or savepoint URI (e.g. s3://flink-checkpoints/.../chk-N).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        config = JobConfig.from_env()
        rest_url = os.getenv("FLINK_REST_URL", "http://flink-jobmanager:8081")
        default_script = Path(__file__).parent.resolve() / "kafka_to_iceberg.py"
        job_script = Path(os.getenv("FLINK_JOB_SCRIPT", str(default_script)))
        result = submit_job(
            config=config,
            rest_url=rest_url,
            job_script=job_script,
            restore_path=args.restore_path,
        )
        print(json.dumps(result))
    except Exception as exc:
        LOGGER.error("Flink job submission failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
