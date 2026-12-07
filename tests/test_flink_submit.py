import subprocess
import tempfile
import unittest
from pathlib import Path

from streaming.jobs.config import JobConfig
from streaming.jobs.submit_job import FlinkSubmissionError, submit_job


class FlinkSubmitBehavioralTests(unittest.TestCase):
    def _config(self) -> JobConfig:
        return JobConfig(job_name="fintech-kafka-to-iceberg", s3_access_key_id="k", s3_secret_access_key="s", parallelism=2)

    def _run_with_temp_script(self, *, get_json, run_cmd, restore_path: str | None = None) -> dict:
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")
            return submit_job(
                config=self._config(),
                rest_url="http://flink.test:8081",
                job_script=script,
                restore_path=restore_path,
                get_json=get_json,
                run_cmd=run_cmd,
            )

    def test_skips_duplicate_submission_when_job_is_already_running(self) -> None:
        invoked: list[list[str]] = []

        def fake_get(url: str) -> dict:
            self.assertTrue(url.endswith("/jobs/overview"))
            return {"jobs": [{"jid": "a" * 32, "name": "fintech-kafka-to-iceberg", "state": "RUNNING"}]}

        result = self._run_with_temp_script(
            get_json=fake_get,
            run_cmd=lambda cmd, **_kw: invoked.append(cmd) or subprocess.CompletedProcess(cmd, 0, "", ""),
        )
        self.assertFalse(result["submitted"])
        self.assertEqual(result["jid"], "a" * 32)
        self.assertEqual(invoked, [])

    def test_submits_and_verifies_running_state(self) -> None:
        jid = "1" * 32
        polls = iter(["INITIALIZING", "RUNNING"])

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            if url.endswith(f"/jobs/{jid}"):
                return {"jid": jid, "name": "fintech-kafka-to-iceberg", "state": next(polls)}
            raise AssertionError(f"Unexpected REST call: {url}")

        result = self._run_with_temp_script(
            get_json=fake_get,
            run_cmd=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, f"Job has been submitted with JobID {jid}\n", ""),
        )
        self.assertTrue(result["submitted"])
        self.assertEqual((result["jid"], result["state"]), (jid, "RUNNING"))

    def test_submits_with_checkpoint_restore_flag_when_restore_path_given(self) -> None:
        jid = "3" * 32
        restore_uri = "s3://flink-checkpoints/kafka-to-iceberg/old/chk-2"
        captured: list[str] = []

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            if url.endswith(f"/jobs/{jid}"):
                return {"jid": jid, "name": "fintech-kafka-to-iceberg", "state": "RUNNING"}
            raise AssertionError(f"Unexpected REST call: {url}")

        def fake_run(cmd, **_kw):
            captured.extend(cmd)
            return subprocess.CompletedProcess(cmd, 0, f"Job has been submitted with JobID {jid}\n", "")

        result = self._run_with_temp_script(get_json=fake_get, run_cmd=fake_run, restore_path=restore_uri)
        self.assertEqual(result["restored_from"], restore_uri)
        self.assertIn("-s", captured)
        self.assertIn(restore_uri, captured)

    def test_propagates_cli_submission_failure(self) -> None:
        def fake_get(url: str) -> dict:
            return {"jobs": []} if url.endswith("/jobs/overview") else {"taskmanagers": 1, "slots-available": 4}

        with self.assertRaisesRegex(FlinkSubmissionError, "exited with code 1"):
            self._run_with_temp_script(
                get_json=fake_get,
                run_cmd=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 1, "", "ProgramInvocationException: boom"),
            )

    def test_detects_job_crash_after_submission_and_reports_root_exception(self) -> None:
        jid = "2" * 32

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            if url.endswith(f"/jobs/{jid}"):
                return {"jid": jid, "name": "fintech-kafka-to-iceberg", "state": "FAILED"}
            if url.endswith(f"/jobs/{jid}/exceptions"):
                return {"root-exception": "java.lang.ClassNotFoundException: org.apache.iceberg.Table"}
            raise AssertionError(f"Unexpected REST call: {url}")

        with self.assertRaisesRegex(FlinkSubmissionError, "ClassNotFoundException"):
            self._run_with_temp_script(
                get_json=fake_get,
                run_cmd=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, f"Job has been submitted with JobID {jid}\n", ""),
            )


if __name__ == "__main__":
    unittest.main()
