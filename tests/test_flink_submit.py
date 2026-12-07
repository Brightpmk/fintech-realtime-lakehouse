import subprocess
import tempfile
import unittest
from pathlib import Path

from streaming.jobs.config import JobConfig
from streaming.jobs.submit_job import FlinkSubmissionError, submit_job


class FlinkSubmitBehavioralTests(unittest.TestCase):
    def _config(self) -> JobConfig:
        return JobConfig(
            job_name="fintech-kafka-to-iceberg",
            s3_access_key_id="k",
            s3_secret_access_key="s",
            parallelism=2,
        )

    def test_skips_duplicate_submission_when_job_is_already_running(self) -> None:
        invoked_commands: list[list[str]] = []

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {
                    "jobs": [
                        {
                            "jid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "name": "fintech-kafka-to-iceberg",
                            "state": "RUNNING",
                        }
                    ]
                }
            raise AssertionError(f"Unexpected REST call: {url}")

        def fake_run(cmd, **_kwargs):
            invoked_commands.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")

            result = submit_job(
                config=self._config(),
                rest_url="http://flink.test:8081",
                job_script=script,
                get_json=fake_get,
                run_cmd=fake_run,
            )

        self.assertFalse(result["submitted"])
        self.assertEqual(result["jid"], "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        self.assertEqual(invoked_commands, [])

    def test_submits_and_verifies_running_state(self) -> None:
        jid = "11111111111111111111111111111111"
        job_polls = iter(["INITIALIZING", "RUNNING"])

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            if url.endswith(f"/jobs/{jid}"):
                return {"jid": jid, "name": "fintech-kafka-to-iceberg", "state": next(job_polls)}
            raise AssertionError(f"Unexpected REST call: {url}")

        def fake_run(cmd, **_kwargs):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=f"Job has been submitted with JobID {jid}\n",
                stderr="",
            )

        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")

            result = submit_job(
                config=self._config(),
                rest_url="http://flink.test:8081",
                job_script=script,
                get_json=fake_get,
                run_cmd=fake_run,
            )

        self.assertTrue(result["submitted"])
        self.assertEqual(result["jid"], jid)
        self.assertEqual(result["state"], "RUNNING")

    def test_submits_with_checkpoint_restore_flag_when_restore_path_given(self) -> None:
        jid = "33333333333333333333333333333333"
        restore_uri = "s3://flink-checkpoints/kafka-to-iceberg/old/chk-2"
        captured_cmd: list[str] = []

        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            if url.endswith(f"/jobs/{jid}"):
                return {"jid": jid, "name": "fintech-kafka-to-iceberg", "state": "RUNNING"}
            raise AssertionError(f"Unexpected REST call: {url}")

        def fake_run(cmd, **_kwargs):
            captured_cmd.extend(cmd)
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=f"Job has been submitted with JobID {jid}\n",
                stderr="",
            )

        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")

            result = submit_job(
                config=self._config(),
                rest_url="http://flink.test:8081",
                job_script=script,
                restore_path=restore_uri,
                get_json=fake_get,
                run_cmd=fake_run,
            )

        self.assertTrue(result["submitted"])
        self.assertEqual(result["restored_from"], restore_uri)
        self.assertIn("-s", captured_cmd)
        self.assertIn(restore_uri, captured_cmd)

    def test_propagates_cli_submission_failure(self) -> None:
        def fake_get(url: str) -> dict:
            if url.endswith("/jobs/overview"):
                return {"jobs": []}
            if url.endswith("/overview"):
                return {"taskmanagers": 1, "slots-available": 4}
            raise AssertionError(f"Unexpected REST call: {url}")

        def fake_run(cmd, **_kwargs):
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="org.apache.flink.client.program.ProgramInvocationException: boom",
            )

        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")

            with self.assertRaisesRegex(FlinkSubmissionError, "exited with code 1"):
                submit_job(
                    config=self._config(),
                    rest_url="http://flink.test:8081",
                    job_script=script,
                    get_json=fake_get,
                    run_cmd=fake_run,
                )

    def test_detects_job_crash_after_submission_and_reports_root_exception(self) -> None:
        jid = "22222222222222222222222222222222"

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

        def fake_run(cmd, **_kwargs):
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=f"Job has been submitted with JobID {jid}\n",
                stderr="",
            )

        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "kafka_to_iceberg.py"
            script.write_text("# dummy", encoding="utf-8")

            with self.assertRaisesRegex(FlinkSubmissionError, "ClassNotFoundException"):
                submit_job(
                    config=self._config(),
                    rest_url="http://flink.test:8081",
                    job_script=script,
                    get_json=fake_get,
                    run_cmd=fake_run,
                )


if __name__ == "__main__":
    unittest.main()
