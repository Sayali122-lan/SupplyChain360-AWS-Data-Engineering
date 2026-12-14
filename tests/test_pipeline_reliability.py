
"""
SupplyChain360 AWS - Pipeline Reliability Tests

Validates:
1. Transient error detection.
2. Retry after a transient failure.
3. No retry for permanent failures.
4. Old log messages do not trigger retries.
5. Successful stage execution.
"""

import tempfile
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from orchestration import master_pipeline


class TestPipelineReliability(unittest.TestCase):

    def setUp(self):
        self.temp_directory = tempfile.TemporaryDirectory()

        self.log_directory = Path(self.temp_directory.name)

        self.stage = {
            "name": "TEST_STAGE",
            "execution_type": "module",
            "target": "test_module",
        }

        self.log_path = (
            self.log_directory / "test_stage.log"
        )

        self.patches = [
            patch.object(
                master_pipeline,
                "PIPELINE_LOG_DIR",
                self.log_directory,
            ),
            patch.object(
                master_pipeline,
                "PROJECT_ROOT",
                self.log_directory,
            ),
            patch.object(
                master_pipeline,
                "build_command",
                return_value=["python", "-m", "test_module"],
            ),
            patch.object(
                master_pipeline,
                "record_pipeline_alert",
            ),
            patch.object(
                master_pipeline.time,
                "sleep",
            ),
        ]

        for item in self.patches:
            item.start()

    def tearDown(self):
        for item in reversed(self.patches):
            item.stop()

        self.temp_directory.cleanup()

    # --------------------------------------------------------
    # TEST 1: TRANSIENT ERROR DETECTION
    # --------------------------------------------------------

    def test_transient_error_detection(self):

        self.assertTrue(
            master_pipeline.is_transient_error(
                "Connection timed out"
            )
        )

        self.assertTrue(
            master_pipeline.is_transient_error(
                "HTTP 503 Service Unavailable"
            )
        )

        self.assertFalse(
            master_pipeline.is_transient_error(
                "Invalid input data"
            )
        )

    # --------------------------------------------------------
    # TEST 2: RETRY AFTER TRANSIENT FAILURE
    # --------------------------------------------------------

    def test_transient_failure_is_retried(self):

        outcomes = [
            (1, "Connection timed out"),
            (0, "Stage completed successfully"),
        ]

        def fake_subprocess(*args, **kwargs):

            return_code, output = outcomes.pop(0)

            kwargs["stdout"].write(output + "\n")
            kwargs["stdout"].flush()

            return SimpleNamespace(
                returncode=return_code
            )

        with patch.object(
            master_pipeline.subprocess,
            "run",
            side_effect=fake_subprocess,
        ):

            result = master_pipeline.run_stage(
                self.stage
            )

        self.assertEqual(
            result["status"],
            "SUCCESS",
        )

        self.assertEqual(
            result["attempt_count"],
            2,
        )

        self.assertEqual(
            result["retry_count"],
            1,
        )

        self.assertTrue(
            result["attempt_history"][0]["retryable"]
        )

        self.assertFalse(
            result["attempt_history"][1]["retryable"]
        )

    # --------------------------------------------------------
    # TEST 3: PERMANENT FAILURE IS NOT RETRIED
    # --------------------------------------------------------

    def test_permanent_failure_is_not_retried(self):

        def fake_subprocess(*args, **kwargs):

            kwargs["stdout"].write(
                "Invalid schema configuration\n"
            )

            kwargs["stdout"].flush()

            return SimpleNamespace(
                returncode=1
            )

        with patch.object(
            master_pipeline.subprocess,
            "run",
            side_effect=fake_subprocess,
        ):

            result = master_pipeline.run_stage(
                self.stage
            )

        self.assertEqual(
            result["status"],
            "FAILED",
        )

        self.assertEqual(
            result["attempt_count"],
            1,
        )

        self.assertEqual(
            result["retry_count"],
            0,
        )

    # --------------------------------------------------------
    # TEST 4: OLD TRANSIENT ERROR MUST NOT TRIGGER RETRY
    # --------------------------------------------------------

    def test_old_log_error_does_not_trigger_retry(self):

        self.log_path.write_text(
            "Previous attempt: Connection timed out\n",
            encoding="utf-8",
        )

        def fake_subprocess(*args, **kwargs):

            kwargs["stdout"].write(
                "Current attempt: Invalid configuration\n"
            )

            kwargs["stdout"].flush()

            return SimpleNamespace(
                returncode=1
            )

        with patch.object(
            master_pipeline.subprocess,
            "run",
            side_effect=fake_subprocess,
        ):

            result = master_pipeline.run_stage(
                self.stage
            )

        self.assertEqual(
            result["status"],
            "FAILED",
        )

        self.assertEqual(
            result["attempt_count"],
            1,
        )

        self.assertFalse(
            result["attempt_history"][0]["retryable"]
        )

    # --------------------------------------------------------
    # TEST 5: SUCCESSFUL EXECUTION NEEDS NO RETRY
    # --------------------------------------------------------

    def test_successful_stage_runs_once(self):

        def fake_subprocess(*args, **kwargs):

            kwargs["stdout"].write(
                "Stage completed successfully\n"
            )

            kwargs["stdout"].flush()

            return SimpleNamespace(
                returncode=0
            )

        with patch.object(
            master_pipeline.subprocess,
            "run",
            side_effect=fake_subprocess,
        ):

            result = master_pipeline.run_stage(
                self.stage
            )

        self.assertEqual(
            result["status"],
            "SUCCESS",
        )

        self.assertEqual(
            result["attempt_count"],
            1,
        )

        self.assertEqual(
            result["retry_count"],
            0,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
