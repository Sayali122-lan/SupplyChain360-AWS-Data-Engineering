
"""
SupplyChain360 AWS - Reliable Master Pipeline Orchestrator

Features:
- Centralized stage configuration
- Sequential Bronze, Silver and Gold execution
- Separate log file for each stage
- Configurable retry for transient failures only
- Current-attempt-only transient error detection
- Failure alert JSONL
- Atomic master pipeline audit
- Execution metrics report
- Accurate stage and attempt duration tracking
- Stop-on-failure behaviour
"""

import os
import subprocess
import time

from datetime import datetime, timezone

from orchestration.pipeline_config import (
    PROJECT_ROOT,
    PYTHON_EXECUTABLE,
    PROJECT_NAME,
    PIPELINE_NAME,
    PIPELINE_LOG_DIR,
    PIPELINE_AUDIT_DIR,
    PIPELINE_AUDIT_FILE,
    PIPELINE_STAGES,
    MAX_RETRIES,
    RETRY_DELAY_SECONDS,
    METRICS_FILE,
    ALERT_FILE,
)

from orchestration.pipeline_reliability import (
    is_transient_error,
    record_pipeline_alert,
    write_json_atomic,
    write_execution_metrics,
)


# ============================================================
# 1. COMMON UTILITIES
# ============================================================

def utc_timestamp():
    """Return the current UTC timestamp."""
    return datetime.now(timezone.utc).isoformat()


def format_duration(seconds):
    """Format execution duration."""
    return f"{seconds:.2f} seconds"


def ensure_directories():
    """Create required monitoring directories."""

    directories = [
        PIPELINE_LOG_DIR,
        PIPELINE_AUDIT_DIR,
        ALERT_FILE.parent,
        METRICS_FILE.parent,
    ]

    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)


# ============================================================
# 2. STAGE COMMAND BUILDER
# ============================================================

def build_command(stage):
    """Build the command for a configured pipeline stage."""

    execution_type = stage["execution_type"]
    target = stage["target"]

    if execution_type == "script":

        if not target.is_file():
            raise FileNotFoundError(
                f"Pipeline script not found: {target}"
            )

        return [
            PYTHON_EXECUTABLE,
            str(target),
        ]

    if execution_type == "module":

        return [
            PYTHON_EXECUTABLE,
            "-m",
            str(target),
        ]

    raise ValueError(
        f"Unsupported execution type: {execution_type}"
    )


# ============================================================
# 3. LOG UTILITIES
# ============================================================

def read_log_tail(log_path, max_lines=40):
    """Read the latest log lines for diagnostic output."""

    if not log_path.exists():
        return ""

    with log_path.open(
        "r",
        encoding="utf-8",
        errors="replace",
    ) as file:

        lines = file.readlines()

    return "".join(lines[-max_lines:])


def read_current_attempt_log(log_path, start_position):
    """Read only log output generated during the current attempt."""

    if not log_path.exists():
        return ""

    with log_path.open(
        "r",
        encoding="utf-8",
        errors="replace",
    ) as file:

        file.seek(start_position)
        return file.read()


# ============================================================
# 4. MASTER AUDIT AND METRICS
# ============================================================

def write_master_audit(
    execution_timestamp,
    stage_results,
    pipeline_start,
    overall_status,
):
    """Write master audit and execution metrics."""

    successful = sum(
        1
        for item in stage_results
        if item["status"] == "SUCCESS"
    )

    failed = sum(
        1
        for item in stage_results
        if item["status"] == "FAILED"
    )

    skipped = len(PIPELINE_STAGES) - len(stage_results)

    completion_timestamp = utc_timestamp()

    audit = {
        "project": PROJECT_NAME,
        "pipeline": PIPELINE_NAME,
        "execution_timestamp": execution_timestamp,
        "completion_timestamp": completion_timestamp,
        "total_stages": len(PIPELINE_STAGES),
        "successful_stages": successful,
        "failed_stages": failed,
        "skipped_stages": skipped,
        "execution_duration_seconds": round(
            time.perf_counter() - pipeline_start,
            2,
        ),
        "overall_status": overall_status,
        "stages": stage_results,
    }

    write_json_atomic(
        PIPELINE_AUDIT_FILE,
        audit,
    )

    write_execution_metrics(audit)

    return audit


# ============================================================
# 5. INDIVIDUAL STAGE EXECUTION
# ============================================================

def run_stage(stage):
    """Execute one pipeline stage with retry handling."""

    stage_name = stage["name"]

    log_path = (
        PIPELINE_LOG_DIR
        / f"{stage_name.lower()}.log"
    )

    stage_start_timestamp = utc_timestamp()

    # Monotonic clock for accurate stage elapsed duration.
    stage_start_counter = time.perf_counter()

    attempt_history = []

    final_status = "FAILED"
    final_return_code = None
    final_error = None
    attempt_count = 0

    print("\n" + "=" * 75)
    print(f"STARTING STAGE: {stage_name}")
    print("=" * 75)

    print(f"Project root : {PROJECT_ROOT}")
    print(f"Python       : {PYTHON_EXECUTABLE}")
    print(f"Log file     : {log_path}")

    try:

        command = build_command(stage)

        child_env = os.environ.copy()

        existing_pythonpath = child_env.get(
            "PYTHONPATH",
            "",
        )

        project_path = str(PROJECT_ROOT)

        if existing_pythonpath:
            child_env["PYTHONPATH"] = (
                project_path
                + os.pathsep
                + existing_pythonpath
            )
        else:
            child_env["PYTHONPATH"] = project_path

        # First attempt plus configured additional retries.
        for attempt in range(1, MAX_RETRIES + 2):

            attempt_count = attempt

            attempt_start_timestamp = utc_timestamp()
            attempt_start_counter = time.perf_counter()

            print(
                f"\n{stage_name}: "
                f"attempt {attempt}/{MAX_RETRIES + 1}"
            )

            # Capture existing log size before this attempt.
            log_start_position = (
                log_path.stat().st_size
                if log_path.exists()
                else 0
            )

            with log_path.open(
                "a",
                encoding="utf-8",
            ) as log_file:

                log_file.write(
                    "\n"
                    + "=" * 65
                    + f"\nATTEMPT {attempt} - "
                    + f"{attempt_start_timestamp}\n"
                    + "=" * 65
                    + "\n"
                )

                log_file.flush()

                try:

                    process = subprocess.run(
                        command,
                        cwd=str(PROJECT_ROOT),
                        env=child_env,
                        stdout=log_file,
                        stderr=subprocess.STDOUT,
                        text=True,
                        check=False,
                    )

                    return_code = process.returncode

                except Exception as error:

                    return_code = -1

                    log_file.write(
                        f"\nSUBPROCESS ERROR: {error}\n"
                    )

                    log_file.flush()

            attempt_end_timestamp = utc_timestamp()

            # Monotonic clock for accurate attempt duration.
            attempt_duration = round(
                time.perf_counter() - attempt_start_counter,
                2,
            )

            attempt_log_text = read_current_attempt_log(
                log_path,
                log_start_position,
            )

            log_tail = read_log_tail(log_path)

            attempt_error = None

            if return_code == 0:

                attempt_status = "SUCCESS"

            else:

                attempt_status = "FAILED"

                attempt_error = (
                    f"Process returned exit code {return_code}"
                )

                if return_code == -1:
                    attempt_error = (
                        "Subprocess execution exception"
                    )

            # Retry only if the current attempt contains
            # a configured transient error pattern.
            retryable = (
                attempt_status == "FAILED"
                and is_transient_error(attempt_log_text)
            )

            attempt_history.append({
                "attempt": attempt,
                "start_timestamp": attempt_start_timestamp,
                "end_timestamp": attempt_end_timestamp,
                "duration_seconds": attempt_duration,
                "status": attempt_status,
                "return_code": return_code,
                "retryable": retryable,
                "error_message": attempt_error,
            })

            final_return_code = return_code
            final_error = attempt_error

            # ------------------------------------------------
            # SUCCESS
            # ------------------------------------------------

            if attempt_status == "SUCCESS":

                final_status = "SUCCESS"

                print(
                    f"STAGE COMPLETED SUCCESSFULLY: "
                    f"{stage_name}"
                )

                break

            # ------------------------------------------------
            # RETRY TRANSIENT FAILURE
            # ------------------------------------------------

            if retryable and attempt <= MAX_RETRIES:

                record_pipeline_alert(
                    stage_name=stage_name,
                    severity="WARNING",
                    message=(
                        "Transient failure detected in "
                        "the current attempt. "
                        "A retry will be attempted."
                    ),
                    attempt=attempt,
                )

                print(
                    f"Transient failure detected. "
                    f"Retrying in {RETRY_DELAY_SECONDS} seconds..."
                )

                time.sleep(RETRY_DELAY_SECONDS)

                continue

            # ------------------------------------------------
            # PERMANENT FAILURE OR RETRIES EXHAUSTED
            # ------------------------------------------------

            final_status = "FAILED"

            record_pipeline_alert(
                stage_name=stage_name,
                severity="ERROR",
                message=(
                    f"Stage failed after {attempt} attempt(s). "
                    f"Return code: {return_code}. "
                    f"Error: {attempt_error}"
                ),
                attempt=attempt,
            )

            print(f"STAGE FAILED: {stage_name}")
            print(f"Return code: {return_code}")

            print("\nLast stage log lines:")
            print(log_tail)

            break

    except Exception as error:

        final_status = "FAILED"
        final_error = str(error)

        record_pipeline_alert(
            stage_name=stage_name,
            severity="ERROR",
            message=f"Stage setup/execution error: {error}",
            attempt=attempt_count or 1,
        )

        print(f"STAGE EXECUTION ERROR: {error}")

    # ========================================================
    # STAGE RESULT
    # ========================================================

    stage_end_timestamp = utc_timestamp()

    # Use the same monotonic clock as attempt timing.
    duration = round(
        time.perf_counter() - stage_start_counter,
        2,
    )

    retry_count = max(
        0,
        attempt_count - 1,
    )

    result = {
        "stage_name": stage_name,
        "start_timestamp": stage_start_timestamp,
        "end_timestamp": stage_end_timestamp,
        "duration_seconds": duration,
        "status": final_status,
        "return_code": final_return_code,
        "log_file": str(
            log_path.relative_to(PROJECT_ROOT)
        ),
        "error_message": final_error,
        "attempt_count": attempt_count,
        "retry_count": retry_count,
        "attempt_history": attempt_history,
    }

    print(f"Stage duration: {format_duration(duration)}")
    print(f"Attempts      : {attempt_count}")
    print(f"Retries       : {retry_count}")
    print("=" * 75)

    return result


# ============================================================
# 6. MASTER PIPELINE EXECUTION
# ============================================================

def run_master_pipeline():
    """Execute Bronze, Silver and Gold sequentially."""

    ensure_directories()

    pipeline_start = time.perf_counter()

    execution_timestamp = utc_timestamp()

    stage_results = []

    print("\n" + "=" * 75)
    print(PROJECT_NAME)
    print(PIPELINE_NAME)
    print("=" * 75)

    print(f"Execution timestamp: {execution_timestamp}")
    print(f"Project directory  : {PROJECT_ROOT}")
    print(f"Python executable  : {PYTHON_EXECUTABLE}")

    print("\nMASTER PIPELINE STARTED")

    # Execute stages sequentially.
    for stage in PIPELINE_STAGES:

        result = run_stage(stage)

        stage_results.append(result)

        current_status = (
            "FAILED"
            if result["status"] == "FAILED"
            else "IN_PROGRESS"
        )

        # Persist audit and metrics after every stage.
        write_master_audit(
            execution_timestamp,
            stage_results,
            pipeline_start,
            current_status,
        )

        # Stop immediately after a failed stage.
        if result["status"] != "SUCCESS":

            print(
                f"\nPIPELINE STOPPED: "
                f"{result['stage_name']} FAILED"
            )

            break

    # ========================================================
    # FINAL PIPELINE STATUS
    # ========================================================

    successful = sum(
        1
        for item in stage_results
        if item["status"] == "SUCCESS"
    )

    failed = sum(
        1
        for item in stage_results
        if item["status"] == "FAILED"
    )

    overall_status = (
        "SUCCESS"
        if successful == len(PIPELINE_STAGES)
        and failed == 0
        else "FAILED"
    )

    final_audit = write_master_audit(
        execution_timestamp,
        stage_results,
        pipeline_start,
        overall_status,
    )

    total_duration = final_audit[
        "execution_duration_seconds"
    ]

    # ========================================================
    # PIPELINE SUMMARY
    # ========================================================

    print("\n" + "=" * 75)
    print("MASTER PIPELINE SUMMARY")
    print("=" * 75)

    print(f"Successful stages : {successful}")
    print(f"Failed stages     : {failed}")

    print(
        f"Skipped stages    : "
        f"{len(PIPELINE_STAGES) - len(stage_results)}"
    )

    print(f"Total stages      : {len(PIPELINE_STAGES)}")

    print(
        f"Duration          : "
        f"{format_duration(total_duration)}"
    )

    print(f"Overall status    : {overall_status}")

    print("\nSTAGE EXECUTION DETAILS")

    for item in stage_results:

        print(
            f"{item['stage_name']:<28} "
            f"{item['status']:<10} "
            f"{item['duration_seconds']:>8.2f}s "
            f"Attempts={item['attempt_count']} "
            f"Retries={item['retry_count']}"
        )

    print("\nAudit report:")
    print(PIPELINE_AUDIT_FILE)

    print("\nMetrics report:")
    print(METRICS_FILE)

    print("\nAlert log:")
    print(ALERT_FILE)

    print("=" * 75)

    if overall_status == "SUCCESS":

        print(
            "SUPPLYCHAIN360 MASTER PIPELINE "
            "COMPLETED SUCCESSFULLY."
        )

    else:

        print("SUPPLYCHAIN360 MASTER PIPELINE FAILED.")

    print("=" * 75)

    return overall_status


# ============================================================
# 7. APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    status = run_master_pipeline()

    if status != "SUCCESS":
        raise SystemExit(1)
