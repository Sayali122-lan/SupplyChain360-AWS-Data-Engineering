
"""
SupplyChain360 AWS
MASTER PIPELINE ORCHESTRATOR

Execution sequence:
1. Bronze ingestion
2. Silver transformation
3. Gold transformation

Features:
- Sequential stage execution
- Project-root-aware Python imports
- Separate log file for each stage
- Master pipeline audit JSON
- Automatic stop when a stage fails
- Execution duration and status tracking
"""

import json
import os
import subprocess
import sys
import time

from datetime import datetime, timezone
from pathlib import Path


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

PROJECT_NAME = "SupplyChain360 AWS"

PIPELINE_NAME = "SUPPLYCHAIN360_MASTER_PIPELINE"

LOG_DIRECTORY = PROJECT_ROOT / "monitoring" / "pipeline_logs"

AUDIT_DIRECTORY = PROJECT_ROOT / "monitoring" / "pipeline_audit"

AUDIT_PATH = AUDIT_DIRECTORY / "master_pipeline_audit.json"


# ============================================================
# 2. PIPELINE STAGE CONFIGURATION
# ============================================================

STAGES = [
    {
        "stage_name": "BRONZE_INGESTION",
        "script": "ingestion/batch/bronze_ingestion.py",
        "execution_type": "script"
    },
    {
        "stage_name": "SILVER_TRANSFORMATION",
        "script": "transformations/silver/silver_transformation.py",
        "execution_type": "script"
    },
    {
        "stage_name": "GOLD_TRANSFORMATION",
        "script": "transformations.gold.gold_transformation",
        "execution_type": "module"
    }
]


# ============================================================
# 3. GENERAL UTILITIES
# ============================================================

def current_timestamp():
    return datetime.now(timezone.utc).isoformat()


def format_duration(seconds):
    return f"{seconds:.2f} seconds"


def ensure_directories():

    LOG_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True
    )

    AUDIT_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True
    )


def write_audit(audit_data):

    ensure_directories()

    temporary_path = AUDIT_PATH.with_suffix(".tmp")

    with temporary_path.open(
        "w",
        encoding="utf-8"
    ) as audit_file:

        json.dump(
            audit_data,
            audit_file,
            indent=4
        )

    temporary_path.replace(AUDIT_PATH)


def print_header():

    print("\n")
    print("=" * 80)
    print(PROJECT_NAME)
    print(PIPELINE_NAME)
    print("=" * 80)


# ============================================================
# 4. BUILD PYTHON EXECUTION COMMAND
# ============================================================

def build_command(stage):

    execution_type = stage["execution_type"]

    script = stage["script"]

    if execution_type == "script":

        script_path = PROJECT_ROOT / script

        if not script_path.is_file():

            raise FileNotFoundError(
                f"Pipeline script not found: {script_path}"
            )

        return [
            sys.executable,
            str(script_path)
        ]

    if execution_type == "module":

        return [
            sys.executable,
            "-m",
            script
        ]

    raise ValueError(
        f"Unsupported execution type: {execution_type}"
    )


# ============================================================
# 5. RUN INDIVIDUAL PIPELINE STAGE
# ============================================================

def run_stage(stage):

    stage_name = stage["stage_name"]

    start_time = time.perf_counter()

    start_timestamp = current_timestamp()

    log_path = (
        LOG_DIRECTORY
        / f"{stage_name.lower()}.log"
    )

    print("\n")
    print("=" * 80)
    print(f"STARTING STAGE: {stage_name}")
    print("=" * 80)

    print(f"Project root : {PROJECT_ROOT}")
    print(f"Python       : {sys.executable}")
    print(f"Log file     : {log_path}")

    result = {
        "stage_name": stage_name,
        "start_timestamp": start_timestamp,
        "end_timestamp": None,
        "duration_seconds": 0,
        "status": "FAILED",
        "return_code": None,
        "log_file": str(
            log_path.relative_to(PROJECT_ROOT)
        ),
        "error_message": None
    }

    try:

        command = build_command(stage)

        # ----------------------------------------------------
        # SET ENVIRONMENT
        # ----------------------------------------------------

        child_env = os.environ.copy()

        existing_pythonpath = child_env.get(
            "PYTHONPATH",
            ""
        )

        project_path = str(PROJECT_ROOT)

        child_env["PYTHONPATH"] = (
            project_path
            + (
                os.pathsep + existing_pythonpath
                if existing_pythonpath
                else ""
            )
        )

        # ----------------------------------------------------
        # EXECUTE STAGE
        # ----------------------------------------------------

        with log_path.open(
            "w",
            encoding="utf-8"
        ) as log_file:

            process = subprocess.run(
                command,
                cwd=str(PROJECT_ROOT),
                env=child_env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                text=True,
                check=False
            )

        result["return_code"] = process.returncode

        if process.returncode == 0:

            result["status"] = "SUCCESS"

            print(
                f"STAGE COMPLETED SUCCESSFULLY: "
                f"{stage_name}"
            )

        else:

            result["status"] = "FAILED"

            result["error_message"] = (
                f"Process returned exit code "
                f"{process.returncode}"
            )

            print(
                f"STAGE FAILED: {stage_name}"
            )

            print(
                f"Return code: {process.returncode}"
            )

            # Show the last lines from the failed stage log.

            if log_path.exists():

                print("\nLast stage log lines:")

                with log_path.open(
                    "r",
                    encoding="utf-8",
                    errors="replace"
                ) as file:

                    lines = file.readlines()

                for line in lines[-30:]:

                    print(
                        line.rstrip()
                    )

    except Exception as error:

        result["status"] = "FAILED"

        result["error_message"] = str(error)

        print(
            f"STAGE EXECUTION ERROR: {error}"
        )

    finally:

        end_time = time.perf_counter()

        result["end_timestamp"] = current_timestamp()

        result["duration_seconds"] = round(
            end_time - start_time,
            2
        )

        print(
            f"Stage duration: "
            f"{format_duration(result['duration_seconds'])}"
        )

        print("=" * 80)

    return result


# ============================================================
# 6. MASTER PIPELINE EXECUTION
# ============================================================

def run_master_pipeline():

    ensure_directories()

    pipeline_start = time.perf_counter()

    execution_timestamp = current_timestamp()

    print_header()

    print(
        f"Execution timestamp: {execution_timestamp}"
    )

    print(
        f"Project directory : {PROJECT_ROOT}"
    )

    print(
        f"Python executable : {sys.executable}"
    )

    print("\nMASTER PIPELINE STARTED")

    stage_results = []

    pipeline_status = "FAILED"

    # --------------------------------------------------------
    # EXECUTE STAGES SEQUENTIALLY
    # --------------------------------------------------------

    for stage in STAGES:

        stage_result = run_stage(stage)

        stage_results.append(stage_result)

        # ----------------------------------------------------
        # SAVE AUDIT AFTER EVERY STAGE
        # ----------------------------------------------------

        successful_stages = sum(
            1
            for item in stage_results
            if item["status"] == "SUCCESS"
        )

        failed_stages = sum(
            1
            for item in stage_results
            if item["status"] == "FAILED"
        )

        audit_data = {
            "project": PROJECT_NAME,
            "pipeline": PIPELINE_NAME,
            "execution_timestamp": execution_timestamp,
            "last_updated": current_timestamp(),
            "total_stages": len(STAGES),
            "successful_stages": successful_stages,
            "failed_stages": failed_stages,
            "skipped_stages": (
                len(STAGES)
                - len(stage_results)
            ),
            "execution_duration_seconds": round(
                time.perf_counter() - pipeline_start,
                2
            ),
            "overall_status": (
                "SUCCESS"
                if failed_stages == 0
                and len(stage_results) == len(STAGES)
                else "IN_PROGRESS"
                if failed_stages == 0
                else "FAILED"
            ),
            "stages": stage_results
        }

        write_audit(audit_data)

        # ----------------------------------------------------
        # STOP IF ANY STAGE FAILS
        # ----------------------------------------------------

        if stage_result["status"] != "SUCCESS":

            print("\n")
            print("=" * 80)
            print(
                f"PIPELINE STOPPED: "
                f"{stage_result['stage_name']} FAILED"
            )
            print("=" * 80)

            break

    # ========================================================
    # 7. FINAL PIPELINE SUMMARY
    # ========================================================

    total_duration = round(
        time.perf_counter() - pipeline_start,
        2
    )

    successful_stages = sum(
        1
        for item in stage_results
        if item["status"] == "SUCCESS"
    )

    failed_stages = sum(
        1
        for item in stage_results
        if item["status"] == "FAILED"
    )

    skipped_stages = (
        len(STAGES) - len(stage_results)
    )

    if (
        successful_stages == len(STAGES)
        and failed_stages == 0
    ):

        pipeline_status = "SUCCESS"

    else:

        pipeline_status = "FAILED"

    final_audit = {
        "project": PROJECT_NAME,
        "pipeline": PIPELINE_NAME,
        "execution_timestamp": execution_timestamp,
        "completion_timestamp": current_timestamp(),
        "total_stages": len(STAGES),
        "successful_stages": successful_stages,
        "failed_stages": failed_stages,
        "skipped_stages": skipped_stages,
        "execution_duration_seconds": total_duration,
        "overall_status": pipeline_status,
        "stages": stage_results
    }

    write_audit(final_audit)

    # ========================================================
    # 8. PRINT FINAL SUMMARY
    # ========================================================

    print("\n")
    print("=" * 80)
    print("MASTER PIPELINE SUMMARY")
    print("=" * 80)

    print(
        f"Successful stages : {successful_stages}"
    )

    print(
        f"Failed stages     : {failed_stages}"
    )

    print(
        f"Skipped stages    : {skipped_stages}"
    )

    print(
        f"Total stages      : {len(STAGES)}"
    )

    print(
        f"Duration          : "
        f"{format_duration(total_duration)}"
    )

    print(
        f"Overall status    : {pipeline_status}"
    )

    print("\nSTAGE EXECUTION DETAILS")

    for item in stage_results:

        print(
            f"{item['stage_name']:<30} "
            f"{item['status']:<10} "
            f"{item['duration_seconds']:>8.2f}s"
        )

    print("\nAudit report:")
    print(AUDIT_PATH)

    print("=" * 80)

    if pipeline_status == "SUCCESS":

        print(
            "\nSUPPLYCHAIN360 MASTER PIPELINE "
            "COMPLETED SUCCESSFULLY."
        )

    else:

        print(
            "\nSUPPLYCHAIN360 MASTER PIPELINE FAILED."
        )

    print("=" * 80)

    return pipeline_status


# ============================================================
# 9. SCRIPT ENTRY POINT
# ============================================================

if __name__ == "__main__":

    status = run_master_pipeline()

    if status != "SUCCESS":

        raise SystemExit(1)
