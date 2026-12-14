
import json

from datetime import datetime, timezone

from orchestration.pipeline_config import (
    PROJECT_NAME,
    PIPELINE_NAME,
    PIPELINE_AUDIT_DIR,
    PIPELINE_AUDIT_FILE
)


def write_pipeline_audit(
    stage_results,
    start_time,
    end_time,
    overall_status
):

    PIPELINE_AUDIT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    total_stages = len(stage_results)

    successful_stages = sum(
        1 for stage in stage_results
        if stage["status"] == "SUCCESS"
    )

    failed_stages = sum(
        1 for stage in stage_results
        if stage["status"] == "FAILED"
    )

    skipped_stages = sum(
        1 for stage in stage_results
        if stage["status"] == "SKIPPED"
    )

    duration = (
        end_time - start_time
    ).total_seconds()

    audit_report = {
        "project": PROJECT_NAME,
        "pipeline": PIPELINE_NAME,
        "execution_start": start_time.isoformat(),
        "execution_end": end_time.isoformat(),
        "execution_duration_seconds": round(duration, 2),
        "total_stages": total_stages,
        "successful_stages": successful_stages,
        "failed_stages": failed_stages,
        "skipped_stages": skipped_stages,
        "overall_status": overall_status,
        "stages": stage_results,
        "audit_generated_at": datetime.now(
            timezone.utc
        ).isoformat()
    }

    with open(
        PIPELINE_AUDIT_FILE,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            audit_report,
            file,
            indent=4
        )

    return audit_report
