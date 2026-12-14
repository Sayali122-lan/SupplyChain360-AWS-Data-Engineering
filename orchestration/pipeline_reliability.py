
"""
SupplyChain360 AWS - Pipeline Reliability Utilities

Provides:
- Transient error detection
- JSONL failure alert recording
- Atomic JSON metrics and audit writing
"""

import json
from datetime import datetime, timezone
from pathlib import Path

from orchestration.pipeline_config import (
    ALERT_DIR,
    ALERT_FILE,
    METRICS_DIR,
    METRICS_FILE,
    TRANSIENT_ERROR_PATTERNS,
)


def utc_timestamp():
    return datetime.now(timezone.utc).isoformat()


def is_transient_error(error_text):
    """Return True only when a configured transient pattern is found."""

    text = (error_text or "").lower()

    return any(
        pattern.lower() in text
        for pattern in TRANSIENT_ERROR_PATTERNS
    )


def append_jsonl(path, record):
    """Append one JSON record to a JSONL file."""

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")


def record_pipeline_alert(
    stage_name,
    severity,
    message,
    attempt=None,
):
    """Record a local operational alert."""

    alert = {
        "timestamp_utc": utc_timestamp(),
        "project": "SupplyChain360 AWS",
        "pipeline": "SUPPLYCHAIN360_MASTER_PIPELINE",
        "stage": stage_name,
        "severity": severity,
        "message": message,
        "attempt": attempt,
    }

    append_jsonl(ALERT_FILE, alert)
    return alert


def write_json_atomic(path, data):
    """Write JSON safely using a temporary file."""

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = path.with_suffix(path.suffix + ".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=4, ensure_ascii=False)

    temporary_path.replace(path)


def write_execution_metrics(audit_data):
    """Write a compact operational metrics report."""

    stages = audit_data.get("stages", [])

    metrics = {
        "project": audit_data.get("project"),
        "pipeline": audit_data.get("pipeline"),
        "execution_timestamp": audit_data.get(
            "execution_timestamp"
        ),
        "completion_timestamp": audit_data.get(
            "completion_timestamp"
        ),
        "overall_status": audit_data.get("overall_status"),
        "total_stages": audit_data.get("total_stages", 0),
        "successful_stages": audit_data.get(
            "successful_stages", 0
        ),
        "failed_stages": audit_data.get("failed_stages", 0),
        "skipped_stages": audit_data.get("skipped_stages", 0),
        "execution_duration_seconds": audit_data.get(
            "execution_duration_seconds", 0
        ),
        "stages": [
            {
                "stage_name": stage.get("stage_name"),
                "status": stage.get("status"),
                "duration_seconds": stage.get(
                    "duration_seconds", 0
                ),
                "attempt_count": stage.get("attempt_count", 0),
                "retry_count": stage.get("retry_count", 0),
                "return_code": stage.get("return_code"),
            }
            for stage in stages
        ],
        "metrics_generated_at": utc_timestamp(),
    }

    write_json_atomic(METRICS_FILE, metrics)
    return metrics
