
"""
SupplyChain360 AWS - Security Audit Logging
"""

import json
import os
from datetime import datetime, timezone
from threading import Lock

from security.security_config import AUDIT_LOG_PATH

_LOG_LOCK = Lock()


def log_security_event(
    user_id,
    role,
    dataset,
    operation,
    access_status,
    reason=None
):
    """Append a security event to the JSONL audit log."""

    os.makedirs(os.path.dirname(AUDIT_LOG_PATH), exist_ok=True)

    event = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "project": "SupplyChain360 AWS",
        "user_id": user_id,
        "role": role,
        "dataset": dataset,
        "operation": operation,
        "access_status": access_status,
        "reason": reason
    }

    with _LOG_LOCK:
        with open(AUDIT_LOG_PATH, "a", encoding="utf-8") as file:
            file.write(json.dumps(event) + "\n")

    return event


if __name__ == "__main__":

    event = log_security_event(
        user_id="user001",
        role="DATA_ANALYST",
        dataset="gold",
        operation="READ",
        access_status="ALLOWED"
    )

    print("Security audit event recorded:")
    print(json.dumps(event, indent=4))
