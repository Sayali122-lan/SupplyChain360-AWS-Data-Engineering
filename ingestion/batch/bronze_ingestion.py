
import csv
import json
import hashlib
import shutil
import uuid

from datetime import datetime, timezone
from pathlib import Path

# --------------------------------------------------
# SUPPLYCHAIN360 - BRONZE BATCH INGESTION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_ROOT = PROJECT_ROOT / "datasets"
BRONZE_ROOT = PROJECT_ROOT / "data_lake" / "bronze"

AUDIT_ROOT = PROJECT_ROOT / "ingestion" / "batch" / "ingestion_audit"

AUDIT_FILE = AUDIT_ROOT / "bronze_ingestion_audit.jsonl"

# All seven source datasets
DATASETS = [
    {
        "name": "suppliers",
        "file": "suppliers.csv",
        "format": "CSV"
    },
    {
        "name": "products",
        "file": "products.csv",
        "format": "CSV"
    },
    {
        "name": "warehouses",
        "file": "warehouses.csv",
        "format": "CSV"
    },
    {
        "name": "purchase_orders",
        "file": "purchase_orders.csv",
        "format": "CSV"
    },
    {
        "name": "inventory",
        "file": "inventory.csv",
        "format": "CSV"
    },
    {
        "name": "shipments",
        "file": "shipments.json",
        "format": "JSON"
    },
    {
        "name": "shipment_events",
        "file": "shipment_events.json",
        "format": "JSON"
    }
]

def get_checksum(file_path):
    """Calculate SHA-256 checksum without loading
    the entire file into memory."""

    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()

def get_record_count(file_path, file_format):
    """Count source records."""

    if file_format == "CSV":
        with file_path.open(
            "r", encoding="utf-8-sig", newline=""
        ) as file:
            return sum(1 for _ in csv.DictReader(file))

    if file_format == "JSON":
        with file_path.open("r", encoding="utf-8") as file:
            records = json.load(file)

        if not isinstance(records, list):
            raise ValueError(
                "Expected a JSON array containing records"
            )

        return len(records)

    raise ValueError(f"Unsupported format: {file_format}")

def write_audit(record):
    """Append one audit event as JSON Lines."""

    AUDIT_ROOT.mkdir(parents=True, exist_ok=True)

    with AUDIT_FILE.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record) + "\n")

def ingest_dataset(dataset, batch_id, ingestion_time):

    name = dataset["name"]
    source_file = SOURCE_ROOT / name / dataset["file"]

    result = {
        "batch_id": batch_id,
        "dataset_name": name,
        "source_file": str(source_file.relative_to(PROJECT_ROOT)),
        "file_format": dataset["format"],
        "ingestion_timestamp": ingestion_time.isoformat(),
        "status": "FAILED",
        "record_count": 0,
        "checksum_sha256": None,
        "error_message": None
    }

    try:
        if not source_file.exists():
            raise FileNotFoundError(
                f"Source file not found: {source_file}"
            )

        # Read and count records
        record_count = get_record_count(
            source_file,
            dataset["format"]
        )

        if record_count == 0:
            raise ValueError("Source dataset contains no records")

        # Create date and batch partition folders
        ingestion_date = ingestion_time.strftime("%Y-%m-%d")

        destination_dir = (
            BRONZE_ROOT
            / name
            / f"ingestion_date={ingestion_date}"
            / f"batch_id={batch_id}"
        )

        destination_dir.mkdir(parents=True, exist_ok=True)

        # Preserve original source file
        destination_file = destination_dir / source_file.name

        shutil.copy2(source_file, destination_file)

        # Verify file integrity
        source_checksum = get_checksum(source_file)
        bronze_checksum = get_checksum(destination_file)

        if source_checksum != bronze_checksum:
            raise ValueError("SHA-256 checksum mismatch")

        # Create metadata sidecar
        metadata = {
            **result,
            "status": "SUCCESS",
            "record_count": record_count,
            "checksum_sha256": bronze_checksum,
            "bronze_file": str(
                destination_file.relative_to(PROJECT_ROOT)
            ),
            "file_size_bytes": destination_file.stat().st_size,
            "integrity_check": "PASSED"
        }

        metadata_file = destination_dir / "metadata.json"

        with metadata_file.open("w", encoding="utf-8") as file:
            json.dump(metadata, file, indent=2)

        result = metadata

    except Exception as error:
        result["error_message"] = str(error)

    write_audit(result)

    print(
        f"[{result['status']}] {name}: "
        f"{result['record_count']:,} records"
    )

    if result["error_message"]:
        print(f"  Error: {result['error_message']}")

    return result

def main():

    print("\n==========================================")
    print("SUPPLYCHAIN360 BRONZE INGESTION")
    print("==========================================")

    ingestion_time = datetime.now(timezone.utc)

    batch_id = (
        "BATCH_"
        + ingestion_time.strftime("%Y%m%d_%H%M%S")
        + "_"
        + uuid.uuid4().hex[:6].upper()
    )

    print(f"Batch ID: {batch_id}")
    print(f"Ingestion time: {ingestion_time.isoformat()}\n")

    results = []

    for dataset in DATASETS:
        result = ingest_dataset(
            dataset,
            batch_id,
            ingestion_time
        )

        results.append(result)

    successful = sum(
        1 for result in results
        if result["status"] == "SUCCESS"
    )

    failed = len(results) - successful

    total_records = sum(
        result["record_count"]
        for result in results
    )

    summary = {
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_time.isoformat(),
        "total_datasets": len(results),
        "successful_datasets": successful,
        "failed_datasets": failed,
        "total_records": total_records,
        "overall_status": (
            "SUCCESS" if failed == 0 else "PARTIAL_FAILURE"
        )
    }

    summary_file = BRONZE_ROOT / f"{batch_id}_summary.json"

    BRONZE_ROOT.mkdir(parents=True, exist_ok=True)

    with summary_file.open("w", encoding="utf-8") as file:
        json.dump(summary, file, indent=2)

    print("\n==========================================")
    print("BRONZE INGESTION SUMMARY")
    print("==========================================")
    print(json.dumps(summary, indent=2))

    if failed:
        raise SystemExit(1)

if __name__ == "__main__":
    main()