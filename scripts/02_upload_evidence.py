"""
IFTA Evidence Data Engineering Pipeline
Step 2: Upload Evidence Files to S3 Raw Zone

This script uploads your evidence files to the correct folders in the raw S3 bucket.
Run AFTER 01_setup_s3_iam.py

Usage:
    python 02_upload_evidence.py --fuel "path/to/Fuel Invoices.pdf" \
                                  --dist1 "path/to/Distance log 1.xlsx" \
                                  --dist2 "path/to/Distance log 2.pdf"
"""

import boto3
import json
import os
import sys
import hashlib
import argparse
from datetime import datetime, timezone

# Load config from previous step
with open("pipeline_config.json") as f:
    cfg = json.load(f)

RAW_BUCKET = cfg["RAW_BUCKET"]
KMS_KEY_ID = cfg["KMS_KEY_ID"]
AWS_REGION = cfg["AWS_REGION"]

s3 = boto3.client("s3", region_name=AWS_REGION)

def compute_sha256(filepath):
    """Compute SHA256 hash of a file for integrity verification."""
    sha256 = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            sha256.update(chunk)
    return sha256.hexdigest()

def upload_file(local_path, s3_key, description):
    """
    Upload a file to S3 with:
    - KMS encryption
    - SHA256 checksum metadata
    - Source tracking tags
    """
    print(f"\n  Uploading: {os.path.basename(local_path)}")
    print(f"  → s3://{RAW_BUCKET}/{s3_key}")

    file_size = os.path.getsize(local_path)
    file_hash = compute_sha256(local_path)
    ingest_ts  = datetime.now(timezone.utc).isoformat()

    # Upload with metadata for lineage tracking
    s3.upload_file(
        Filename=local_path,
        Bucket=RAW_BUCKET,
        Key=s3_key,
        ExtraArgs={
            # KMS encryption
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": KMS_KEY_ID,

            # Metadata for lineage / audit trail
            "Metadata": {
                "source-description":   description,
                "original-filename":    os.path.basename(local_path),
                "sha256-checksum":      file_hash,
                "file-size-bytes":      str(file_size),
                "ingest-timestamp":     ingest_ts,
                "ingest-pipeline":      "IFTA-DE-82347",
            }
        }
    )

    print(f"  ✅ Uploaded ({file_size:,} bytes)")
    print(f"     SHA256: {file_hash[:32]}...")
    print(f"     Ingested at: {ingest_ts}")

    return {
        "s3_key":         s3_key,
        "original_file":  os.path.basename(local_path),
        "sha256":         file_hash,
        "size_bytes":     file_size,
        "ingested_at":    ingest_ts,
        "s3_uri":         f"s3://{RAW_BUCKET}/{s3_key}"
    }

def main():
    parser = argparse.ArgumentParser(description="Upload IFTA evidence files to S3 raw zone")
    parser.add_argument("--fuel",  required=True, help="Path to Fuel Invoices PDF")
    parser.add_argument("--dist1", required=True, help="Path to Distance Log 1 XLSX")
    parser.add_argument("--dist2", required=True, help="Path to Distance Log 2 PDF")
    args = parser.parse_args()

    # Validate files exist
    for arg_name, filepath in [("--fuel", args.fuel), ("--dist1", args.dist1), ("--dist2", args.dist2)]:
        if not os.path.exists(filepath):
            print(f"❌ File not found ({arg_name}): {filepath}")
            sys.exit(1)

    print("="*60)
    print("IFTA Evidence Ingestion — Upload to S3 Raw Zone")
    print("="*60)

    # Upload each file to the appropriate folder
    ingest_manifest = []

    result = upload_file(
        local_path=args.fuel,
        s3_key="fuel-invoices/Fuel_Invoices.pdf",
        description="Scanned fuel invoices - 11 receipts from multiple vendors"
    )
    ingest_manifest.append(result)

    result = upload_file(
        local_path=args.dist1,
        s3_key="distance-logs/excel/Distance_Log_1.xlsx",
        description="Structured distance log - Excel format with odometer readings"
    )
    ingest_manifest.append(result)

    result = upload_file(
        local_path=args.dist2,
        s3_key="distance-logs/pdf/Distance_Log_2.pdf",
        description="IFTA-format distance log - PDF with jurisdiction splits"
    )
    ingest_manifest.append(result)

    # Save ingest manifest for lineage tracking
    manifest_key = f"lineage/ingest_manifest_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    manifest_json = json.dumps(ingest_manifest, indent=2)
    s3.put_object(
        Bucket=RAW_BUCKET,
        Key=manifest_key,
        Body=manifest_json.encode("utf-8"),
        ServerSideEncryption="aws:kms",
        SSEKMSKeyId=KMS_KEY_ID,
        ContentType="application/json"
    )
    print(f"\n  ✅ Ingest manifest saved: s3://{RAW_BUCKET}/{manifest_key}")

    print("\n" + "="*60)
    print("✅ ALL FILES UPLOADED TO RAW ZONE")
    print("="*60)
    print("\nFiles in raw zone:")
    for item in ingest_manifest:
        print(f"  • {item['s3_uri']}")

    # Also save manifest path to config for next step
    cfg["INGEST_MANIFEST_KEY"] = manifest_key
    with open("pipeline_config.json", "w") as f:
        json.dump(cfg, f, indent=2)

    print("\nNext step: Run 03_extract_textract.py")

if __name__ == "__main__":
    main()
