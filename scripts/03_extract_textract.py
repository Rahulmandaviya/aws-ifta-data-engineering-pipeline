"""
IFTA Evidence Data Engineering Pipeline
Step 3: Extract Data from Fuel Invoices using Amazon Textract

This script:
  1. Calls Textract on the fuel invoices PDF (each page = one receipt)
  2. Extracts structured fields with confidence scores
  3. Applies IFTA-specific field mapping
  4. Flags data quality issues (DQ codes)
  5. Saves results as JSON to the processed S3 zone

Run AFTER 02_upload_evidence.py
"""

import boto3
import json
import time
import re
from datetime import datetime, timezone

# Load config
with open("pipeline_config.json") as f:
    cfg = json.load(f)

AWS_REGION       = "us-east-1"
RAW_BUCKET       = cfg["RAW_BUCKET"]
PROCESSED_BUCKET = cfg["PROCESSED_BUCKET"]
KMS_KEY_ID       = cfg["KMS_KEY_ID"]

textract = boto3.client("textract", region_name="us-east-1")
s3       = boto3.client("s3",       region_name="us-east-1")

# ── FIELD MAPPING ──────────────────────────────────────────────────────────────
# Maps various label formats found on receipts → standard field names
FUEL_FIELD_MAP = {
    # Transaction identifiers
    "TRANS #":      "transaction_number",
    "TRANS#":       "transaction_number",
    "INVOICE NO":   "invoice_number",
    "REF #":        "reference_number",
    "AUTH #":       "auth_number",

    # Date/time
    "DATE":         "transaction_date",
    "TIME":         "transaction_time",

    # Fuel details
    "PRODUCT":      "fuel_type",
    "GRADE":        "fuel_type",
    "LITRES":       "litres_purchased",
    "LITERS":       "litres_purchased",   # Some receipts use US spelling
    "LITRES:":      "litres_purchased",
    "PRICE/L":      "price_per_litre",
    "PRICE/LITRE":  "price_per_litre",
    "FUEL SALE":    "total_cost",
    "FUEL SALES":   "total_cost",
    "TOTAL":        "total_cost",
    "TOTAL FUEL":   "total_cost",

    # Tax
    "GST":          "gst_amount",
    "HST":          "hst_amount",
    "PST":          "pst_amount",
    "FHST":         "fhst_number",
    "PHST":         "phst_number",

    # Payment
    "TYPE":         "payment_method",
    "ACCT":         "payment_account",

    # Vehicle
    "UNIT #":       "unit_number",
    "ODOMETER":     "odometer_reading",

    # Site
    "SITE ID":      "site_id",
    "PUMP #":       "pump_number",
    "PUMP NO.":     "pump_number",
}

# Known vendor patterns for header extraction
VENDOR_PATTERNS = {
    "UFA":              {"name": "UFA", "fuel_type_default": "Diesel"},
    "COSTCO":           {"name": "Costco Wholesale"},
    "PETRO-CANADA":     {"name": "Petro-Canada"},
    "PETRO CANADA":     {"name": "Petro-Canada"},
    "ESSO":             {"name": "Esso"},
    "SHELL CANADA":     {"name": "Shell Canada"},
    "SSHELL CANADA":    {"name": "Shell Canada"},   # OCR typo variant
    "NORTHGATE":        {"name": "Northgate"},
}

# ── DQ FLAGS ───────────────────────────────────────────────────────────────────
def check_dq_flags(record):
    """
    Returns a list of data quality flag codes for a record.
    We FLAG but do NOT silently fix.
    """
    flags = []

    if not record.get("transaction_date"):
        flags.append("DQ_MISSING_DATE")
    if not record.get("litres_purchased"):
        flags.append("DQ_MISSING_LITRES")
    if not record.get("price_per_litre"):
        flags.append("DQ_MISSING_PRICE")
    if not record.get("total_cost"):
        flags.append("DQ_MISSING_TOTAL")
    if not record.get("unit_number"):
        flags.append("DQ_MISSING_UNIT_NUMBER")
    if not record.get("odometer_reading"):
        flags.append("DQ_MISSING_ODOMETER")
    if not record.get("vendor_name"):
        flags.append("DQ_MISSING_VENDOR")
    if not record.get("city"):
        flags.append("DQ_MISSING_LOCATION")

    # Validate litres is a reasonable number
    try:
        litres = float(str(record.get("litres_purchased", "0")).replace(",", ""))
        if litres > 1000:
            flags.append("DQ_IMPLAUSIBLE_LITRES_HIGH")
        elif litres < 1:
            flags.append("DQ_IMPLAUSIBLE_LITRES_LOW")
    except (ValueError, TypeError):
        if record.get("litres_purchased"):
            flags.append("DQ_LITRES_NOT_NUMERIC")

    # Check for pre-auth (final amount may differ)
    notes = record.get("_raw_text", "").upper()
    if "PREAUTH" in notes or "PRE-AUTH" in notes or "PRE AUTH" in notes:
        flags.append("DQ_PREAUTH_ONLY")

    return flags

# ── TEXTRACT PROCESSING ─────────────────────────────────────────────────────────
def start_textract_job(s3_key):
    """
    Starts an asynchronous Textract document analysis job.
    Textract can handle multi-page PDFs automatically.
    """
    print(f"  Starting Textract job for: {s3_key}")
    response = textract.start_document_analysis(
        DocumentLocation={
            "S3Object": {
                "Bucket": RAW_BUCKET,
                "Name":   s3_key
            }
        },
        FeatureTypes=["FORMS", "TABLES"]  # FORMS extracts key-value pairs, TABLES for structured data
    )
    job_id = response["JobId"]
    print(f"  Job ID: {job_id}")
    return job_id

def wait_for_textract(job_id, max_wait_seconds=300):
    """
    Polls Textract until the job is complete.
    Returns all pages of results.
    """
    print(f"  Waiting for Textract job {job_id}...")
    elapsed = 0

    while elapsed < max_wait_seconds:
        response = textract.get_document_analysis(JobId=job_id)
        status = response["JobStatus"]

        if status == "SUCCEEDED":
            print(f"  ✅ Textract job succeeded")
            # Collect all pages (Textract paginates large documents)
            all_blocks = response["Blocks"]
            next_token = response.get("NextToken")
            while next_token:
                page_response = textract.get_document_analysis(
                    JobId=job_id, NextToken=next_token
                )
                all_blocks.extend(page_response["Blocks"])
                next_token = page_response.get("NextToken")
            return all_blocks

        elif status == "FAILED":
            raise Exception(f"Textract job failed: {response.get('StatusMessage', 'Unknown error')}")

        else:  # IN_PROGRESS
            time.sleep(10)
            elapsed += 10
            print(f"  ... still processing ({elapsed}s elapsed)")

    raise TimeoutError(f"Textract job timed out after {max_wait_seconds}s")

def extract_key_value_pairs(blocks):
    """
    Textract returns 'blocks'. KEY_VALUE_SET blocks contain form fields.
    This function reconstructs key→value pairs with confidence scores.
    """
    # Build index of block IDs
    block_map = {b["Id"]: b for b in blocks}

    key_value_pairs = []

    for block in blocks:
        if block["BlockType"] == "KEY_VALUE_SET" and "KEY" in block.get("EntityTypes", []):
            # Extract the key text
            key_text = ""
            key_conf = block.get("Confidence", 0)
            for rel in block.get("Relationships", []):
                if rel["Type"] == "CHILD":
                    for child_id in rel["Ids"]:
                        child = block_map.get(child_id, {})
                        if child.get("BlockType") == "WORD":
                            key_text += child.get("Text", "") + " "

            # Find the associated value
            value_text = ""
            value_conf = 0
            for rel in block.get("Relationships", []):
                if rel["Type"] == "VALUE":
                    for val_id in rel["Ids"]:
                        val_block = block_map.get(val_id, {})
                        value_conf = val_block.get("Confidence", 0)
                        for val_rel in val_block.get("Relationships", []):
                            if val_rel["Type"] == "CHILD":
                                for wid in val_rel["Ids"]:
                                    w = block_map.get(wid, {})
                                    if w.get("BlockType") == "WORD":
                                        value_text += w.get("Text", "") + " "

            key_text   = key_text.strip()
            value_text = value_text.strip()
            # Average of key + value confidence
            avg_conf   = (key_conf + value_conf) / 2 / 100.0

            if key_text:
                key_value_pairs.append({
                    "raw_key":   key_text,
                    "raw_value": value_text,
                    "confidence": round(avg_conf, 4)
                })

    return key_value_pairs

def parse_receipt_page(blocks, page_number, source_key):
    """
    Parse one page of Textract output into a structured fuel receipt record.
    """
    kv_pairs = extract_key_value_pairs(blocks)

    # Collect all text on the page for vendor identification
    all_text = " ".join(
        b.get("Text", "") for b in blocks
        if b.get("BlockType") == "WORD"
    ).upper()

    # Identify vendor from header text
    vendor_name = None
    for pattern, info in VENDOR_PATTERNS.items():
        if pattern in all_text:
            vendor_name = info["name"]
            break

    # Extract city/province from known address patterns
    city, province = extract_location(all_text)

    # Map extracted key-value pairs to standard fields
    record = {
        "fuel_purchase_id":   f"FP-{page_number:03d}",
        "vendor_name":        vendor_name,
        "city":               city,
        "province":           province,
        "source_file_ref":    source_key,
        "page_ref":           f"page_{page_number}",
        "extraction_method":  "TEXTRACT_FORM",
        "extracted_at":       datetime.now(timezone.utc).isoformat(),
    }

    # Track min confidence across all extracted fields
    confidence_scores = []

    for kv in kv_pairs:
        raw_key_upper = kv["raw_key"].upper().strip(":").strip()

        # Try exact match first, then partial match
        std_field = FUEL_FIELD_MAP.get(raw_key_upper)
        if not std_field:
            for pattern, field in FUEL_FIELD_MAP.items():
                if raw_key_upper.startswith(pattern):
                    std_field = field
                    break

        if std_field and kv["raw_value"]:
            record[std_field]  = kv["raw_value"]
            confidence_scores.append(kv["confidence"])

    # Overall confidence = average of all field confidences
    record["confidence_score"] = round(
        sum(confidence_scores) / len(confidence_scores), 4
    ) if confidence_scores else 0.0

    # Run DQ checks
    record["_raw_text"] = all_text[:500]  # Keep first 500 chars for DQ analysis
    dq_flags = check_dq_flags(record)
    record["dq_flags"]    = "|".join(dq_flags) if dq_flags else ""
    record["dq_reviewed"] = False
    del record["_raw_text"]  # Remove raw text from final record

    return record

def extract_location(text):
    """
    Try to extract city and province from receipt text.
    Looks for known patterns like "HANNA, AB" or "WINNIPEG, MB R3K"
    """
    # Known city-province pairs from our receipts
    known_locations = {
        "HANNA": ("Hanna", "AB"),
        "CONSORT": ("Consort", "AB"),
        "WINNIPEG": ("Winnipeg", "MB"),
        "WILLOWDALE": ("Willowdale", "ON"),
        "BARRIE": ("Barrie", "ON"),
        "CALEDON": ("Caledon", "ON"),
        "RED DEER": ("Red Deer", "AB"),
        "EDMONTON": ("Edmonton", "AB"),
        "KELOWNA": ("Kelowna", "BC"),
        "LANGLEY": ("Langley", "BC"),
        "LANKEY": ("Langley", "BC"),   # OCR typo
        "BURNABY": ("Burnaby", "BC"),
    }
    for pattern, (city, province) in known_locations.items():
        if pattern in text:
            return city, province

    # Try regex: "CITY, PROVINCE"
    match = re.search(r"([A-Z][A-Z\s]+),\s*([A-Z]{2})", text)
    if match:
        return match.group(1).strip().title(), match.group(2)

    return None, None

# ── MAIN ───────────────────────────────────────────────────────────────────────
def process_fuel_invoices():
    fuel_s3_key = "fuel-invoices/Fuel Invoices.pdf"

    print("="*60)
    print("Step 3: Textract Extraction — Fuel Invoices")
    print("="*60)

    # Start async Textract job
    print("DEBUG BUCKET:", RAW_BUCKET)
    print("DEBUG KEY:", fuel_s3_key)

    resp = s3.head_object(
    Bucket=RAW_BUCKET,
    Key=fuel_s3_key
    )

    print("OBJECT FOUND:", resp["ContentLength"]) 

    job_id = start_textract_job(fuel_s3_key)
    all_blocks = wait_for_textract(job_id)

    # Group blocks by page number
    pages = {}
    for block in all_blocks:
        page_num = block.get("Page", 1)
        pages.setdefault(page_num, []).append(block)

    print(f"\n  Detected {len(pages)} pages in the PDF")

    all_records = []
    for page_num, page_blocks in sorted(pages.items()):
        print(f"\n  Processing page {page_num}...")
        try:
            record = parse_receipt_page(page_blocks, page_num, fuel_s3_key)
            all_records.append(record)

            flags_display = record["dq_flags"] or "None"
            print(f"    Vendor:     {record.get('vendor_name', 'UNKNOWN')}")
            print(f"    Date:       {record.get('transaction_date', 'MISSING')}")
            print(f"    Litres:     {record.get('litres_purchased', 'MISSING')}")
            print(f"    Confidence: {record['confidence_score']:.2%}")
            print(f"    DQ Flags:   {flags_display}")

        except Exception as e:
            print(f"    ❌ Error processing page {page_num}: {e}")
            all_records.append({
                "fuel_purchase_id":  f"FP-{page_num:03d}",
                "source_file_ref":   fuel_s3_key,
                "page_ref":          f"page_{page_num}",
                "dq_flags":          "DQ_EXTRACTION_ERROR",
                "error_message":     str(e),
                "confidence_score":  0.0,
            })

    # Save to processed zone
    output = {
        "extraction_job_id":   job_id,
        "source_file":         fuel_s3_key,
        "extracted_at":        datetime.now(timezone.utc).isoformat(),
        "total_pages":         len(pages),
        "total_records":       len(all_records),
        "records_with_dq":     sum(1 for r in all_records if r.get("dq_flags")),
        "records":             all_records
    }

    output_key = "fuel-invoices/textract-json/fuel_invoices_extracted.json"
    s3.put_object(
    Bucket=PROCESSED_BUCKET,
    Key=output_key,
    Body=json.dumps(output, indent=2).encode("utf-8"),
    ContentType="application/json"
    )

    print(f"\n{'='*60}")
    print(f"✅ Extraction complete")
    print(f"{'='*60}")
    print(f"  Records extracted:     {len(all_records)}")
    print(f"  Records with DQ flags: {output['records_with_dq']}")
    print(f"  Output: s3://{PROCESSED_BUCKET}/{output_key}")
    print("\nNext step: Run 04_process_distance_logs.py")

    cfg["FUEL_EXTRACTION_KEY"] = output_key
    with open("pipeline_config.json", "w") as f:
        json.dump(cfg, f, indent=2)

if __name__ == "__main__":
    process_fuel_invoices()
