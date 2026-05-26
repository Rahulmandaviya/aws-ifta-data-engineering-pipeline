"""
IFTA Evidence Data Engineering Pipeline
Step 4: Process Distance Logs (Excel + Scanned PDF)

This script handles BOTH distance log formats:
  - Distance Log 1 (Excel): Direct parsing with openpyxl
  - Distance Log 2 (PDF):   Textract table extraction

For each record:
  - Normalizes date formats
  - Validates odometer continuity
  - Flags data quality issues (DQ codes)
  - Maps locations to IFTA jurisdictions
  - Saves normalized JSON to processed zone

Run AFTER 03_extract_textract.py
Requirements: pip install boto3 openpyxl
"""

import boto3
import json
import re
import io
import hashlib
from datetime import datetime, timezone, date
from openpyxl import load_workbook

# Load config
with open("pipeline_config.json") as f:
    cfg = json.load(f)

AWS_REGION       = cfg["AWS_REGION"]
RAW_BUCKET       = cfg["RAW_BUCKET"]
PROCESSED_BUCKET = cfg["PROCESSED_BUCKET"]
KMS_KEY_ID       = cfg["KMS_KEY_ID"]

session = boto3.Session(
    profile_name="default",
    region_name="us-east-1"
)

s3 = session.client("s3")
textract = session.client("textract")

print("S3 REGION:", s3.meta.region_name)
print("TEXTRACT REGION:", textract.meta.region_name)

# ── JURISDICTION MAPPING ───────────────────────────────────────────────────────
# Maps city/location names to IFTA jurisdiction codes
JURISDICTION_MAP = {
    # Alberta
    "NISKU": "AB", "NISKU, AB": "AB", "EDMONTON": "AB", "EDMANTON": "AB",  # typo
    "RED DEER": "AB", "CALGARY": "AB", "GRANDE PRAIRIE": "AB",
    "GRANDE PRAIRIE, AB": "AB", "FORT ST. JHON": "AB",  # ambiguous - near BC border
    "HANNA": "AB", "CONSORT": "AB", "CONSART": "AB",    # typo
    "VALLEYVIEW": "AB", "CLAIRMONT": "AB", "WHITECOURT": "AB",
    "HINTON": "AB", "BROOKS": "AB",

    # British Columbia
    "KELOWNA": "BC", "KELOWNA, BC": "BC", "ABBOTSFORD": "BC",
    "ABBOTSFORD, BC": "BC", "VALEMOUNT": "BC", "HOPE": "BC",
    "SURREY": "BC", "PRINCE GEORGE": "BC", "PRINCE GEORGE, BC": "BC",
    "KAMLOOPS": "BC", "CHETWYND": "BC", "CHETWYND, BC": "BC",
    "WILLIAMS LAKE": "BC", "FORT ST. JOHN": "BC",
    "LANGLEY": "BC", "LANGLEY, BC": "BC", "LANKEY": "BC",   # typo
    "BURNABY": "BC", "BURNABY, BC": "BC", "BARRIERE": "BC",
    "COLDSTREAM": "BC",

    # Saskatchewan
    "SASKATOON": "SK", "REGINA": "SK", "PRINCE ALBERT": "SK",

    # Manitoba
    "WINNIPEG": "MB", "BRANDON": "MB",

    # Ontario
    "BARRIE": "ON", "BARRIE, ON": "ON", "WILLOWDALE": "ON",
    "WILLOWDALE, ON": "ON", "CALEDON": "ON", "TORONTO": "ON",
    "KINGSTON": "ON", "SUDBURY": "ON", "THUNDER BAY": "ON",

    # Quebec
    # (no QC locations in this dataset)

    # Yukon
    # (no YT locations in this dataset)
}

LOCATION_TYPO_CORRECTIONS = {
    "EDMANTON":  "Edmonton",
    "CONSART":   "Consort",
    "LANKEY":    "Langley",
    "SSHELL":    "Shell",
}

def normalize_date(raw_date):
    """
    Normalize dates from various formats to ISO 8601 (YYYY-MM-DD).
    Flags but preserves the original if parsing fails.
    """
    if raw_date is None:
        return None, "DQ_MISSING_DATE"

    if isinstance(raw_date, (datetime, date)):
        return raw_date.strftime("%Y-%m-%d"), None

    raw_str = str(raw_date).strip()
    if not raw_str or raw_str.lower() == "none":
        return None, "DQ_MISSING_DATE"

    # Try multiple date formats
    formats = [
        "%Y-%m-%d",       # 2022-08-10
        "%d/%m/%y",       # 02/05/22
        "%d-%m-%Y",       # 10-08-2022
        "%b %d %Y",       # Jan 7 2023
        "%B %d %Y",       # January 7 2023
        "%m/%d/%Y",       # 08/10/2022
        "%Y/%m/%d",       # 2022/08/10
        "%d/%m/%Y",       # 02/05/2022
        "%m-%d-%Y",       # 08-10-2022
        "%-d/%-m/%y",     # 2/5/22
    ]

    for fmt in formats:
        try:
            dt = datetime.strptime(raw_str.replace(",", ""), fmt)
            return dt.strftime("%Y-%m-%d"), None
        except ValueError:
            continue

    return raw_str, "DQ_DATE_FORMAT_UNRECOGNIZED"

def check_formula_string(value):
    """Detect Excel formula strings stored as text — a key DQ issue in this dataset."""
    if isinstance(value, str) and value.strip().startswith("="):
        return True
    return False

def get_jurisdiction(location_str):
    """Look up IFTA jurisdiction code for a location string."""
    if not location_str:
        return None
    clean = location_str.upper().strip()
    # Try full string first, then first word
    if clean in JURISDICTION_MAP:
        return JURISDICTION_MAP[clean]
    first_word = clean.split(",")[0].strip()
    return JURISDICTION_MAP.get(first_word)

# ── EXCEL DISTANCE LOG ─────────────────────────────────────────────────────────
def process_excel_log():
    """
    Process Distance Log 1 (Excel format).
    Downloads from S3, parses with openpyxl, normalizes, applies DQ checks.
    """
    print("\n[Processing Distance Log 1 — Excel]")

    # Download from S3 to memory
    obj = s3.get_object(Bucket=RAW_BUCKET, Key="distance-logs/excel/Distance log 1.xlsx")
    wb  = load_workbook(io.BytesIO(obj["Body"].read()), data_only=False)
    ws  = wb.active

    records = []
    prev_end_odometer = None
    row_number = 0

    for row in ws.iter_rows(min_row=2, values_only=False):
        row_number += 1
        # Get cell values (use .value for data_only=False to catch formulas)
        raw_origin      = row[0].value if row[0].value else None
        raw_dest        = row[1].value if row[1].value else None
        raw_start_odo   = row[2].value if row[2].value else None
        raw_end_odo     = row[3].value if row[3].value else None
        raw_distance    = row[4].value if row[4].value else None
        raw_date        = row[5].value if row[5].value else None

        # Skip empty rows
        if not raw_origin and not raw_dest:
            continue

        dq_flags = []
        record   = {
            "trip_id":         f"TRP-XLSX-{row_number:03d}",
            "source_file_ref": "distance-logs/excel/Distance log 1.xlsx",
            "row_ref":         f"row_{row_number + 1}",
            "extraction_method": "DIRECT_EXCEL",
            "extracted_at":    datetime.now(timezone.utc).isoformat(),
        }

        # Origin / Destination — check for typos
        origin_clean = str(raw_origin).strip() if raw_origin else None
        dest_clean   = str(raw_dest).strip()   if raw_dest   else None

        for typo, correction in LOCATION_TYPO_CORRECTIONS.items():
            if origin_clean and typo.upper() in origin_clean.upper():
                dq_flags.append(f"DQ_LOCATION_TYPO_CORRECTED:{origin_clean}→{correction}")
                origin_clean = re.sub(typo, correction, origin_clean, flags=re.IGNORECASE)
            if dest_clean and typo.upper() in dest_clean.upper():
                dq_flags.append(f"DQ_LOCATION_TYPO_CORRECTED:{dest_clean}→{correction}")
                dest_clean = re.sub(typo, correction, dest_clean, flags=re.IGNORECASE)

        record["origin"]               = origin_clean
        record["destination"]          = dest_clean
        record["origin_jurisdiction"]  = get_jurisdiction(origin_clean)
        record["dest_jurisdiction"]    = get_jurisdiction(dest_clean)

        # Odometer — check for formula strings (KEY DQ ISSUE)
        if check_formula_string(raw_end_odo):
            record["end_odometer_raw"]  = str(raw_end_odo)
            record["end_odometer"]      = None
            dq_flags.append("DQ_FORMULA_AS_TEXT")
        else:
            try:
                record["end_odometer"] = int(float(str(raw_end_odo))) if raw_end_odo else None
            except (ValueError, TypeError):
                record["end_odometer"] = None
                dq_flags.append("DQ_ODOMETER_NOT_NUMERIC")

        try:
            record["start_odometer"] = int(float(str(raw_start_odo))) if raw_start_odo else None
        except (ValueError, TypeError):
            record["start_odometer"] = None

        # Distance
        try:
            record["distance_km"] = float(str(raw_distance).replace(",", "")) if raw_distance else None
        except (ValueError, TypeError):
            record["distance_km"] = None
            dq_flags.append("DQ_DISTANCE_NOT_NUMERIC")

        # Validate odometer continuity
        if (record.get("start_odometer") and record.get("end_odometer") and
                record["start_odometer"] >= record["end_odometer"]):
            dq_flags.append("DQ_ODOMETER_SEQUENCE_ERROR")

        if (record.get("start_odometer") and record.get("distance_km") and
                record.get("end_odometer")):
            implied_dist = record["end_odometer"] - record["start_odometer"]
            if abs(implied_dist - record["distance_km"]) > 5:  # 5km tolerance
                dq_flags.append(f"DQ_DISTANCE_MISMATCH:odometer_implies_{implied_dist}km")

        # Odometer chain check (should match previous row's end)
        if prev_end_odometer and record.get("start_odometer"):
            if record["start_odometer"] != prev_end_odometer:
                dq_flags.append(
                    f"DQ_ODOMETER_CHAIN_BREAK:expected_{prev_end_odometer}_got_{record['start_odometer']}"
                )
        if record.get("end_odometer"):
            prev_end_odometer = record["end_odometer"]

        # Date normalization
        norm_date, date_flag = normalize_date(raw_date)
        record["trip_date"] = norm_date
        if date_flag:
            dq_flags.append(date_flag)

        record["dq_flags"]          = "|".join(dq_flags) if dq_flags else ""
        record["confidence_score"]  = 1.0 if not dq_flags else 0.75
        records.append(record)
        print(f"  Row {row_number:2d}: {origin_clean} → {dest_clean} | {record.get('distance_km','?')} km | flags: {record['dq_flags'] or 'None'}")

    return records

# ── PDF DISTANCE LOG ───────────────────────────────────────────────────────────
def process_pdf_log():
    """
    Process Distance Log 2 (scanned PDF with jurisdiction splits).
    Uses Textract TABLE extraction.
    """
    import time
    print("\n[Processing Distance Log 2 — Scanned PDF]")

    pdf_key = "distance-logs/pdf/Distance_Log_2.pdf"
    print("DEBUG PDF KEY:", pdf_key)

    resp = s3.head_object(
    Bucket=RAW_BUCKET,
    Key=pdf_key
    )

    print("PDF FOUND:", resp["ContentLength"])
    resp = textract.start_document_analysis(
    DocumentLocation={
        "S3Object": {
            "Bucket": RAW_BUCKET,
            "Name": pdf_key
        }
    },
    FeatureTypes=["TABLES"],
    JobTag="distance-log-processing"
    )
    job_id = resp["JobId"]
    print(f"  Textract job: {job_id}")

    # Wait for completion
    while True:
        result = textract.get_document_analysis(JobId=job_id)
        if result["JobStatus"] == "SUCCEEDED":
            break
        elif result["JobStatus"] == "FAILED":
            raise Exception("Textract failed on Distance_Log_2")
        time.sleep(10)
        print("  ... waiting for Textract...")

    # Collect all blocks
    all_blocks = result["Blocks"]
    next_token = result.get("NextToken")
    while next_token:
        r2 = textract.get_document_analysis(JobId=job_id, NextToken=next_token)
        all_blocks.extend(r2["Blocks"])
        next_token = r2.get("NextToken")

    # Extract table rows from Textract output
    block_map = {b["Id"]: b for b in all_blocks}
    records   = []
    seen_hashes = set()  # For duplicate detection

    # Process each table (one per page)
    tables = [b for b in all_blocks if b["BlockType"] == "TABLE"]
    print(f"  Found {len(tables)} tables across all pages")

    row_counter = 0
    for table in tables:
        # Get cells
        cells = {}
        for rel in table.get("Relationships", []):
            if rel["Type"] == "CHILD":
                for cid in rel["Ids"]:
                    cell = block_map.get(cid, {})
                    if cell.get("BlockType") == "CELL":
                        r, c = cell.get("RowIndex", 0), cell.get("ColumnIndex", 0)
                        text = " ".join(
                            block_map[wid]["Text"]
                            for wrel in cell.get("Relationships", [])
                            if wrel["Type"] == "CHILD"
                            for wid in wrel["Ids"]
                            if block_map.get(wid, {}).get("BlockType") == "WORD"
                        ).strip()
                        cells[(r, c)] = text

        # Expected columns: DATE, START KM, STARTING POINT, DESTINATION,
        # END KM, TOTAL KM, AB KMs, BC KMs, SK KMs, MB KMs, ON KMs, QC KMs, YT KMs
        max_row = max((r for r, c in cells), default=1)
        for row_idx in range(2, max_row + 1):  # Skip header row
            row_counter += 1
            raw_date   = cells.get((row_idx, 1), "")
            start_km   = cells.get((row_idx, 2), "")
            origin     = cells.get((row_idx, 3), "")
            dest       = cells.get((row_idx, 4), "")
            end_km     = cells.get((row_idx, 5), "")
            total_km   = cells.get((row_idx, 6), "")
            ab_km      = cells.get((row_idx, 7), "")
            bc_km      = cells.get((row_idx, 8), "")
            sk_km      = cells.get((row_idx, 9), "")
            mb_km      = cells.get((row_idx, 10), "")
            on_km      = cells.get((row_idx, 11), "")
            qc_km      = cells.get((row_idx, 12), "")
            yt_km      = cells.get((row_idx, 13), "")

            if not raw_date and not origin:
                continue

            dq_flags = []

            # Duplicate detection by content hash
            row_content = f"{raw_date}|{origin}|{dest}|{total_km}"
            row_hash    = hashlib.md5(row_content.encode()).hexdigest()
            if row_hash in seen_hashes:
                dq_flags.append("DQ_DUPLICATE_ROW")
            seen_hashes.add(row_hash)

            # Date normalization
            norm_date, date_flag = normalize_date(raw_date)
            if date_flag:
                dq_flags.append(date_flag)

            def safe_int(val):
                try: return int(str(val).replace(",", "").replace(" ", ""))
                except: return None

            record = {
                "trip_id":            f"TRP-PDF-{row_counter:03d}",
                "trip_date":          norm_date,
                "origin":             origin.strip() or None,
                "destination":        dest.strip()   or None,
                "start_odometer":     safe_int(start_km),
                "end_odometer":       safe_int(end_km),
                "distance_km":        safe_int(total_km),
                "ab_km":              safe_int(ab_km)  or 0,
                "bc_km":              safe_int(bc_km)  or 0,
                "sk_km":              safe_int(sk_km)  or 0,
                "mb_km":              safe_int(mb_km)  or 0,
                "on_km":              safe_int(on_km)  or 0,
                "qc_km":              safe_int(qc_km)  or 0,
                "yt_km":              safe_int(yt_km)  or 0,
                "source_file_ref":    pdf_key,
                "page_ref":           f"table_{tables.index(table)+1}_row_{row_idx}",
                "extraction_method":  "TEXTRACT_TABLE",
                "extracted_at":       datetime.now(timezone.utc).isoformat(),
            }

            # Validate jurisdiction km sum
            jurisdiction_total = sum([
                record["ab_km"], record["bc_km"], record["sk_km"],
                record["mb_km"], record["on_km"], record["qc_km"], record["yt_km"]
            ])
            if record["distance_km"] and jurisdiction_total > 0:
                diff = abs(jurisdiction_total - record["distance_km"])
                if diff > 10:
                    dq_flags.append(
                        f"DQ_JURISDICTION_SUM_MISMATCH:jur_total={jurisdiction_total}_vs_total={record['distance_km']}"
                    )

            record["dq_flags"]         = "|".join(dq_flags) if dq_flags else ""
            record["confidence_score"] = 0.85 if not dq_flags else 0.65
            records.append(record)

    print(f"  ✅ Extracted {len(records)} trip records from PDF log")
    dq_count = sum(1 for r in records if r.get("dq_flags"))
    print(f"  Records with DQ flags: {dq_count}")
    return records

# ── MAIN ───────────────────────────────────────────────────────────────────────
def main():
    print("="*60)
    print("Step 4: Process Distance Logs")
    print("="*60)

    excel_records = process_excel_log()
    pdf_records   = process_pdf_log()

    # Save Excel results
    excel_output = {
        "source_file":   "distance-logs/excel/Distance log 1.xlsx",
        "extracted_at":  datetime.now(timezone.utc).isoformat(),
        "total_records": len(excel_records),
        "dq_count":      sum(1 for r in excel_records if r.get("dq_flags")),
        "records":       excel_records
    }
    s3.put_object(
        Bucket=PROCESSED_BUCKET,
        Key="distance-logs/parsed-json/distance_log_1_excel.json",
        Body=json.dumps(excel_output, indent=2, default=str).encode("utf-8"),
        ContentType="application/json"
    )

    # Save PDF results
    pdf_output = {
        "source_file":   "distance-logs/pdf/Distance_Log_2.pdf",
        "extracted_at":  datetime.now(timezone.utc).isoformat(),
        "total_records": len(pdf_records),
        "dq_count":      sum(1 for r in pdf_records if r.get("dq_flags")),
        "records":       pdf_records
    }
    s3.put_object(
        Bucket=PROCESSED_BUCKET,
        Key="distance-logs/parsed-json/distance_log_2_pdf.json",
        Body=json.dumps(pdf_output, indent=2, default=str).encode("utf-8"),
        ContentType="application/json"
    )

    print(f"\n{'='*60}")
    print(f"✅ Distance log processing complete")
    print(f"{'='*60}")
    print(f"  Excel records: {len(excel_records)}")
    print(f"  PDF records:   {len(pdf_records)}")
    print("\nNext step: Run 05_glue_normalize.py")

if __name__ == "__main__":
    main()
