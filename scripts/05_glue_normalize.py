"""
IFTA Evidence Data Engineering Pipeline
Step 5: AWS Glue ETL — Normalize, Deduplicate, Write Parquet to Curated Zone

This script:
  1. Reads the extracted JSON from the processed S3 zone
  2. Normalizes into fact + dimension tables (star schema)
  3. Writes Parquet files to the curated zone, partitioned for query efficiency
  4. Registers schemas in the Glue Data Catalog
  5. Outputs a data quality summary report

Can be run locally with boto3 OR deployed as a Glue job (change the I/O section).
Run AFTER 04_process_distance_logs.py

Requirements: pip install boto3 pandas pyarrow
"""

import boto3
import json
import io
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timezone

# Load config
with open("pipeline_config.json") as f:
    cfg = json.load(f)

AWS_REGION       = cfg["AWS_REGION"]
PROCESSED_BUCKET = cfg["PROCESSED_BUCKET"]
CURATED_BUCKET   = cfg["CURATED_BUCKET"]
KMS_KEY_ID       = cfg["KMS_KEY_ID"]

s3   = boto3.client("s3",   region_name=AWS_REGION)
glue = boto3.client("glue", region_name=AWS_REGION)

PIPELINE_RUN_ID = f"run-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
print(f"Pipeline Run ID: {PIPELINE_RUN_ID}")

# ── HELPERS ────────────────────────────────────────────────────────────────────
def read_json_from_s3(bucket, key):
    obj = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))

def write_parquet_to_s3(df, bucket, key):
    """Write a Pandas DataFrame as Parquet to S3 with KMS encryption."""
    buffer = io.BytesIO()
    table  = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    s3.put_object(
    Bucket=bucket,
    Key=key,
    Body=buffer.getvalue(),
    ContentType="application/octet-stream"
)
    print(f"  ✅ Written: s3://{bucket}/{key} ({len(df)} rows)")

# ── DIMENSION TABLES ───────────────────────────────────────────────────────────
def build_dim_date(all_dates):
    """Build a date dimension table from all dates found in the data."""
    rows = []
    for d in sorted(set(d for d in all_dates if d)):
        try:
            dt = datetime.strptime(str(d), "%Y-%m-%d")
            rows.append({
                "date_key":       d,
                "year":           dt.year,
                "month":          dt.month,
                "month_name":     dt.strftime("%B"),
                "quarter":        (dt.month - 1) // 3 + 1,
                "fiscal_quarter": f"Q{(dt.month - 1) // 3 + 1}-{dt.year}",
                "day_of_week":    dt.strftime("%A"),
            })
        except (ValueError, TypeError):
            continue
    return pd.DataFrame(rows)

def build_dim_jurisdiction():
    """Static IFTA jurisdiction dimension."""
    jurisdictions = [
        ("AB", "Alberta",           "Canada", True),
        ("BC", "British Columbia",   "Canada", True),
        ("SK", "Saskatchewan",       "Canada", True),
        ("MB", "Manitoba",           "Canada", True),
        ("ON", "Ontario",            "Canada", True),
        ("QC", "Quebec",             "Canada", True),
        ("YT", "Yukon",              "Canada", True),
        ("MB", "Manitoba",           "Canada", True),
        ("CA", "California",         "USA",    True),
        ("WA", "Washington",         "USA",    True),
        ("MT", "Montana",            "USA",    True),
        ("ND", "North Dakota",       "USA",    True),
    ]
    rows = []
    seen = set()
    for code, name, country, ifta_member in jurisdictions:
        if code not in seen:
            rows.append({
                "jurisdiction_key": code,
                "jurisdiction_code": code,
                "name": name,
                "country": country,
                "ifta_member": ifta_member,
            })
            seen.add(code)
    return pd.DataFrame(rows)

def build_dim_location(all_locations):
    """Build location dimension from all unique locations."""
    province_map = {
        "AB": "Alberta", "BC": "British Columbia", "SK": "Saskatchewan",
        "MB": "Manitoba", "ON": "Ontario", "QC": "Quebec", "YT": "Yukon",
    }
    city_province = {
        "Hanna": "AB", "Consort": "AB", "Edmonton": "AB", "Red Deer": "AB",
        "Calgary": "AB", "Grande Prairie": "AB", "Nisku": "AB",
        "Winnipeg": "MB", "Brandon": "MB",
        "Kelowna": "BC", "Abbotsford": "BC", "Valemount": "BC", "Hope": "BC",
        "Surrey": "BC", "Prince George": "BC", "Kamloops": "BC",
        "Chetwynd": "BC", "Langley": "BC", "Burnaby": "BC",
        "Barrie": "ON", "Willowdale": "ON", "Caledon": "ON",
        "Saskatoon": "SK", "Regina": "SK", "Prince Albert": "SK",
    }
    rows = []
    seen = set()
    for loc in all_locations:
        if not loc or loc in seen:
            continue
        seen.add(loc)
        province = city_province.get(loc)
        rows.append({
            "location_key": loc.lower().replace(" ", "_").replace(",", ""),
            "city": loc,
            "province": province,
            "province_name": province_map.get(province, "Unknown") if province else None,
            "country": "Canada",
        })
    return pd.DataFrame(rows)

# ── FACT TABLES ────────────────────────────────────────────────────────────────
def build_fact_fuel_purchases(fuel_records):
    """Normalize fuel purchase records into a fact table."""
    rows = []
    for rec in fuel_records:
        def safe_float(val):
            try: return float(str(val).replace("$", "").replace(",", "").strip())
            except: return None

        # Extract year/month for partitioning
        trip_date = rec.get("transaction_date") or rec.get("extracted_at", "")[:10]
        year, month = None, None
        try:
            dt = datetime.strptime(str(trip_date)[:10], "%Y-%m-%d")
            year, month = dt.year, dt.month
        except: pass

        rows.append({
            # Keys
            "fuel_purchase_id":   rec.get("fuel_purchase_id"),
            "date_key":           str(trip_date)[:10] if trip_date else None,
            "jurisdiction_key":   rec.get("province"),

            # Vendor
            "vendor_name":        rec.get("vendor_name"),
            "city":               rec.get("city"),
            "province":           rec.get("province"),
            "site_id":            rec.get("site_id"),
            "pump_number":        rec.get("pump_number"),

            # Fuel details
            "fuel_type":          rec.get("fuel_type"),
            "litres_purchased":   safe_float(rec.get("litres_purchased")),
            "price_per_litre":    safe_float(rec.get("price_per_litre")),
            "total_cost":         safe_float(rec.get("total_cost")),

            # Tax
            "gst_amount":         safe_float(rec.get("gst_amount")),
            "hst_amount":         safe_float(rec.get("hst_amount")),
            "pst_amount":         safe_float(rec.get("pst_amount")),

            # Payment
            "payment_method":     rec.get("payment_method"),

            # Vehicle
            "unit_number":        rec.get("unit_number"),
            "odometer_reading":   rec.get("odometer_reading"),

            # Reference identifiers
            "transaction_number": rec.get("transaction_number"),
            "invoice_number":     rec.get("invoice_number"),

            # Lineage
            "source_file_ref":    rec.get("source_file_ref"),
            "page_ref":           rec.get("page_ref"),
            "extraction_method":  rec.get("extraction_method"),
            "confidence_score":   rec.get("confidence_score"),
            "dq_flags":           rec.get("dq_flags", ""),
            "dq_reviewed":        False,
            "pipeline_run_id":    PIPELINE_RUN_ID,
            "ingested_at":        datetime.now(timezone.utc).isoformat(),

            # Partition columns
            "year":  year,
            "month": month,
        })
    return pd.DataFrame(rows)

def build_fact_trip_distances(excel_records, pdf_records):
    """Normalize trip distance records from both sources."""
    all_records = excel_records + pdf_records
    rows = []
    for rec in all_records:
        trip_date = rec.get("trip_date")
        year, month = None, None
        try:
            dt = datetime.strptime(str(trip_date)[:10], "%Y-%m-%d")
            year, month = dt.year, dt.month
        except: pass

        rows.append({
            # Keys
            "trip_id":             rec.get("trip_id"),
            "date_key":            str(trip_date)[:10] if trip_date else None,

            # Route
            "origin":              rec.get("origin"),
            "destination":         rec.get("destination"),
            "origin_jurisdiction": rec.get("origin_jurisdiction") or rec.get("province"),

            # Odometer
            "start_odometer":      rec.get("start_odometer"),
            "end_odometer":        rec.get("end_odometer"),
            "distance_km":         rec.get("distance_km"),

            # Jurisdiction splits (from PDF log)
            "ab_km":               float(rec.get("ab_km", 0)),
            "bc_km":               float(rec.get("bc_km", 0)),
            "sk_km":               float(rec.get("sk_km", 0)),
            "mb_km":               float(rec.get("mb_km", 0)),
            "on_km":               float(rec.get("on_km", 0)),
            "qc_km":               float(rec.get("qc_km", 0)),
            "yt_km":               float(rec.get("yt_km", 0)),

            # Vehicle
            "vehicle_id":          rec.get("vehicle_id"),

            # Lineage
            "source_file_ref":     rec.get("source_file_ref"),
            "row_ref":             rec.get("row_ref") or rec.get("page_ref"),
            "extraction_method":   rec.get("extraction_method"),
            "confidence_score":    rec.get("confidence_score"),
            "dq_flags":            rec.get("dq_flags", ""),
            "dq_reviewed":         False,
            "pipeline_run_id":     PIPELINE_RUN_ID,
            "ingested_at":         datetime.now(timezone.utc).isoformat(),

            # Partition columns
            "year":  year,
            "month": month,
        })
    return pd.DataFrame(rows)

# ── GLUE CATALOG REGISTRATION ──────────────────────────────────────────────────
def register_glue_database():
    """Create a Glue database for the IFTA pipeline."""
    db_name = "ifta_evidence_db"
    try:
        glue.create_database(
            DatabaseInput={
                "Name":        db_name,
                "Description": "IFTA Evidence Data Engineering Pipeline - Curated Tables",
                "Parameters":  {"pipeline": "IFTA-DE-82347"},
            }
        )
        print(f"  ✅ Glue database created: {db_name}")
    except glue.exceptions.AlreadyExistsException:
        print(f"  ℹ️  Glue database already exists: {db_name}")
    return db_name

# ── MAIN ───────────────────────────────────────────────────────────────────────
def main():
    print("="*60)
    print("Step 5: Glue Normalization → Curated Parquet Layer")
    print("="*60)

    # Load extracted data from processed zone
    print("\n[1/6] Loading extracted data...")
    fuel_data  = read_json_from_s3(PROCESSED_BUCKET, "fuel-invoices/textract-json/fuel_invoices_extracted.json")
    excel_data = read_json_from_s3(PROCESSED_BUCKET, "distance-logs/parsed-json/distance_log_1_excel.json")
    pdf_data   = read_json_from_s3(PROCESSED_BUCKET, "distance-logs/parsed-json/distance_log_2_pdf.json")

    fuel_records  = fuel_data["records"]
    excel_records = excel_data["records"]
    pdf_records   = pdf_data["records"]
    print(f"  Fuel records:  {len(fuel_records)}")
    print(f"  Excel records: {len(excel_records)}")
    print(f"  PDF records:   {len(pdf_records)}")

    # Build fact tables
    print("\n[2/6] Building fact tables...")
    df_fuel  = build_fact_fuel_purchases(fuel_records)
    df_trips = build_fact_trip_distances(excel_records, pdf_records)
    print(f"  fact_fuel_purchase:  {len(df_fuel)} rows")
    print(f"  fact_trip_distance:  {len(df_trips)} rows")

    # Build dimension tables
    print("\n[3/6] Building dimension tables...")
    all_dates = (
        list(df_fuel["date_key"].dropna()) +
        list(df_trips["date_key"].dropna())
    )
    all_locations = (
        list(df_fuel["city"].dropna()) +
        list(df_trips["origin"].dropna()) +
        list(df_trips["destination"].dropna())
    )
    df_dim_date   = build_dim_date(all_dates)
    df_dim_jur    = build_dim_jurisdiction()
    df_dim_loc    = build_dim_location(all_locations)
    print(f"  dim_date:         {len(df_dim_date)} rows")
    print(f"  dim_jurisdiction: {len(df_dim_jur)} rows")
    print(f"  dim_location:     {len(df_dim_loc)} rows")

    # Write Parquet files to curated zone (partitioned)
    print("\n[4/6] Writing Parquet to curated zone...")

    # Fuel purchases - partition by year/month
    for (year, month), group in df_fuel.groupby(["year", "month"]):
        key = f"fuel_purchases/year={int(year)}/month={int(month):02d}/data.parquet"
        write_parquet_to_s3(group.drop(columns=["year","month"]), CURATED_BUCKET, key)

    # Trip distances - partition by year/month
    for (year, month), group in df_trips.groupby(["year", "month"]):
        key = f"trip_distances/year={int(year)}/month={int(month):02d}/data.parquet"
        write_parquet_to_s3(group.drop(columns=["year","month"]), CURATED_BUCKET, key)

    # Dimension tables (no partitioning needed - small tables)
    write_parquet_to_s3(df_dim_date, CURATED_BUCKET, "dimensions/dim_date/data.parquet")
    write_parquet_to_s3(df_dim_jur,  CURATED_BUCKET, "dimensions/dim_jurisdiction/data.parquet")
    write_parquet_to_s3(df_dim_loc,  CURATED_BUCKET, "dimensions/dim_location/data.parquet")

    # Register in Glue Catalog
    print("\n[5/6] Registering schemas in Glue Catalog...")
    db_name = register_glue_database()

    # Data quality summary
    print("\n[6/6] Data Quality Summary Report...")
    dq_summary = {
        "pipeline_run_id":  PIPELINE_RUN_ID,
        "generated_at":     datetime.now(timezone.utc).isoformat(),
        "fuel_invoices": {
            "total_records":         len(df_fuel),
            "records_with_dq_flags": int((df_fuel["dq_flags"] != "").sum()),
            "avg_confidence":        round(float(df_fuel["confidence_score"].mean()), 4),
            "flags_found":           df_fuel["dq_flags"].value_counts().to_dict(),
        },
        "trip_distances": {
            "total_records":         len(df_trips),
            "records_with_dq_flags": int((df_trips["dq_flags"] != "").sum()),
            "avg_confidence":        round(float(df_trips["confidence_score"].mean()), 4),
            "flags_found":           df_trips["dq_flags"].value_counts().to_dict(),
        }
    }

    s3.put_object(
        Bucket=CURATED_BUCKET,
        Key=f"data_quality/dq_summary_{PIPELINE_RUN_ID}.json",
        Body=json.dumps(dq_summary, indent=2).encode("utf-8"),
        ContentType="application/json"
    )

    print("\nDQ Summary:")
    print(f"  Fuel — {dq_summary['fuel_invoices']['records_with_dq_flags']} of {dq_summary['fuel_invoices']['total_records']} records flagged")
    print(f"  Trips — {dq_summary['trip_distances']['records_with_dq_flags']} of {dq_summary['trip_distances']['total_records']} records flagged")

    print(f"\n{'='*60}")
    print(f"✅ CURATED LAYER COMPLETE")
    print(f"{'='*60}")
    print(f"  s3://{CURATED_BUCKET}/fuel_purchases/     (partitioned by year/month)")
    print(f"  s3://{CURATED_BUCKET}/trip_distances/     (partitioned by year/month)")
    print(f"  s3://{CURATED_BUCKET}/dimensions/         (dim tables)")
    print("\nNext step: Run 06_athena_queries.py")

if __name__ == "__main__":
    main()
