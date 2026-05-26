"""
IFTA Evidence Data Engineering Pipeline
Step 6: Athena Queries — Analytics on the Curated Parquet Layer

This script runs IFTA-relevant SQL queries via Amazon Athena:
  1. Total fuel purchased by jurisdiction
  2. Total distance by jurisdiction
  3. IFTA reconciliation summary (fuel vs distance)
  4. Data quality flag summary
  5. Records requiring manual review

Results are printed to console and saved as CSV to the curated zone.

Run AFTER 05_glue_normalize.py
"""

import boto3
import json
import time
import io
import csv

# Load config
with open("pipeline_config.json") as f:
    cfg = json.load(f)

AWS_REGION    = cfg["AWS_REGION"]
CURATED_BUCKET = cfg["CURATED_BUCKET"]

athena = boto3.client("athena", region_name=AWS_REGION)
session = boto3.Session(region_name="us-east-1")

athena = session.client("athena")
s3 = session.client("s3")

# Athena results go to a separate folder in the curated bucket
ATHENA_OUTPUT = "s3://ifta-athena-results-775615218448/results/"
DATABASE      = "ifta_evidence_db"

# ── QUERY RUNNER ───────────────────────────────────────────────────────────────
def run_query(sql, description):
    """Execute an Athena query and return results as list of dicts."""
    print(f"\n  Running: {description}")

    response = athena.start_query_execution(
    QueryString=sql,
    QueryExecutionContext={
        "Database": DATABASE
    },
    ResultConfiguration={
        "OutputLocation": ATHENA_OUTPUT
    },
    WorkGroup="primary"
    )
    query_id = response["QueryExecutionId"]

    # Wait for completion
    while True:
        result = athena.get_query_execution(QueryExecutionId=query_id)
        state  = result["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        elif state in ("FAILED", "CANCELLED"):
            reason = result["QueryExecution"]["Status"].get("StateChangeReason", "Unknown")
            raise Exception(f"Query failed: {reason}")
        time.sleep(2)

    # Fetch results
    results = athena.get_query_results(QueryExecutionId=query_id)
    rows    = results["ResultSet"]["Rows"]

    # First row is the header
    headers = [col["VarCharValue"] for col in rows[0]["Data"]]
    data    = []
    for row in rows[1:]:
        record = {}
        for i, cell in enumerate(row["Data"]):
            record[headers[i]] = cell.get("VarCharValue", "")
        data.append(record)

    print(f"    → {len(data)} rows returned")
    return headers, data

def print_table(headers, data, max_rows=20):
    """Pretty-print query results as a table."""
    if not data:
        print("    (no results)")
        return
    col_widths = {h: max(len(h), max(len(str(r.get(h, ""))) for r in data)) for h in headers}
    header_line = " | ".join(h.ljust(col_widths[h]) for h in headers)
    print("    " + header_line)
    print("    " + "-" * len(header_line))
    for row in data[:max_rows]:
        print("    " + " | ".join(str(row.get(h, "")).ljust(col_widths[h]) for h in headers))
    if len(data) > max_rows:
        print(f"    ... ({len(data) - max_rows} more rows)")

# ── SETUP GLUE CATALOG TABLES (if not already done by Glue crawler) ─────────────
SETUP_QUERIES = [
    # Create external table pointing at Parquet files in curated zone
    (f"""
    CREATE EXTERNAL TABLE IF NOT EXISTS ifta_evidence_db.fact_fuel_purchase (
        fuel_purchase_id     STRING,
        date_key             STRING,
        jurisdiction_key     STRING,
        vendor_name          STRING,
        city                 STRING,
        province             STRING,
        fuel_type            STRING,
        litres_purchased     DOUBLE,
        price_per_litre      DOUBLE,
        total_cost           DOUBLE,
        gst_amount           DOUBLE,
        hst_amount           DOUBLE,
        payment_method       STRING,
        unit_number          STRING,
        transaction_number   STRING,
        source_file_ref      STRING,
        page_ref             STRING,
        confidence_score     DOUBLE,
        dq_flags             STRING,
        pipeline_run_id      STRING,
        ingested_at          STRING
    )
    PARTITIONED BY (year INT, month INT)
    STORED AS PARQUET
    LOCATION 's3://{CURATED_BUCKET}/fuel_purchases/'
    TBLPROPERTIES ('parquet.compress'='SNAPPY')
    """, "Create fact_fuel_purchase table"),

    (f"""
    CREATE EXTERNAL TABLE IF NOT EXISTS ifta_evidence_db.fact_trip_distance (
        trip_id              STRING,
        date_key             STRING,
        origin               STRING,
        destination          STRING,
        start_odometer       BIGINT,
        end_odometer         BIGINT,
        distance_km          DOUBLE,
        ab_km                DOUBLE,
        bc_km                DOUBLE,
        sk_km                DOUBLE,
        mb_km                DOUBLE,
        on_km                DOUBLE,
        qc_km                DOUBLE,
        yt_km                DOUBLE,
        source_file_ref      STRING,
        confidence_score     DOUBLE,
        dq_flags             STRING,
        pipeline_run_id      STRING,
        ingested_at          STRING
    )
    PARTITIONED BY (year INT, month INT)
    STORED AS PARQUET
    LOCATION 's3://{CURATED_BUCKET}/trip_distances/'
    TBLPROPERTIES ('parquet.compress'='SNAPPY')
    """, "Create fact_trip_distance table"),

    # Load partitions
    ("MSCK REPAIR TABLE ifta_evidence_db.fact_fuel_purchase",  "Load fuel partitions"),
    ("MSCK REPAIR TABLE ifta_evidence_db.fact_trip_distance",  "Load distance partitions"),
]

# ── ANALYTICS QUERIES ──────────────────────────────────────────────────────────
ANALYTICS_QUERIES = [
    # 1. Fuel by jurisdiction
    ("""
    SELECT
        COALESCE(province, 'UNKNOWN') AS jurisdiction,
        COUNT(*)                       AS num_transactions,
        ROUND(SUM(litres_purchased), 2) AS total_litres,
        ROUND(SUM(total_cost), 2)       AS total_cost_cad,
        ROUND(AVG(confidence_score), 3) AS avg_confidence
    FROM ifta_evidence_db.fact_fuel_purchase
    WHERE dq_flags NOT LIKE '%DQ_DUPLICATE%'
    GROUP BY province
    ORDER BY total_litres DESC NULLS LAST
    """, "Fuel purchased by jurisdiction"),

    # 2. Distance by jurisdiction
    ("""
    SELECT
        'AB' AS jurisdiction, ROUND(SUM(ab_km), 0) AS total_km FROM ifta_evidence_db.fact_trip_distance WHERE ab_km > 0
    UNION ALL
    SELECT 'BC', ROUND(SUM(bc_km), 0) FROM ifta_evidence_db.fact_trip_distance WHERE bc_km > 0
    UNION ALL
    SELECT 'SK', ROUND(SUM(sk_km), 0) FROM ifta_evidence_db.fact_trip_distance WHERE sk_km > 0
    UNION ALL
    SELECT 'MB', ROUND(SUM(mb_km), 0) FROM ifta_evidence_db.fact_trip_distance WHERE mb_km > 0
    UNION ALL
    SELECT 'ON', ROUND(SUM(on_km), 0) FROM ifta_evidence_db.fact_trip_distance WHERE on_km > 0
    ORDER BY total_km DESC
    """, "Distance traveled by jurisdiction (km)"),

    # 3. IFTA reconciliation summary
    ("""
    SELECT
        COALESCE(f.province, 'UNKNOWN') AS jurisdiction,
        ROUND(SUM(f.litres_purchased), 2) AS total_fuel_litres,
        ROUND(SUM(
            CASE COALESCE(f.province, 'XX')
                WHEN 'AB' THEN d.ab_km
                WHEN 'BC' THEN d.bc_km
                WHEN 'SK' THEN d.sk_km
                WHEN 'MB' THEN d.mb_km
                WHEN 'ON' THEN d.on_km
                ELSE 0
            END
        ), 0) AS distance_in_jurisdiction_km,
        ROUND(
            SUM(f.litres_purchased) /
            NULLIF(SUM(
                CASE COALESCE(f.province, 'XX')
                    WHEN 'AB' THEN d.ab_km
                    WHEN 'BC' THEN d.bc_km
                    WHEN 'SK' THEN d.sk_km
                    WHEN 'MB' THEN d.mb_km
                    WHEN 'ON' THEN d.on_km
                    ELSE 0
                END
            ), 0), 4
        ) AS litres_per_100km
    FROM ifta_evidence_db.fact_fuel_purchase f
    CROSS JOIN ifta_evidence_db.fact_trip_distance d
    GROUP BY f.province
    ORDER BY total_fuel_litres DESC NULLS LAST
    """, "IFTA Reconciliation — Fuel vs Distance"),

    # 4. DQ flag breakdown
    ("""
    SELECT
        dq_flags,
        COUNT(*) AS record_count,
        'fuel_purchase' AS source_table
    FROM ifta_evidence_db.fact_fuel_purchase
    WHERE dq_flags != ''
    GROUP BY dq_flags
    UNION ALL
    SELECT dq_flags, COUNT(*), 'trip_distance'
    FROM ifta_evidence_db.fact_trip_distance
    WHERE dq_flags != ''
    GROUP BY dq_flags
    ORDER BY record_count DESC
    """, "Data Quality Flag Summary"),

    # 5. Records needing review (low confidence or critical flags)
    ("""
    SELECT
        fuel_purchase_id AS record_id,
        vendor_name,
        date_key,
        litres_purchased,
        confidence_score,
        dq_flags,
        source_file_ref,
        page_ref
    FROM ifta_evidence_db.fact_fuel_purchase
    WHERE confidence_score < 0.85
       OR dq_flags LIKE '%DQ_MISSING_REQUIRED%'
       OR dq_flags LIKE '%DQ_FORMULA%'
    ORDER BY confidence_score ASC
    """, "Records Requiring Manual Review"),
]

def main():
    print("="*60)
    print("Step 6: Athena Analytics Queries")
    print("="*60)

    # Setup tables
    print("\n[Setting up Glue Catalog tables...]")
    for sql, desc in SETUP_QUERIES:
        try:
            run_query(sql, desc)
        except Exception as e:
            print(f"    ⚠️  {desc}: {e}")

    # Run analytics
    all_results = {}
    print("\n[Running IFTA Analytics Queries...]")
    for sql, desc in ANALYTICS_QUERIES:
        try:
            headers, data = run_query(sql, desc)
            print_table(headers, data)
            all_results[desc] = {"headers": headers, "rows": data}
        except Exception as e:
            print(f"    ❌ Query failed: {e}")

    # Save results summary
    summary_json = json.dumps(all_results, indent=2)
    s3.put_object(
        Bucket=CURATED_BUCKET,
        Key="athena-results/query_summary.json",
        Body=summary_json.encode("utf-8"),
        ContentType="application/json"
    )

    print(f"\n{'='*60}")
    print("✅ PIPELINE COMPLETE — All 6 steps done!")
    print(f"{'='*60}")
    print(f"  Curated data:  s3://{CURATED_BUCKET}/")
    print(f"  Query results: s3://{CURATED_BUCKET}/athena-results/")
    print("\nYou can now query the data in the AWS Athena console!")
    print("Database: ifta_evidence_db")
    print("Tables:   fact_fuel_purchase, fact_trip_distance")

if __name__ == "__main__":
    main()
