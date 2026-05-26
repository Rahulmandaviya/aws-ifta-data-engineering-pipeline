# Data Quality Framework

The pipeline implements multiple enterprise-grade validation checks:

- Missing values
- Odometer continuity
- Jurisdiction allocation mismatches
- OCR parsing anomalies
- Duplicate records
- Formula corruption in Excel

DQ flags are persisted into curated analytics tables for downstream reporting.