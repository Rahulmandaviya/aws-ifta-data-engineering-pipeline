# AWS IFTA Evidence Data Engineering Pipeline

## Project Overview

This project demonstrates an end-to-end AWS-based Data Engineering pipeline for processing IFTA (International Fuel Tax Agreement) trucking evidence data using OCR, ETL normalization, data quality validation, Parquet optimization, and SQL analytics.

The pipeline processes:
- Fuel invoice PDFs
- Excel distance logs
- Scanned PDF trip logs

The solution uses AWS cloud-native services including:
- Amazon S3
- Amazon Textract
- AWS Glue
- Amazon Athena
- IAM
- AWS KMS

---

# Architecture

## End-to-End Pipeline Flow

```text
Raw Evidence Files
       ↓
Amazon S3 (Raw Zone)
       ↓
Amazon Textract OCR
       ↓
Python ETL + Validation
       ↓
AWS Glue Normalization
       ↓
Parquet Curated Zone
       ↓
Glue Data Catalog
       ↓
Amazon Athena Analytics