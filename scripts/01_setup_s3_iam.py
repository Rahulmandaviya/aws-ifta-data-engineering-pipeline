"""
IFTA Evidence Data Engineering Pipeline
Step 1: Create S3 Buckets (Raw / Processed / Curated) + KMS Key + IAM Roles

Run this FIRST before any other script.
Requirements: pip install boto3
AWS credentials must be configured (aws configure)
"""

import boto3
import json
import time

# ── CONFIGURATION ──────────────────────────────────────────────────────────────
# Change these values to match your environment
AWS_REGION   = "ca-central-1"       # Canada region - closest for IFTA data
ACCOUNT_ID   = boto3.client("sts").get_caller_identity()["Account"]
PROJECT_NAME = "ifta-evidence"

# Bucket names (must be globally unique - project name + account suffix)
RAW_BUCKET       = f"{PROJECT_NAME}-raw-{ACCOUNT_ID}"
PROCESSED_BUCKET = f"{PROJECT_NAME}-processed-{ACCOUNT_ID}"
CURATED_BUCKET   = f"{PROJECT_NAME}-curated-{ACCOUNT_ID}"

print(f"AWS Account: {ACCOUNT_ID}")
print(f"Region:      {AWS_REGION}")
print(f"Buckets:     {RAW_BUCKET}")
print(f"             {PROCESSED_BUCKET}")
print(f"             {CURATED_BUCKET}")

# ── AWS CLIENTS ────────────────────────────────────────────────────────────────
s3    = boto3.client("s3",  region_name=AWS_REGION)
kms   = boto3.client("kms", region_name=AWS_REGION)
iam   = boto3.client("iam")

# ==============================================================================
# STEP 1A: Create Customer-Managed KMS Key
# ==============================================================================
print("\n[1/5] Creating KMS key...")

key_response = kms.create_key(
    Description="IFTA Evidence Pipeline - Encryption Key",
    KeyUsage="ENCRYPT_DECRYPT",
    Origin="AWS_KMS",
    Tags=[
        {"TagKey": "Project",     "TagValue": "IFTA-Pipeline"},
        {"TagKey": "Environment", "TagValue": "Production"},
    ]
)
KMS_KEY_ID  = key_response["KeyMetadata"]["KeyId"]
KMS_KEY_ARN = key_response["KeyMetadata"]["Arn"]
print(f"  ✅ KMS Key created: {KMS_KEY_ID}")

# Create a friendly alias
kms.create_alias(
    AliasName=f"alias/{PROJECT_NAME}-key",
    TargetKeyId=KMS_KEY_ID
)

# Enable automatic key rotation (best practice)
kms.enable_key_rotation(KeyId=KMS_KEY_ID)
print("  ✅ Key rotation enabled")

# ==============================================================================
# STEP 1B: Create S3 Buckets with Encryption + Security
# ==============================================================================
def create_secure_bucket(bucket_name, description):
    """Creates an S3 bucket with KMS encryption, versioning, and public access block."""
    print(f"\n[Creating bucket: {bucket_name}] ({description})")

    # Create the bucket
    if AWS_REGION == "us-east-1":
        s3.create_bucket(Bucket=bucket_name)
    else:
        s3.create_bucket(
            Bucket=bucket_name,
            CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )

    # Block ALL public access
    s3.put_public_access_block(
        Bucket=bucket_name,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls":       True,
            "IgnorePublicAcls":      True,
            "BlockPublicPolicy":     True,
            "RestrictPublicBuckets": True,
        }
    )

    # Enable KMS encryption by default
    s3.put_bucket_encryption(
        Bucket=bucket_name,
        ServerSideEncryptionConfiguration={
            "Rules": [{
                "ApplyServerSideEncryptionByDefault": {
                    "SSEAlgorithm":   "aws:kms",
                    "KMSMasterKeyID": KMS_KEY_ARN,
                },
                "BucketKeyEnabled": True   # Reduces KMS API costs
            }]
        }
    )

    # Enable versioning (required for the raw zone - never lose original files)
    s3.put_bucket_versioning(
        Bucket=bucket_name,
        VersioningConfiguration={"Status": "Enabled"}
    )

    # Add tags
    s3.put_bucket_tagging(
        Bucket=bucket_name,
        Tagging={"TagSet": [
            {"Key": "Project",     "Value": "IFTA-Pipeline"},
            {"Key": "Zone",        "Value": description},
            {"Key": "Encrypted",   "Value": "KMS"},
        ]}
    )

    print(f"  ✅ Bucket created with KMS encryption + versioning")
    return bucket_name

print("\n[2/5] Creating S3 buckets...")
create_secure_bucket(RAW_BUCKET,       "raw")
create_secure_bucket(PROCESSED_BUCKET, "processed")
create_secure_bucket(CURATED_BUCKET,   "curated")

# Add strict bucket policy to RAW bucket - deny deletes (evidence preservation)
raw_policy = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid":       "DenyUnencryptedObjectUploads",
            "Effect":    "Deny",
            "Principal": "*",
            "Action":    "s3:PutObject",
            "Resource":  f"arn:aws:s3:::{RAW_BUCKET}/*",
            "Condition": {
                "StringNotEquals": {
                    "s3:x-amz-server-side-encryption": "aws:kms"
                }
            }
        },
        {
            "Sid":       "DenyDeleteOnRawZone",
            "Effect":    "Deny",
            "Principal": "*",
            "Action":    ["s3:DeleteObject", "s3:DeleteObjectVersion"],
            "Resource":  f"arn:aws:s3:::{RAW_BUCKET}/*",
            "Condition": {
                "StringNotEquals": {
                    "aws:PrincipalArn": f"arn:aws:iam::{ACCOUNT_ID}:root"
                }
            }
        },
        {
            "Sid":       "DenyNonSSL",
            "Effect":    "Deny",
            "Principal": "*",
            "Action":    "s3:*",
            "Resource":  [f"arn:aws:s3:::{RAW_BUCKET}", f"arn:aws:s3:::{RAW_BUCKET}/*"],
            "Condition": {"Bool": {"aws:SecureTransport": "false"}}
        }
    ]
}
s3.put_bucket_policy(Bucket=RAW_BUCKET, Policy=json.dumps(raw_policy))
print(f"  ✅ Strict bucket policy applied to RAW zone")

# ==============================================================================
# STEP 1C: Create IAM Roles
# ==============================================================================
print("\n[3/5] Creating IAM roles...")

def create_role(role_name, service_principal, description):
    """Creates an IAM role that can be assumed by an AWS service."""
    trust_policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": service_principal},
            "Action": "sts:AssumeRole"
        }]
    }
    try:
        response = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps(trust_policy),
            Description=description,
            Tags=[{"Key": "Project", "Value": "IFTA-Pipeline"}]
        )
        print(f"  ✅ Role created: {role_name}")
        return response["Role"]["Arn"]
    except iam.exceptions.EntityAlreadyExistsException:
        print(f"  ℹ️  Role already exists: {role_name}")
        return iam.get_role(RoleName=role_name)["Role"]["Arn"]

# Lambda role: can read raw + write processed
LAMBDA_ROLE_ARN = create_role(
    "ifta-lambda-textract-role",
    "lambda.amazonaws.com",
    "IFTA Lambda - Triggers Textract and writes to processed zone"
)

# Glue role: can read processed + write curated
GLUE_ROLE_ARN = create_role(
    "ifta-glue-etl-role",
    "glue.amazonaws.com",
    "IFTA Glue ETL - Normalizes data and writes Parquet to curated zone"
)

# Textract role: allows Textract to publish to SNS
TEXTRACT_ROLE_ARN = create_role(
    "ifta-textract-sns-role",
    "textract.amazonaws.com",
    "IFTA Textract - Publishes job completion to SNS"
)

# Attach policies to Lambda role
lambda_policy = {
    "Version": "2012-10-17",
    "Statement": [
        {   # Read from raw zone only
            "Effect":   "Allow",
            "Action":   ["s3:GetObject", "s3:GetObjectVersion"],
            "Resource": f"arn:aws:s3:::{RAW_BUCKET}/*"
        },
        {   # Write to processed zone only
            "Effect":   "Allow",
            "Action":   ["s3:PutObject"],
            "Resource": f"arn:aws:s3:::{PROCESSED_BUCKET}/*"
        },
        {   # Start Textract jobs
            "Effect":   "Allow",
            "Action":   ["textract:StartDocumentAnalysis", "textract:GetDocumentAnalysis"],
            "Resource": "*"
        },
        {   # Use KMS key for encryption/decryption
            "Effect":   "Allow",
            "Action":   ["kms:GenerateDataKey", "kms:Decrypt"],
            "Resource": KMS_KEY_ARN
        },
        {   # CloudWatch logs
            "Effect":   "Allow",
            "Action":   ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
            "Resource": "*"
        }
    ]
}
iam.put_role_policy(
    RoleName="ifta-lambda-textract-role",
    PolicyName="ifta-lambda-policy",
    PolicyDocument=json.dumps(lambda_policy)
)

# Attach policies to Glue role
glue_policy = {
    "Version": "2012-10-17",
    "Statement": [
        {   # Read from processed zone
            "Effect":   "Allow",
            "Action":   ["s3:GetObject", "s3:ListBucket"],
            "Resource": [
                f"arn:aws:s3:::{PROCESSED_BUCKET}",
                f"arn:aws:s3:::{PROCESSED_BUCKET}/*"
            ]
        },
        {   # Write to curated zone
            "Effect":   "Allow",
            "Action":   ["s3:PutObject", "s3:DeleteObject"],
            "Resource": f"arn:aws:s3:::{CURATED_BUCKET}/*"
        },
        {   # Glue catalog operations
            "Effect":   "Allow",
            "Action":   ["glue:*"],
            "Resource": "*"
        },
        {   # KMS
            "Effect":   "Allow",
            "Action":   ["kms:GenerateDataKey", "kms:Decrypt"],
            "Resource": KMS_KEY_ARN
        }
    ]
}
iam.put_role_policy(
    RoleName="ifta-glue-etl-role",
    PolicyName="ifta-glue-policy",
    PolicyDocument=json.dumps(glue_policy)
)

print("  ✅ Policies attached to all roles")

# ==============================================================================
# STEP 1D: Create S3 Folder Structure
# ==============================================================================
print("\n[4/5] Creating folder structure...")

folders = {
    RAW_BUCKET: [
        "fuel-invoices/",
        "distance-logs/excel/",
        "distance-logs/pdf/",
    ],
    PROCESSED_BUCKET: [
        "fuel-invoices/textract-json/",
        "distance-logs/parsed-json/",
        "lineage/",
    ],
    CURATED_BUCKET: [
        "fuel_purchases/",
        "trip_distances/",
        "reconciliation/",
        "data_quality/",
    ]
}

for bucket, prefixes in folders.items():
    for prefix in prefixes:
        s3.put_object(Bucket=bucket, Key=prefix)
    print(f"  ✅ Folders created in {bucket.split('-')[2]} zone")

# ==============================================================================
# STEP 1E: Save config for other scripts
# ==============================================================================
print("\n[5/5] Saving configuration...")

config = {
    "AWS_REGION":        AWS_REGION,
    "ACCOUNT_ID":        ACCOUNT_ID,
    "KMS_KEY_ID":        KMS_KEY_ID,
    "KMS_KEY_ARN":       KMS_KEY_ARN,
    "RAW_BUCKET":        RAW_BUCKET,
    "PROCESSED_BUCKET":  PROCESSED_BUCKET,
    "CURATED_BUCKET":    CURATED_BUCKET,
    "LAMBDA_ROLE_ARN":   LAMBDA_ROLE_ARN,
    "GLUE_ROLE_ARN":     GLUE_ROLE_ARN,
    "TEXTRACT_ROLE_ARN": TEXTRACT_ROLE_ARN,
}

with open("pipeline_config.json", "w") as f:
    json.dump(config, f, indent=2)
print("  ✅ Configuration saved to pipeline_config.json")

print("\n" + "="*60)
print("✅ SETUP COMPLETE")
print("="*60)
print(f"  Raw bucket:       s3://{RAW_BUCKET}")
print(f"  Processed bucket: s3://{PROCESSED_BUCKET}")
print(f"  Curated bucket:   s3://{CURATED_BUCKET}")
print(f"  KMS Key:          {KMS_KEY_ID}")
print("\nNext step: Run 02_upload_evidence.py")
