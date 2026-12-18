# Live Non-Production AWS Glue & S3 Tables Qualification Runbook

Use [qualify_aws_live.py](../scripts/iceberg/qualify_aws_live.py) to validate an installed Release QEngine wheel against a dedicated **non-production** AWS account for:

- **AWS Glue Data Catalog** — Native RPC (`CreateDatabase`, `GetDatabase`, `GetTables`, `UpdateTable` `VersionId` CAS, `DeleteDatabase`) and Glue Iceberg REST (`/iceberg/v1/`, SigV4 `glue`, optional Lake Formation vended credentials), V2 → V3 in-place format upgrade, direct V3 table creation, data appends, V3 Puffin DV `delete_where`, and reads.
- **AWS S3 Tables** — Control Plane (`GetTableBucket`, `GetTableMaintenanceJobStatus`), Iceberg REST (`/iceberg/v1/{encoded-arn}/`, SigV4 `s3tables`), vended S3 credentials for reads and writes against AWS-managed `*--table-s3` per-table buckets, V2 → V3 upgrade, direct V3 data appends & Puffin DV `delete_where`, metadata tables (`.snapshots`, `.files`), and PySpark `SparkSession` SQL queries.

> [!CAUTION]
> Never point this runner at production tables, production S3 buckets, or long-lived IAM admin keys. Never commit credentials or raw machine reports to the repository.

## Safety Guards (Fail-Closed)

Before making any network or AWS API call, [qualify_aws_live.py](../scripts/iceberg/qualify_aws_live.py) enforces:

1. `QENGINE_AWS_LIVE_CONFIRM=nonprod` must be set in the environment.
2. Temporary AWS credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and recommended `AWS_SESSION_TOKEN`) must come only from the process environment.
3. Disposable namespace names are generated as `qengine_qual_<12-hex>` and rejected if any prefix, bucket, or ARN contains production-like names (`prod`, `production`, `live`, `main`, `billing`, `finance`, `customer`, `pii`).
4. All created tables and namespaces are dropped in a `finally` block (LIFO order).
5. The JSON report scrubs AWS keys, session tokens, 12-digit account IDs, and local home paths before printing or writing to `--output`.

## Minimal Least-Privilege Non-Production IAM Policy

Scope this policy strictly to your dedicated non-production AWS account (`<NONPROD_ACCOUNT_ID>`), region (`<REGION>`), non-production S3 warehouse prefix (`<NONPROD_BUCKET>/<NONPROD_PREFIX>/*`), and non-production S3 Tables bucket (`<NONPROD_TABLE_BUCKET>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "GlueNonProdQualification",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:CreateDatabase",
        "glue:DeleteDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:DeleteTable"
      ],
      "Resource": [
        "arn:aws:glue:<REGION>:<NONPROD_ACCOUNT_ID>:catalog",
        "arn:aws:glue:<REGION>:<NONPROD_ACCOUNT_ID>:database/qengine_qual_*",
        "arn:aws:glue:<REGION>:<NONPROD_ACCOUNT_ID>:table/qengine_qual_*/*"
      ]
    },
    {
      "Sid": "S3NonProdWarehouseQualification",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::<NONPROD_BUCKET>",
        "arn:aws:s3:::<NONPROD_BUCKET>/<NONPROD_PREFIX>/qengine_qual_*/*"
      ]
    },
    {
      "Sid": "S3TablesNonProdQualification",
      "Effect": "Allow",
      "Action": [
        "s3tables:GetTableBucket",
        "s3tables:ListTableBuckets",
        "s3tables:CreateNamespace",
        "s3tables:GetNamespace",
        "s3tables:ListNamespaces",
        "s3tables:DeleteNamespace",
        "s3tables:CreateTable",
        "s3tables:GetTable",
        "s3tables:ListTables",
        "s3tables:UpdateTableMetadataLocation",
        "s3tables:GetTableMetadataLocation",
        "s3tables:GetTableData",
        "s3tables:PutTableData",
        "s3tables:RenameTable",
        "s3tables:DeleteTable",
        "s3tables:GetTableMaintenanceJobStatus"
      ],
      "Resource": [
        "arn:aws:s3tables:<REGION>:<NONPROD_ACCOUNT_ID>:bucket/<NONPROD_TABLE_BUCKET>",
        "arn:aws:s3tables:<REGION>:<NONPROD_ACCOUNT_ID>:bucket/<NONPROD_TABLE_BUCKET>/table/*"
      ]
    }
  ]
}
```

## Running the Live Qualification

1. Install the verified Release wheel into a clean Python 3.12 virtual environment (zero PyIceberg, zero boto3 required):

```bash
uv venv --python 3.12 /tmp/qengine-aws-live-env
uv pip install --python /tmp/qengine-aws-live-env/bin/python \
  --require-hashes -r scripts/runtime-linux-py312.lock
uv pip install --python /tmp/qengine-aws-live-env/bin/python \
  --no-deps dist/qengine-0.88.0-py3-none-linux_x86_64.whl
```

2. Export temporary STS credentials for the least-privilege non-production role, then validate configuration offline first (`--dry-run-config` makes zero network calls):

```bash
export QENGINE_AWS_LIVE_CONFIRM=nonprod
export AWS_ACCESS_KEY_ID="<STS_ACCESS_KEY>"
export AWS_SECRET_ACCESS_KEY="<STS_SECRET_KEY>"
export AWS_SESSION_TOKEN="<STS_SESSION_TOKEN>"

/tmp/qengine-aws-live-env/bin/python scripts/iceberg/qualify_aws_live.py \
  --dry-run-config \
  --region us-east-1 \
  --glue-catalog-id 111122223333 \
  --warehouse-s3 s3://my-nonprod-warehouse/qengine-qual/ \
  --s3tables-bucket-arn arn:aws:s3tables:us-east-1:111122223333:bucket/my-nonprod-tables
```

3. Run the live non-production qualification and write the sanitized JSON report outside the repository:

```bash
/tmp/qengine-aws-live-env/bin/python scripts/iceberg/qualify_aws_live.py \
  --region us-east-1 \
  --glue-catalog-id 111122223333 \
  --warehouse-s3 s3://my-nonprod-warehouse/qengine-qual/ \
  --s3tables-bucket-arn arn:aws:s3tables:us-east-1:111122223333:bucket/my-nonprod-tables \
  --output /tmp/qengine-aws-live-report.json
```

Pass `--glue-vended-credentials` if your non-production Glue catalog has AWS Lake Formation credential vending enabled. Pass `--skip-spark` if you only want native QEngine / Polars checks.

## Offline Prerequisites

Before running against live AWS, verify the offline loopback suites pass in isolation via [offline.sh](../scripts/iceberg/offline.sh):

- [qualify_aws_glue_s3tables.py](../scripts/iceberg/qualify_aws_glue_s3tables.py) — full SigV4 (`s3`, `glue`, `s3tables`), pre-encoded S3 Tables ARN prefix, vended S3 storage against `*--table-s3`, Control Plane, and Spark SQL.
- [qualify_java_v3_interop.py](../scripts/iceberg/qualify_java_v3_interop.py) — bidirectional Apache Iceberg Java 1.11.0 V3 Puffin DV and manifest interoperability.
- [iceberg-production-qualification.md](iceberg-production-qualification.md) — local endurance soak, contention, and recovery evidence.
