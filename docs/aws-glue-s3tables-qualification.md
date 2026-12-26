# AWS Glue & S3 Tables Qualification Runbook (Tiers 1–4)

RePark .NET qualifies AWS Glue (Native RPC & Iceberg REST + Lake Formation) and AWS S3 Tables (Iceberg REST + Control Plane on `*--table-s3` buckets) across four complementary tiers:

| Tier | Scope | Where it runs | Entry point |
| --- | --- | --- | --- |
| **Tier 1** | C# wire contracts, pagination, 301/KMS/`ExpiredToken`, virtual-hosted SigV4, REST append/MOR delete rebase, >`MaxStateRows` MOR/COW DML & compaction, RAM+disk cache & self-healing | Hosted CI (every PR) | `RemoteCacheAndDedupTests`, `IcebergDiskCacheTests`, `CachedS3StreamAndDiskTests`, `AwsWireAndRebaseTests`, `OptionPropagationAndScaleTests` |
| **Tier 2** | Strict real-AWS loopback emulator rejecting `ListObjectsV2`/`ListObjectVersions`/`DeleteObject`/`?versionId=` on `*--table-s3`, 16-cell `V2 × V3 × COW × MOR × 4 AWS modes` differential matrix, multi-spec partition & schema evolution, WAP/branches/tags, LF faults, multi-thread concurrency, lost-ACK `reconcile()`, and end-to-end RAM/disk cache matrix | Hosted CI (every PR) | [test_aws_remote_writes.py](../tests/iceberg/test_aws_remote_writes.py) (`qualify_aws_glue_s3tables.py`) |
| **Tier 3** | Offline 1,000,000-row remote scale, resident vs tight-memory forced-spill MOR & COW `MERGE INTO`, real >=5 MiB/part multipart + abort + 503 retry, paired alternating uncached vs warm RAM vs fresh-session warm disk cache benchmark, and optional DuckDB/Java cross-engine interop | Local / offline isolation (`offline.sh` + `watch_resources.py`) | [qualify_aws_scale_and_cache.py](../scripts/iceberg/qualify_aws_scale_and_cache.py), [qualify_java_v3_interop.py](../scripts/iceberg/qualify_java_v3_interop.py), [v3_cross_engine_roundtrip.py](../scripts/iceberg/v3_cross_engine_roundtrip.py) |
| **Tier 4** | Opt-in live non-production AWS acceptance, multipart, KMS, YAML multi-catalog session init, optional live scale/concurrency/soak, DuckDB readback, and `--cleanup-prefix` recovery | Operator-dispatched non-prod AWS account only | [qualify_aws_live.py](../scripts/iceberg/qualify_aws_live.py) |

> [!CAUTION]
> Never point Tier 4 at production tables, production S3 buckets, or long-lived IAM admin keys. Never commit credentials or raw machine reports to the repository.

---

## Tier 3 · Running the Offline 1M-Row Scale, Spill & Paired Cache Benchmark

Verify the 1,000,000-row S3 Tables & Glue workflow completely offline under Linux loopback isolation ([offline.sh](../scripts/iceberg/offline.sh)) and resource supervision ([watch_resources.py](../scripts/ci/watch_resources.py)):

```bash
scripts/iceberg/offline.sh python scripts/ci/watch_resources.py \
  --report /tmp/repark-scale-resources.json -- \
  python scripts/iceberg/qualify_aws_scale_and_cache.py \
    --rows 1000000 \
    --runs 3 \
    --multipart-part-mib 5 \
    --output /tmp/repark-scale-cache-report.json
```

The [remote cache study](../tools/benchmarks/iceberg-remote-cache.md) records the paired timings, request and byte counts, and resource use from two runs of this command with `--runs 8`.

For [persistent cache recovery](../tools/benchmarks/iceberg-remote-cache.md#interrupted-publication-and-concurrent-eviction), use a dedicated local directory with a common payload budget. Stop older writers before sharing the directory among upgraded workers. Recovery relies on all writers taking the SQLite write lock during publication and eviction. Reserve extra disk space for the SQLite files, temporary writes and possible orphan files after an interrupted operation. The budget covers indexed payloads. Clean opens verify the index under a read snapshot without taking the SQLite writer lock (acquiring the writer lock only when repair or eviction is needed), while `cache_meta` keeps write accounting O(1) and warm `TryRead()` calls throttle SQLite `last_access_ms` updates. [Startup cost](../tools/benchmarks/iceberg-remote-cache.md#reducing-allocations-during-recovery) still scales with the number of files to reconcile, so reuse a session across a batch when possible.

Add `--verify-interop` when running in an environment with `duckdb` (and pre-installed `iceberg` + `httpfs` extensions) to cross-check RePark .NET's S3-backed Iceberg tables from DuckDB.

---

## Tier 4 · Live Non-Production AWS Qualification (`qualify_aws_live.py`)

### Safety Guards (Fail-Closed)

Before making any network or AWS API call, [qualify_aws_live.py](../scripts/iceberg/qualify_aws_live.py) enforces:

1. `REPARK_AWS_LIVE_CONFIRM=nonprod` must be set in the environment (legacy `QENGINE_AWS_LIVE_CONFIRM` accepted as fallback).
2. Temporary AWS credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and recommended `AWS_SESSION_TOKEN`) must come only from the process environment.
3. Disposable namespace names are generated as `repark_qual_<12-hex>` and rejected if any prefix, bucket, KMS key, or ARN contains production-like tokens (`prod`, `production`, `live`, `main`, `master`, `default`, `billing`, `finance`, `customer`, `pii`).
4. `SIGINT` and `SIGTERM` traps + `finally` execute LIFO teardown (`DROP TABLE ... PURGE`, `DROP NAMESPACE`) automatically. Glue S3 cleanup is strictly scoped to `s3://<warehouse>/repark_qual_<hex>/`.
5. The JSON report scrubs AWS keys, session tokens, 12-digit account IDs, KMS key IDs, and local home paths before printing or writing to `--output`.

### Running Tier 4

1. Validate configuration offline first (`--dry-run-config` makes zero network calls):

```bash
export REPARK_AWS_LIVE_CONFIRM=nonprod
export AWS_ACCESS_KEY_ID="<STS_ACCESS_KEY>"
export AWS_SECRET_ACCESS_KEY="<STS_SECRET_KEY>"
export AWS_SESSION_TOKEN="<STS_SESSION_TOKEN>"

python scripts/iceberg/qualify_aws_live.py \
  --dry-run-config \
  --region us-east-2 \
  --glue-catalog-id 111122223333 \
  --warehouse-s3 s3://my-nonprod-warehouse/repark-qual/ \
  --s3tables-bucket-arn arn:aws:s3tables:us-east-2:111122223333:bucket/my-nonprod-tables
```

2. Execute full live V2/V3 × COW/MOR qualification (including real `--multipart-mib 68`, optional `--kms-key-id`, YAML multi-catalog init, optional `--scale-rows 1000000`, `--concurrency 3`, `--soak-minutes 5`, and `--verify-duckdb`):

```bash
python scripts/iceberg/qualify_aws_live.py \
  --region us-east-2 \
  --glue-catalog-id 111122223333 \
  --warehouse-s3 s3://my-nonprod-warehouse/repark-qual/ \
  --s3tables-bucket-arn arn:aws:s3tables:us-east-2:111122223333:bucket/my-nonprod-tables \
  --multipart-mib 68 \
  --scale-rows 100000 \
  --concurrency 3 \
  --output /tmp/repark-aws-live-report.json
```

3. Recover leftovers after an interrupted run (strictly restricted to `repark_qual_*` namespaces) and confirm zero residuals:

```bash
python scripts/iceberg/qualify_aws_live.py \
  --region us-east-2 \
  --glue-catalog-id 111122223333 \
  --warehouse-s3 s3://my-nonprod-warehouse/repark-qual/ \
  --s3tables-bucket-arn arn:aws:s3tables:us-east-2:111122223333:bucket/my-nonprod-tables \
  --cleanup-prefix repark_qual_<hex>
```
