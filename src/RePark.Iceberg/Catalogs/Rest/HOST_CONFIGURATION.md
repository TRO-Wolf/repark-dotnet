# Native host remote read configuration

CLI and Python plans contain nonsecret connection hints. The host process must
independently authorize them through its environment before credentials, HTTP or
staging are used. A plan can narrow this policy and cannot expand it.

| Process variable | Meaning |
| --- | --- |
| `REPARK_ICEBERG_REST_ORIGIN` / `_ORIGINS` | Exact trusted REST scheme, host and port (or JSON array of up to 64 origins) |
| `REPARK_ICEBERG_REST_TOKEN` | Optional bearer credential; read per catalog request |
| `REPARK_ICEBERG_LOCAL_WAREHOUSE` / `_WAREHOUSES` | Authorized local root (or JSON array) for REST tables with local storage |
| `REPARK_ICEBERG_S3_ORIGIN` / `_ORIGINS` | Exact trusted S3 endpoint origin (or JSON array of up to 64 origins) |
| `REPARK_ICEBERG_S3TABLES_ORIGIN` / `_ORIGINS` | Exact trusted AWS S3 Tables endpoint origin (or JSON array) |
| `REPARK_ICEBERG_S3TABLES_BUCKET_ARN` / `_ARNS` | Exact trusted AWS S3 Tables bucket ARN (or JSON array of up to 64 ARNs) |
| `REPARK_ICEBERG_GLUE_ORIGIN` / `_ORIGINS` | Exact trusted AWS Glue endpoint origin (or JSON array) |
| `REPARK_ICEBERG_GLUE_CATALOG_ID` / `_IDS` | Exact trusted 12-digit Glue account ID or `"self"` (or JSON array) |
| `REPARK_ICEBERG_S3_ALLOWED_LOCATIONS` | JSON array of canonical `s3://bucket/prefix/` grants (optional when S3 Tables uses only managed `*--table-s3` buckets or vended credentials) |
| `REPARK_ICEBERG_SCRATCH_ROOT` / `_ROOTS` | Absolute trusted scratch root (or JSON array); requested directories must stay beneath it |
| `REPARK_ICEBERG_SCRATCH_MAX_BYTES` | Optional positive scratch quota, default 4 GiB |
| `REPARK_ICEBERG_REMOTE_CATALOG_WRITE` | Set to `1` to authorize remote catalog writes (alongside `REPARK_ICEBERG_REST_JOURNAL`) |
| `REPARK_ICEBERG_REST_JOURNAL` | Existing absolute private directory for the remote publication SQLite journal |
| `REPARK_ICEBERG_CACHE_ENABLED` | Set to `1` or `true` to enable bounded RAM (+ optional disk) caching |
| `REPARK_ICEBERG_CACHE_ROOT` / `_ROOTS` | Optional absolute trusted root (or JSON array) for persistent SHA-256-verified local disk cache |
| `REPARK_ICEBERG_CACHE_MAX_BYTES` | Optional positive persistent disk cache quota, default 4 GiB |
| `REPARK_ICEBERG_CACHE_MEMORY_BYTES` | Optional positive worker RAM cache quota, default 256 MiB |
| `REPARK_ICEBERG_CACHE_BLOCK_BYTES` | Optional aligned block size (64 KiB to 16 MiB), default 2 MiB |
| `REPARK_ICEBERG_CACHE_VALIDATION` | `immutable` (default, zero S3 HTTP on warm immutable objects) or `etag` |
| `REPARK_ICEBERG_CACHE_HEAD_TTL_SECONDS` | Optional non-negative table head cache TTL in seconds, default 0 (always live) |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | S3 credentials, read per signed attempt |
| `AWS_CREDENTIAL_EXPIRATION` | Optional credential expiry; invalid or expired values fail closed |

HTTPS is required. HTTP is allowed only for loopback endpoints. Origin matching
includes canonical host and port, so a plan cannot redirect environment
credentials to another service or port. Inline credential fields and unknown
configuration members are rejected. Storage grants and roots are rechecked when
metadata or data is accessed. Each S3 execution owns a private scratch child and
removes it after readers release their leases. Hosts must also account for
concurrent contexts and crash orphans.

Python can build storage hints with `local_storage` or `s3_storage`, then call
`NativeCatalog.rest(uri, storage=..., warehouse=...)`. These builders accept no
credentials. `max_stage_bytes` can narrow the per-frame fetched scratch budget;
the logical object bound remains separate. Pins retain immutable metadata
identity, snapshot and schema only. Worker subprocesses inherit their initial
environment; restart a worker to replace inherited credentials or policy.

The native .NET library also supports application-supplied token and IAM
credential providers directly. This host profile intentionally avoids arbitrary
environment-variable selectors, implicit credential discovery, redirects and
credential-bearing plan properties.
