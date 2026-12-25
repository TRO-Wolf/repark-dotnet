# Native bounded S3 reads

`IcebergS3FileIO` implements `IIcebergFileIO` for metadata and exposes pinned range
reads and bounded local staging for existing Parquet readers. It uses .NET HTTP
and cryptography APIs and adds no AWS or Iceberg packages.

Construction requires an explicit HTTPS endpoint origin, region, bucket/prefix
grants, credential provider and scratch policy. HTTP is supported only on loopback
for protocol fixtures. Requests use path-style S3 URLs. Grants are ordinal and
bucket-specific; nonempty prefixes end in `/`. User info, queries, fragments,
encoded separators, control characters and dot segments in S3 locations fail
before credentials are requested. Object keys retain repeated slashes and are
UTF-8 escaped without changing their logical identity.

`Create` owns a transport with redirects, cookies and automatic decompression
disabled. For the injectable `HttpClient` constructor, the application must enforce
those same handler settings and disable implicit/default credentials. The client
requires empty default headers, never rewrites endpoints or follows region
redirects, and rejects changed final request URIs. Externally injected handler
settings cannot be inspected through `HttpClient`.

`InspectAsync` requires HEAD length and a strong ETag and retains the version ID.
`ReadRangeAsync` sends `Range`, `If-Match` and the pinned `versionId`, then requires
exact status 206, Content-Range, content length, ETag, version and actual bytes.
An empty interval produces no GET. ETags are opaque identity fences, not assumed
to be MD5 hashes. Responses are never accepted as whole-object replacements for
requested ranges. The signer follows the
[AWS S3 SigV4 header contract](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html);
three published AWS signatures are independent test vectors.

The application implements `IIcebergS3CredentialProvider` to obtain or refresh IAM
role/session credentials. The provider runs for every signed attempt, including
retries. Expired credentials fail before HTTP; session tokens are signed and
remain request-scoped. There is no implicit environment/profile/IMDS discovery,
OAuth, credential logging or live credential requirement. The provider owns role
assumption, expiry skew and proactive refresh. Access denials and identity changes
are not retried. Network failures, timeouts, truncated reads and selected transient
HTTP statuses have a bounded retry count and cancellation-aware backoff.

Metadata reads have a per-object memory cap and are assembled from bounded fenced
ranges. Concurrent HTTP requests are admitted through a semaphore. `StageAsync`
reserves the full object length and one file slot before creating an attempt-owned
local file, copies bounded ranges and returns `IcebergS3StagedFile.Path`. Dispose
the staged file after the Parquet reader closes. Disposal or failed/cancelled
staging deletes the file and releases its reservation. Cleanup failures remain
visible and retain quota; staged disposal can be retried. No cross-process scratch
sharing or crash-orphan deletion is claimed. Scratch limits apply per FileIO
instance; the host must assign isolated scratch roots and account for all instances.

Tests use public AWS signing constants, a local HTTP protocol stub and checked-in
independent Java Parquet bytes. No external services, AWS SDK, live account or
credentials are used. Conditional single-object uploads are restricted to the [REST publication coordinator](../../Catalogs/Rest/IcebergRestWriter.cs). Multipart uploads, remote signing, S3 Tables, access-point ARNs, automatic region discovery and live AWS qualification remain outside this profile.
Primitive Parquet projection can use sparse staging on supported sparse-file
platforms. The reader first fetches a pinned 64 KiB tail, validates a footer of at
most 16 MiB, then invokes the native planner. That planner resolves durable field
IDs, includes hidden equality/filter keys, and applies the same conservative
row-group statistics tests as execution. All requested chunk intervals are
validated against the data region and admitted before any page GET. Header and
footer framing are verified against S3. External chunks, encrypted chunks,
oversized logical objects and unbudgeted ranges fail explicitly. A changed plan
cannot read holes from a previously staged projection. Windows currently uses
full quota-bound staging because sparse allocation is not qualified there.

Transfer profiles report S3 Parquet object bytes, consumed body bytes and GET
attempts, including retries. Per-action staging sessions retain object fencing
and deterministic cleanup. Host environment profiles cap total scratch bytes
and independently cap logical object size; lowering a transfer budget never
disables the logical object bound.
