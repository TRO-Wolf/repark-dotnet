# Native REST and S3 binding

The embedded API can bind a catalog revision asynchronously:

```csharp
Relation relation = await QueryEngine.BindIcebergAsync(
    restCatalog, new[] { "sales", "orders" }, engineOptions,
    snapshotId: historicalSnapshot, cancellationToken: cancellationToken);
```

`IcebergRestCatalog` supplies validated metadata through its injected authorized
FileIO. The native planner reads real Avro metadata and the existing .NET Parquet
and delete operators consume local read leases. `IcebergLocalFileIO`,
`IcebergS3FileIO` and explicit mapped wrappers use the same `BindIceberg(table)`
entry point. Local or S3 Parquet data is opened when the relation executes, not
when its schema is bound. The application keeps FileIO and transports alive until
all relation actions finish.

To retain a revision across refreshes, create an `IcebergScanPin` from a loaded
table. Reopen that exact revision with current authorized FileIO:

```csharp
IcebergScanPin pin = IcebergScanPin.Create(table, snapshotId: historicalSnapshot);
Relation pinned = await QueryEngine.BindIcebergAsync(pin, files, engineOptions,
    cancellationToken);
```

The second overload checks the metadata digest, UUID, snapshot and schema before
binding. It never consults a newer catalog head. Branch/tag schema selection is
preserved by the serialized pin. Pins contain immutable logical identities and
selectors; HTTP clients, bearer tokens, IAM credentials and scratch paths are not
serialized into them. Authentication remains in the application-owned catalog
and FileIO instances. Repeat actions create fresh staging sessions and recheck
storage access.

Staging caches stay within the configured S3 byte/file quotas and are released on
completion, early iterator disposal, cancellation and failures. Both delete types
are preflighted before any visible row is yielded. The current execution cache
retains leases until the action ends; oversized tables fail admission rather than
silently increasing scratch usage. The host must isolate and account for its
scratch roots. Cloud writes, delegated credentials and live AWS qualification
remain outside this read profile.

`RemoteIcebergScanTests` runs actual `QueryEngine.BindIceberg` relations against
the independently generated Java fixture over deterministic loopback REST and S3
servers. It checks current/historical rows, both deletes, refresh versus stable
pins, lazy data staging, repeated actions, access revocation, corrupt delete
responses, quotas, cancellation and cleanup. No Python, JVM, external cloud or
live credentials are used during these .NET tests.
