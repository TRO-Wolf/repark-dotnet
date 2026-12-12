# Execution-scoped local read leases

`IcebergReadSession.Create(files)` adapts authorized local or S3 FileIO into
`IIcebergLocalReadSession`. Resolve a logical object path with its exact manifest
length. Local files are checked against the warehouse policy and byte count. S3
objects are inspected, fenced, staged and cached within the execution. Dispose
the session after all Parquet readers close to release every staged lease.

Custom FileIO can implement `IIcebergLocalReadSource`. A session is single-consumer
and owns only its leases; it does not dispose the application's FileIO, HTTP client
or credential provider. Schema binding opens no Parquet files. Repeated query
actions create new sessions, recheck storage access and clean up independently.

The current session caches staged files until execution ends. The S3 FileIO's
aggregate byte and file-count limits admit that cache; a table exceeding those
limits fails explicitly. Primitive Parquet scans can use `IIcebergRangeReadSession`
to stage a pinned footer and only native-planned column chunks for retained row
groups. Logical object size remains bounded separately from fetched scratch
bytes. Full staging still admits the complete object length. This is not an
eviction cache. A host must configure isolated scratch roots and account for all
FileIO instances.

`IcebergMappedFileIO` explicitly maps one canonical logical URI prefix to one
storage prefix. The inner FileIO still checks its own storage grants. Stored
metadata, manifests and position-delete path values retain their original
identities. This supports relocatable independent exports without rewriting
Parquet delete files or metadata bytes. Mapping rejects unrelated prefixes,
traversal, ambiguous escapes and user info/query/fragment prefixes. It owns no
inner transport or credentials.
