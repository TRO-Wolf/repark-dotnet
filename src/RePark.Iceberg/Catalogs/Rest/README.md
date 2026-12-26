# Native REST catalog

`IcebergRestCatalog` implements config negotiation, namespace and table listing,
and loading validated v2 and v3 table metadata. The baseline wire contract is the
[Apache Iceberg 1.6.1 REST OpenAPI](https://github.com/apache/iceberg/blob/apache-iceberg-1.6.1/open-api/rest-catalog-open-api.yaml);
an optional `endpoints` config response narrows available read routes.

Use `CreateAsync` for the owned HTTP transport. It disables redirects and cookies.
`ConnectAsync` accepts a caller-owned `HttpClient`; its handler **must** disable
automatic redirects, cookies and implicit/default credentials. `HttpClient` does
not expose handler settings, so the client cannot verify that external transport
contract. Redirect responses and changed final request URIs are rejected. HTTPS
is required except for loopback protocol fixtures.

The bearer provider runs independently on every catalog request. Authentication
is never written to shared default headers, forwarded to FileIO, read from server
configuration, or embedded in error messages. Config precedence is server defaults,
client properties, then server overrides. A configured `uri` cannot replace the
authorized endpoint. A server prefix is escaped as relative path segments.

Namespace components use the REST unit separator and URI escaping. Page tokens
remain opaque query values. Page methods return one bounded page; asynchronous
list methods stop at missing/null tokens and reject repeated tokens and page-limit
violations. Listings reject duplicate and incorrectly scoped identifiers. Empty
table namespaces and exact `.`/`..` identifier segments are outside this profile.

`LoadTableAsync` parses and validates inline metadata before reading storage. It
then loads the immutable metadata location through the application's authorized
FileIO and requires semantic JSON equality, independent of property order. The
returned table retains the digest of the actual metadata object bytes for scan
pins. Every later plan still uses the native manifest planner. Optional vended
credentials (`X-Iceberg-Access-Delegation: vended-credentials`) are supported
when explicitly requested (`RequestVendedCredentials`); server scan plans,
remote signing, OAuth exchange, ETags and conditional refresh remain outside this
profile. FileIO remains responsible for storage grants and storage credentials.
No catalog or response cache is shared between identities.

Protocol tests use independent Java-generated metadata and an in-process HTTP
stub. A loopback socket test verifies that the owned transport cannot follow an
off-origin redirect. No external catalog, JVM or Python process is needed by the
.NET test suite.

The [conditional publication coordinator](IcebergRestWriter.cs) requires an explicitly advertised POST endpoint, a host-granted existing S3 table and a durable journal. See [recovery and limitations](../../../../docs/iceberg-recovery.md).
