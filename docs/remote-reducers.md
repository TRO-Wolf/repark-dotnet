# Remote shuffle reducers

The hash shuffle can send grouping and equijoin buckets to native C# workers on independent Linux machines. Maps and the durable checkpoint live on the coordinator. Grouping sends one projected Arrow IPC bucket. A join sends the left and right streams for the same bucket. Each worker returns one Arrow IPC result over the mutually authenticated TLS connection initiated by the coordinator.

## Provision workers

Install the **same self-contained Linux platform wheel** and its locked PyArrow dependency on the coordinator and on each worker. The machines must use the same CPU architecture and support TLS 1.3 in their Python/OpenSSL build. Use a dedicated service account with access to the native host, its private scratch directory and its own TLS credentials. Protect the private keys and configure a private listener reachable from the coordinator.

Provision the operating-system libraries required by self-contained .NET applications. On Ubuntu 24.04 these include ICU 74 and OpenSSL 3. For a minimal image, install the following distribution packages. Other distributions and Ubuntu releases use their corresponding library versions. [Microsoft's .NET dependencies for Ubuntu 24.04](https://learn.microsoft.com/en-us/dotnet/core/install/linux-ubuntu-install?pivots=os-linux-ubuntu-2404#dependencies)

```bash
sudo apt-get install ca-certificates libc6 libgcc-s1 libgssapi-krb5-2 libicu74 libssl3t64 libstdc++6 tzdata zlib1g
```

Before binding its listener, the worker runs a native grouped reduction containing a UTF-8 key, nulls and an exact 28-digit decimal. It checks the Arrow result schema, row count and expected values. A missing runtime dependency or incorrect native result fails startup and the service supervisor receives a nonzero exit status.

Provision the coordinator with a client certificate carrying the `clientAuth` extended key usage. Issue each worker a `serverAuth` certificate with its DNS name or IP address in the subject alternative name. Install the appropriate private CA trust bundle on each side. Calculate the coordinator leaf certificate fingerprint from DER bytes. This value can be distributed to each worker as configuration.

```bash
openssl x509 -in coordinator.pem -outform DER | sha256sum
```

Start the service on each worker's IPv4 listener. Replace the fingerprint with the 64 lowercase hexadecimal characters from the preceding command. The scratch directory is dedicated to this service and must permit local `flock`.

```bash
/opt/repark/venv/bin/python -m repark_dotnet.remote \
    --listen 0.0.0.0 --port 7443 \
    --ca /etc/repark/ca.pem \
    --cert /etc/repark/worker.pem --key /etc/repark/worker.key \
    --coordinator-sha256 "$COORDINATOR_CERT_SHA256" \
    --scratch /var/tmp/repark-worker \
    --max-concurrency 2 --timeout-seconds 120 \
    --max-input-bytes 1073741824 --max-output-bytes 1073741824 \
    --max-memory-bytes 268435456 --max-spill-bytes 1073741824
```

Each service verifies the coordinator certificate against its CA and an explicit leaf fingerprint allowlist. Repeat `--coordinator-sha256` for overlapping client certificate rotation. The coordinator verifies the server certificate chain and subject alternative name. Bootstrap and rotate the credentials through the deployment's PKI. The client and server use Python's TLS client and server contexts. [Python TLS documentation](https://docs.python.org/3/library/ssl.html#ssl.SSLContext)

## Run the grouped shuffle

```python
from repark_dotnet.jobs import Partition
from repark_dotnet.remote import RemoteReducerPool
from repark_dotnet.shuffle import run_grouped_aggregate

pool = RemoteReducerPool(
    [("worker-a.internal", 7443), ("worker-b.internal", 7443)],
    ca="/etc/repark/ca.pem", cert="/etc/repark/coordinator.pem",
    key="/etc/repark/coordinator.key", timeout_seconds=180,
)
for worker in pool.ready():
    print(worker["worker"], worker["workerHost"], worker["servicePid"], worker["binarySha256"])

job = run_grouped_aggregate(
    [Partition("monday", "/data/monday.parquet", "parquet"),
     Partition("tuesday", "/data/tuesday.parquet", "parquet")],
    "/data/checkpoints/region-sales",
    keys=["region"], metrics=[{"fn": "sum", "column": "sales", "name": "total"}],
    reducers=4, max_workers=2, max_attempts=3, backend=pool,
)
for batch in job.iter_batches():
    print(batch.to_pylist())
```

An endpoint can also be a `(connect_host, port, tls_server_name)` tuple when using forwarded ports. The third element is the identity that the worker certificate must contain. The optional readiness call checks every configured endpoint. Each reduction also verifies the destination's native binary digest, build fingerprint and runtime identity before sending the bucket. Keep the installed runtime and package immutable while the service runs. The worker accepts up to 256 grouping columns and 256 named `sum`, `avg`, `min`, `max`, `min_by`, `max_by` or `count` aggregates. An ordered metric must name both its value and order source columns (wire fields `column` and `orderBy`); arbitrary expressions and extra fields are still rejected. Names may contain up to 1,024 characters and must exclude control characters below U+0020. The service constructs the same native grouping plan used locally and assigns its own input and spill paths.

### Join two shuffled inputs

Pass the same pool as the join job's `backend`. The worker supports `inner` and `left` equijoins on one to 256 unique, same-named key columns. Both sides must have matching key types, including decimal and timestamp parameters. Matching duplicate keys produce every matching pair. A null in any key prevents a match. A left join emits unmatched left rows with null right-hand values. The worker uses the native join's output schema and can spill its state within the requested native quota.

```python
from repark_dotnet.shuffle import run_partitioned_join

orders = [Partition("orders", "/data/orders.parquet", "parquet")]
customers = [Partition("customers", "/data/customers.parquet", "parquet")]
joined = run_partitioned_join(
    orders, customers, "/data/checkpoints/order-customers",
    keys=["customer_id"], how="left", reducers=4, max_workers=2, backend=pool,
)
for result in joined.reducers:
    print(result.worker, result.left_rows, result.right_rows, result.rows)
```

For each attempt, the coordinator declares both streams' lengths, SHA-256 values and row counts up front. The worker checks these declarations and its quotas before authorizing the left upload. It verifies the full left stream before authorizing the right upload, then verifies the right stream before invoking the native join. A missing, interrupted or corrupt side releases the attempt's scratch reservation and staged files. The existing single-input grouped wire exchange retains its original request and response frames.

## Capacity and recovery

The wire protocol uses length-prefixed JSON control frames capped at 64 KiB and transfers files in chunks of at most 64 KiB. Input and result lengths are checked against coordinator and worker limits. Both receivers verify the SHA-256 digest, complete IPC stream and row count. The coordinator publishes a reducer winner after it receives and verifies the full result. Retrying a lost transfer can repeat computation. Durable reducer output remains single-winner, and restarting a coordinator with the same job checkpoint reuses completed buckets.

`--max-concurrency` bounds simultaneous accepted connections, including TLS handshakes and idle uploads. An occupied service can reject connections. Retryable network loss selects the next endpoint on the next attempt. A certificate mismatch, invalid aggregate, checksum error or exceeded data quota ends that attempt with a classified error. Disconnecting during native execution cancels that attempt. Transfers, native execution and reply share the worker deadline. Run the service under the deployment's supervisor for restart after host or process loss.

The client uses one monotonic per-attempt deadline across DNS resolution, all candidate TCP addresses, the TLS handshake, upload, execution and result transfer. It checks cancellation while waiting. Numeric connect addresses bypass DNS while the TLS server name still controls certificate verification. System hostname lookups can outlive a timed-out caller. At most four such lookups run per coordinator process. They keep their slots until the OS resolver returns, and additional hostname attempts receive retryable `remote_unavailable` while all slots are occupied.

Each attempt may retain its input files, one output file and native spill in its private directory. `--max-input-bytes` bounds each file individually. `--max-transfer-bytes` bounds the logical input and result bytes together, defaulting to 3 GiB per attempt. Input bytes consume this allowance first. The native output cap is the smaller of the remaining transfer allowance and the configured output cap. Control frames and TLS overhead are additional network traffic.

`--max-scratch-bytes` defaults to 16 GiB across active attempts of one service. Before upload the worker reserves the total declared input bytes, the effective output cap and, when spilling is requested, the effective spill cap. A request whose reservation exceeds the service budget receives `resource_limit`. When active requests temporarily hold the available capacity, the worker returns retryable `worker_busy`. Set realistic result and spill caps when provisioning a small scratch volume. Reservations cover logical Arrow and spill file bytes. Allow additional space for filesystem blocks, runtime files, metadata and logs. Use a dedicated scratch directory for each service process.

Worker memory settings cap native retained operator state. Reserve additional capacity for Python, Arrow codecs, the CLR and OS cache. A cgroup or container can enforce an overall process budget. Normal completion, rejected transfers and cancellation reclaim attempt files. Following hard process loss the guardian stops the native process, and worker startup reaps abandoned directories after their leases clear.
