# Arrow hash shuffle

A protocol-3 shuffle action executes an ordinary C# query and writes its result into local Arrow IPC streams. Each row goes to one bucket. Workers using hash version 1 send an equal composite key to the same bucket when their ordered key types and bucket counts match. Within a bucket, each worker preserves its input order.

## Worker protocol

```json
{
  "version": 3,
  "action": "shuffle",
  "sources": {"orders": "/data/orders.arrows"},
  "sql": "SELECT customer_id, amount FROM orders",
  "shuffle": {
    "keys": ["customer_id"],
    "buckets": 8,
    "directory": "/exchange/private-map-attempt",
    "maxOutputBytes": 1073741824
  }
}
```

The request can supply a normal `plan` in place of `sql`. Provide an existing empty directory reserved for this attempt, one or more unique case-sensitive output column names, 1 through 256 buckets, and a positive signed 64-bit total byte limit. The C# embedding API is `HashShuffle.Write(relation, keys, buckets, directory, maxOutputBytes, token)`.

Success returns a JSON object with `hashVersion: 1`, the worker process ID in `workerPid`, the machine name in `workerHost`, and a `partitions` array ordered by bucket number. Each entry contains `bucket`, `rows`, `bytes`, and the relative `file` name, such as `bucket-00003.arrows`. Every bucket receives the complete output schema and IPC end marker, including buckets with zero rows. Byte counts cover the entire file. Map attempts must use the same hash version and bucket count throughout the exchange.

## Hash version 1

Use unsigned 64-bit arithmetic modulo 2⁶⁴. Start at FNV-1a offset basis `14695981039346656037`. For every byte `b` in the following encoding, update `h = (h XOR b) * 1099511628211`. Encode every multi-byte integer in little-endian order.

1. Write the version byte `01`, then the number of keys as an unsigned 32-bit integer.
2. Write one type descriptor per key, in key order, using the table below.
3. For each key in the same order, write `00` for null, or `01` followed by its non-null payload.

| Key type | Descriptor bytes | Non-null payload |
| --- | --- | --- |
| Null | `00` | All values use the null marker |
| Boolean | `01` | One byte, zero or one |
| Int32 | `02` | Four-byte two's-complement integer |
| Int64 | `03` | Eight-byte two's-complement integer |
| Double | `04` | IEEE 754 binary64 bits. Both signed zeros use zero bits. Every NaN uses `0x7ff8000000000000`. |
| String | `05` | Unsigned 32-bit UTF-8 byte length, then the UTF-8 bytes |
| Date32 | `06` | Signed 32-bit days since the Unix epoch |
| Timestamp | `07`, unit byte, unsigned 32-bit UTF-8 timezone length, timezone bytes | Signed 64-bit epoch count in the descriptor's unit |
| Decimal128 | `08`, one-byte precision, one-byte scale | Signed 128-bit two's-complement unscaled coefficient |

The timestamp unit byte is 0 for seconds, 1 for milliseconds, 2 for microseconds, or 3 for nanoseconds. A timezone-free timestamp has a zero-length timezone. Field names, field nullability, batch boundaries and schema metadata do not participate in routing. Strings preserve the original Arrow UTF-8 sequence without Unicode normalization. Only the hash canonicalizes NaNs and signed zeros. Output streams preserve the input values.

After the last payload, apply the 64-bit MurmurHash3 finalizer and compute an unsigned remainder.

```text
h = (h XOR (h >> 33)) * 0xff51afd7ed558ccd
h = (h XOR (h >> 33)) * 0xc4ceb9fe1a85ec53
h = h XOR (h >> 33)
bucket = h % bucketCount
```

### Reference vectors

| Ordered key values | Final hash in hex | Bucket with 17 buckets |
| --- | --- | ---: |
| Int32 42 | `83692b3504155510` | 16 |
| Double +0 or −0 | `e5ee9de74a39b383` | 4 |
| Double NaN | `e247f44029e9482a` | 7 |
| Double null | `a98cf896b54e58a0` | 7 |
| String `蝶` | `0fdf3bb05e5744a7` | 5 |
| Decimal128(38,3) −12.345 | `bdeed0b48804e9de` | 16 |
| Timestamp(ns, UTC) −1 | `aa8681d4f2ae8500` | 4 |
| Boolean true, Date32 −1 | `f49b8cf092b5006c` | 7 |
| Strings `a`, `bc` | `50b2d8c6d33414bc` | 4 |
| Strings `ab`, `c` | `9ea499a724848faa` | 1 |
| Null-typed null | `419676c4fd20ac5b` | 6 |

## Resource use and publication

The writer visits one input record batch at a time. A stable counting sort routes indices in chunks of up to 8,192 rows targeting 4 MiB of estimated column payload. It gathers one bucket sub-batch at a time and reuses contiguous Arrow slices. A single large row travels as a slice. The chunk target covers the shuffle's gather work. Upstream batch storage, Arrow serialization buffers, and filesystem buffers also contribute to process memory. The fanout bounds open descriptors to one data stream per bucket.

The writer charges headers, padding, payloads and end markers against one output quota before each write. It exclusively creates the bucket files, flushes each completed file to disk and returns the manifest after successful writes. A handled cancellation, input failure or quota violation removes files created by that attempt. A killed process can leave partial files in its private directory. The coordinator must discard an incomplete attempt and publish only a successful manifest. Durable publication also requires synchronizing the directory entries on the target filesystem. Use a new attempt directory for a retry.
