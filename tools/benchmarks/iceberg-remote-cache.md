# Remote Iceberg block cache

**Decision.** Keep the opt-in RAM and disk caches. Against a loopback S3 emulator, a warm RAM-cache query took 0.28–0.31 of the time of the same query run a second time in an uncached session. A fresh worker reading a warm disk cache took 0.60–0.65 of a fresh uncached session. A fresh worker with an empty cache took 0.66–0.68. The cache reads whole 2 MiB blocks, so a cold cached query sent 6 GET requests for 3.47 MB where the uncached query sent 126 GET requests for 452 KB. Latency, throughput and egress cost against live AWS are unmeasured.

The caches arrived in [#61](https://github.com/TRO-Wolf/repark-dotnet/pull/61) and [#62](https://github.com/TRO-Wolf/repark-dotnet/pull/62) with correctness tests but no recorded timing. [#64](https://github.com/TRO-Wolf/repark-dotnet/pull/64) added the [paired runner](../../scripts/iceberg/qualify_aws_scale_and_cache.py). This study corrects the runner's control and records its first results.

## What the runner compares

The runner starts the strict [S3 Tables and Glue loopback emulator](../../scripts/iceberg/qualify_aws_glue_s3tables.py) in its own process. It then creates a 1,000,000-row merge-on-read Iceberg v2 table in each catalog. The data is 3.46 MB of Parquet. Every timed action runs this query and checks the count and exact sum:

```sql
SELECT COUNT(*) AS n, SUM(total_volume) AS vol, ROUND(AVG(close), 2) AS avg_close FROM <catalog>.scale.bars_mor
```

Every session uses a 1 GiB state limit with spill enabled, four execution workers and four Parquet readers. Cached sessions add a 256 MiB RAM cache, a 1 GiB disk cache, 2 MiB blocks, immutable validation and no catalog head reuse. Each round runs one uncached session and one cached pair. Rounds alternate which runs first. Each cached round gets an empty cache directory.

| Measurement | Session | Control for |
| --- | --- | --- |
| Uncached, fresh session | First query of a new worker, cache off | Cold cache and warm disk |
| Uncached, second query | Second query of the same worker, cache off | Warm RAM |
| Cold cache | First query of a new worker, empty cache | |
| Warm RAM | Second query of the same cached worker | |
| Warm disk | First query of a second new worker on the populated cache directory | |

### Correcting the control

The first version of the runner divided warm RAM time by the uncached fresh-session time. The first query of a session also starts the worker process. That start-up accounted for about 230 ms of the 338 ms uncached median. The old ratio reported warm RAM reads at 0.09–0.10 of uncached time, roughly 10×. Comparing like with like gives 0.28–0.31, roughly 3.2–3.5×. The runner now times a second uncached query in each uncached session and uses it as the RAM control. First queries are compared only with first queries.

## Results

Each cell is the median of 8 rounds, in milliseconds, with the observed range. Run 1 was pinned to logical CPUs 48–63 while a .NET build and test run used the same host. Run 2 was pinned to CPUs 16–31 on a lightly loaded host, with a load average of 3–5 on 64 logical CPUs.

| Run | Catalog | Uncached, fresh | Cold cache | Warm disk | Uncached, second query | Warm RAM |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | S3 Tables | 338.20 (330.15–354.39) | 227.82 (207.30–252.96) | 224.02 (202.51–237.69) | 106.58 (99.87–129.76) | 33.18 (31.00–43.17) |
| 1 | Glue | 337.97 (318.04–364.69) | 231.74 (219.71–257.99) | 208.29 (184.83–247.34) | 108.95 (101.67–115.26) | 34.30 (32.34–40.39) |
| 2 | S3 Tables | 359.52 (336.19–394.41) | 238.58 (206.95–257.09) | 213.96 (187.73–230.95) | 112.12 (100.68–126.06) | 31.73 (27.67–42.40) |
| 2 | Glue | 339.79 (313.51–355.05) | 231.23 (207.72–243.44) | 220.93 (195.11–258.12) | 101.95 (96.60–106.62) | 31.84 (27.48–34.19) |

| Run | Catalog | Cold cache ÷ uncached fresh | Warm disk ÷ uncached fresh | Warm RAM ÷ uncached second query |
| --- | --- | ---: | ---: | ---: |
| 1 | S3 Tables | 0.674 | 0.662 | 0.311 |
| 1 | Glue | 0.686 | 0.616 | 0.315 |
| 2 | S3 Tables | 0.664 | 0.595 | 0.283 |
| 2 | Glue | 0.680 | 0.650 | 0.312 |

No measurement in either run reversed direction. The ranges of the cached modes never overlap the range of their control.

## Requests and bytes

A separate profiling pass ran after the timed rounds, so profiling never affected the timings. The counts were identical in both runs and both catalogs, apart from a few dozen bytes of catalog metadata.

| Query | S3 GET | S3 HEAD | Bytes fetched from S3 | Served from cache |
| --- | ---: | ---: | ---: | ---: |
| Uncached, first and second query | 126 | 4 | 452,432 | — |
| Cold cache | 6 | 3 | 3,468,194 | — |
| Warm RAM | 0 | — | 0 | 20 RAM hits, 23.4 MB |
| Warm disk, fresh worker | 0 | — | 0 | 6 disk hits, 7.7 MB |

An uncached query reads only the projected column chunks, in 126 ranged requests. The cache rounds each read up to a whole 2 MiB block. That cuts the request count by 95%, but it fetched 7.7 times as many bytes, which covers the whole table. Most of the cold-cache gain on loopback therefore comes from fewer requests, and on this emulator each request is expensive. Real S3 charges per request and adds per-request latency, which favors the cache. It also charges egress and limits bandwidth, which counts against reading 7.7 times the bytes. Neither effect is measured here. Before recommending the cache for wide tables with narrow projections, measure the block size against the projected fraction.

Cache hit bytes count each access, so they exceed the table size when a query reads the same block more than once.

## Resources

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled the whole runner process tree, including the emulator and the workers, once per second. The peak sampled RSS was 553 MiB in run 1 and 575 MiB in run 2. Available RAM never fell below 87 GiB. The disk cache was capped at 1 GiB, and its use was not sampled. Each run took 68 seconds, which includes generating the data, the MERGE, UPDATE, DELETE and OPTIMIZE steps, and a real 5 MiB multipart upload with an abort and a 503 retry. All of those steps passed in both runs.

Not measured: managed allocation and GC activity per mode, cache eviction under memory pressure, concurrent sessions sharing a disk cache, tables larger than the RAM cache, and any live AWS endpoint.

## Reproduce

Both runs used a Release wheel built from `2806c7800c04` with .NET SDK 11.0.100 on Linux 6.8 x86-64, an AMD Ryzen Threadripper 3970X, CPython 3.12.3 and PyArrow 26.0.1. The wheel's SHA-256 was `586983230eafc43645855af8aa8bfd221989c08bc35cc5778852ea51408420a4`. Both runs used the same timing code, from the branch that adds this page. Run 1 predates the change that added byte counts to the cold-cache profile and the `qengine_version` field.

```bash
uv run --no-project --python 3.12 --with build==1.6.1 python scripts/build_wheel.py --out "$WHEEL_DIR"
uv venv --python 3.12 "$VENV"
uv pip install --python "$VENV/bin/python" --require-hashes -r scripts/runtime-linux-py312.lock
uv pip install --python "$VENV/bin/python" --no-deps "$WHEEL_DIR"/qengine-*.whl
taskset -c 16-31 scripts/iceberg/offline.sh "$VENV/bin/python" scripts/ci/watch_resources.py \
  --report "$OUT/resources.json" --disk-path /tmp -- \
  "$VENV/bin/python" scripts/iceberg/qualify_aws_scale_and_cache.py \
    --rows 1000000 --runs 8 --multipart-part-mib 5 --output "$OUT/report.json"
```

Keep `$OUT` and `$VENV` outside the repository. The report records every sample, the profile counters and the MERGE, UPDATE, DELETE and OPTIMIZE timings.

## Projection and pressure follow-up

The [projection runner](../../scripts/iceberg/qualify_iceberg_cache_projection.py) reuses the strict loopback emulator and native session helper above, without the unrelated DML and multipart steps. It creates one disposable Glue table with two integer columns and eight nullable, high-entropy string columns. The default 65,536 rows use 128-character payloads. The runner checks the actual compressed Parquet size and refuses a pressure study unless it exceeds both the 8 MiB RAM and 16 MiB disk cache budgets. `--allow-small-dataset` is reserved for a smoke control and leaves the missing pressure visible in the report.

For each 64 KiB and 2 MiB block size, the narrow query aggregates the two integer columns. The wide query also reads every payload column, checking its exact minimum, maximum and total non-null length. Every timed action checks the exact aggregate values and Arrow types against independently generated expectations, then compares the Arrow schema with the uncached reference. Only the cached sessions enable the cache.

Each round uses fresh sessions and an empty cache directory. The runner alternates uncached-first and cached-first order. Each record names the action and its control.

| Action | Worker and cache state | Timing control |
| --- | --- | --- |
| `uncached_fresh` | First action, caching disabled | Cold cache and disk revisit |
| `uncached_second` | Second action in that uncached worker | RAM revisit |
| `cold_cache` | First action, empty RAM and disk caches | |
| `ram_revisit` | Second action in the cached worker | |
| `disk_revisit_fresh` | First action in a new worker, existing disk cache | |

The RAM revisit can read from RAM, disk and S3. A table larger than the cache does not imply that the narrow projected working set exceeds the cache. The disk revisit starts with empty RAM, but can also miss or evict under pressure. Neither revisit is assumed to produce zero GETs. Inspect the measured bytes and hit deltas before calling a tier warm.

The timer covers SQL planning through the complete one-row Arrow result. First actions include worker start and JIT. Validation and the cache statistics RPC run after the timer. The loopback emulator independently counts successful S3 object GET response payloads, including separate Parquet bytes and requests. It does not infer network traffic from cache hit counts. The report retains every timing, request/byte delta, RAM eviction delta and cache occupancy for each action. `cold_parquet_bytes_vs_uncached_ratio` uses measured Parquet bytes, excluding catalog/manifest noise. Cache hit bytes can count the same block repeatedly. They are not unique bytes fetched. The reported eviction counter covers RAM entries. Disk occupancy excludes the SQLite index and filesystem overhead.

Use an installed Release wheel. Set `VENV` and `OUT` to absolute directories outside the checkout, `WHEEL_SHA256` to the wheel digest and the Bash `CPUS` array to four allowed CPUs on distinct physical cores.

```bash
export DOTNET_PROCESSOR_COUNT=4 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1
taskset -c "$(IFS=,; echo "${CPUS[*]}")" scripts/iceberg/offline.sh \
  "$VENV/bin/python" scripts/ci/watch_resources.py --interval 0.1 \
    --min-free-ram-bytes 19327352832 --min-free-disk-bytes 21474836480 \
    --disk-path /tmp --disk-path "$OUT" --report "$OUT/projection-resources.json" -- \
  "$VENV/bin/python" scripts/iceberg/qualify_iceberg_cache_projection.py \
    --rows 65536 --runs 2 --payload-columns 8 --block-size-kib 64 2048 \
    --memory-mib 8 --disk-mib 16 --wheel-sha256 "$WHEEL_SHA256" \
    --output "$OUT/projection.json"
```

The [focused tests](../../tests/iceberg/test_iceberg_cache_projection.py) exercise deterministic nullable data, exact values and types, admission limits and a single pressure round with both projection widths. Keep the full sweep local. Repeat with the block sizes reversed before comparing latency. Use the same inputs, projections and limits for both wheels when testing an engine change.

### Projection results under pressure

**Keep caching opt-in and leave the block size unchanged.** The narrow query read 307,763 Parquet bytes uncached. At 2 MiB it fetched 73.30 times that on a cold cache and missed again on both revisits. At 64 KiB it fetched 4.07 times the uncached bytes and avoided Parquet GETs on both revisits. But the wide query made 541 cold GETs with the smaller blocks versus 36 with 2 MiB blocks and 35 uncached. It reread the entire file on both 64 KiB revisits. A global switch to smaller blocks would be expensive on this scan.

The installed `0.90.0` wheel at `7f3f181` matches the engine at `6b02c65`. Its SHA-256 is `3eb724daebeeaed50fa374973f68029cf9b2fceb78451c35fde29653c61891d1`. On a shared Threadripper 3970X the command above used CPUs 9, 25, 1 and 8, four lanes and readers, 256 MiB tracked memory and 2 GiB spill. Fixture `827bb5dc49ed5a0d29505d8536911b46b39803fa66e5125198ee55bd845d9071` produced one 35,396,955-byte Parquet file. All 40 answers matched and occupancy stayed within both budgets. The sampled process tree peaked at 550.6 MiB with at least 86.9 GiB available RAM and 383.7 GiB free disk.

GETs and bytes below cover Parquet payloads. A single count means both rounds agreed. Differing counts appear in uncached-first / cached-first order. Times are two-round medians including worker startup for fresh actions.

| Projection | KiB | Action | GETs | Parquet bytes | RAM hits | Disk hits | RAM evictions | Median ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| narrow | 64 | uncached_fresh | 17 | 307,763 | 0 | 0 | 0 | 402.8 |
| narrow | 64 | uncached_second | 17 | 307,763 | 0 | 0 | 0 | 49.6 |
| narrow | 64 | cold_cache | 20 | 1,252,699 | 13 | 0 | 0 | 348.7 |
| narrow | 64 | ram_revisit | 0 | 0 | 39 | 0 | 0 | 21.2 |
| narrow | 64 | disk_revisit_fresh | 0 | 0 | 13 | 23 | 0 | 251.5 |
| wide | 64 | uncached_fresh | 35 | 35,370,224 | 0 | 0 | 0 | 2,518.8 |
| wide | 64 | uncached_second | 35 | 35,370,224 | 0 | 0 | 0 | 737.7 |
| wide | 64 | cold_cache | 541 | 35,396,955 | 25 / 26 | 3 / 2 | 429 / 428 | 2,844.3 |
| wide | 64 | ram_revisit | 541 | 35,396,955 | 27 | 2 | 553 | 2,967.0 |
| wide | 64 | disk_revisit_fresh | 541 | 35,396,955 | 26 / 27 | 2 / 1 | 428 / 427 | 4,280.0 |
| narrow | 2048 | uncached_fresh | 17 | 307,763 | 0 | 0 | 0 | 351.6 |
| narrow | 2048 | uncached_second | 17 | 307,763 | 0 | 0 | 0 | 61.5 |
| narrow | 2048 | cold_cache | 22 | 22,559,414 | 8 | 0 | 19 | 576.5 |
| narrow | 2048 | ram_revisit | 14 / 16 | 14,425,435 / 16,522,587 | 10 / 9 | 3 / 2 | 20 | 138.4 |
| narrow | 2048 | disk_revisit_fresh | 14 | 14,425,435 | 8 | 5 / 6 | 19 / 20 | 358.0 |
| wide | 2048 | uncached_fresh | 35 | 35,370,224 | 0 | 0 | 0 | 2,145.1 |
| wide | 2048 | uncached_second | 35 | 35,370,224 | 0 | 0 | 0 | 686.4 |
| wide | 2048 | cold_cache | 36 | 37,239,478 | 18 / 20 | 1 | 27 | 2,274.0 |
| wide | 2048 | ram_revisit | 34 | 35,396,955 | 22 | 1 | 28 | 1,027.4 |
| wide | 2048 | disk_revisit_fresh | 34 | 35,396,955 | 20 | 2 | 27 | 2,111.3 |

These are loopback observations. Provider latency, throughput, egress cost, concurrent clients, historical snapshots, recovery, managed allocation and GC remain unmeasured.

### Sparse projections with a 2 MiB setting

**Select a smaller block only when the manifest indicates a small projection.** On December 23 the narrow query fetched 94.4% fewer Parquet bytes on an empty cache. Both revisits eliminated Parquet GETs. A wide cold read still took 36 GETs. Its median time rose 3.6% and the direction varied between pairs. Keep remote caching opt-in.

#### Where the bytes went

The [trace](../../scripts/iceberg/qualify_aws_glue_s3tables.py) compares each action with the uncached first read in that round. It counts unique intervals per immutable object, sums duplicates separately and checks served bytes against the independent emulator totals. Every action had a complete trace. Both wheels saw the same 35,396,955-byte file with SHA-256 `deeca2cb2353116e88480e27b964d433e0185ffd3ea25e808cd80ba3c9e16013`.

| Narrow read | GETs | Parquet bytes | Unique bytes beyond reference | Duplicate bytes |
| --- | ---: | ---: | ---: | ---: |
| Uncached reference | 17 | 307,763 | 0 | 0 |
| Prior cold cache | 22 | 22,559,414 | 20,409,128 | 1,842,523 |
| New cold cache | 20 | 1,252,699 | 944,936 | 0 |

The reference touched the four-byte header, 52,438 footer bytes and 255,321 bytes between them. All extra unique bytes came from that middle region, which includes indexes and padding. Ten prior requests totaling 10,485,760 bytes had no overlap with the reference. All new requests overlapped it. The emulator sees HTTP ranges after alignment and splitting. A request spanning multiple regions cannot identify which application read caused it. The new cold path still fetches 4.07 times the reference bytes.

The [native scan](../../src/QEngine/Storage/Iceberg/NativeIcebergScan.cs) includes equality-delete keys and required row-lineage IDs before considering a different layout. The [cached stream](../../src/QEngine.Iceberg/IO/Cache/IcebergCachedS3Stream.cs) uses 64 KiB blocks only when all these conditions hold.

- The selected set is nonempty and smaller than the manifest column-size map. Each selected size is present and positive and the total fits the file.
- The configured size is at least 512 KiB. The pinned file spans at least four configured blocks and the projected total is at most one eighth of one configured block.

Other reads retain the configured size. The manifest estimate never supplies offsets or determines which bytes the reader can access. On a miss the stream can borrow an existing same-scope, same-version configured block from RAM or disk, including the partial final block. The [native tests](../../tests/QEngine.Iceberg.Tests/IO/S3/IcebergS3FileIOTests.CacheProjection.cs) cover that transition, cancellation, malformed responses and principal and version changes. The measured cases reset caches between projection widths. The reverse transition can retain overlapping bytes in two layouts within the existing quotas.

The smaller [installed-wheel regression case](../../tests/iceberg/test_iceberg_cache_projection.py) also uses a configured 512 KiB block. On the same 3,317,480-byte file, the narrow read changed from two GETs and 696,040 bytes to three GETs and 171,752 bytes. Wide traffic stayed at eight GETs and 3,489,232 bytes. The extra narrow request matters on high-latency links.

#### Paired loopback results

The prior wheel at `bfc8762` matches the engine in `d6d68a1`. Its SHA-256 is `6211312ad35d283dc61cb34c0bacd4c4ea01437d220236357017a0da0f0ad67a`. The new engine at `c4deb9c` has wheel SHA-256 `b659990ef3df1322a7047e97e211b22c7141316daabeb5bec2fbc6d1f9b1aa3b`. Both are installed Linux x64 Release builds of 0.90.0. The harness at `0bfc206` records the checkout revision independently of the supplied wheel digest. The generated fixture digest was `827bb5dc49ed5a0d29505d8536911b46b39803fa66e5125198ee55bd845d9071`. The schemas and expected results agreed across all runs.

Repeat the [projection command](#projection-and-pressure-follow-up) with only `--block-size-kib 2048`, a distinct output directory per run and identical four-core affinity. Use `--runs 1 --trace-parquet-ranges` once per wheel for coverage. Tracing is bounded to 16 anonymous objects and 8,192 requests per action. Truncation or an identity mismatch fails qualification. For latency, omit tracing and run two rounds per invocation in prior, new, new, prior order. Each invocation reverses cached and uncached order between rounds. The run used a shared Threadripper 3970X, .NET 11.0.0, four execution lanes and readers, 256 MiB tracked state, 2 GiB spill, immutable validation and zero catalog head TTL.

| Projection and action | Prior GETs | New GETs | Prior median ms | New median ms |
| --- | ---: | ---: | ---: | ---: |
| Narrow uncached fresh | 17 | 17 | 336.4 | 286.9 |
| Narrow uncached second | 17 | 17 | 84.1 | 41.7 |
| Narrow cold cache | 22 | 20 | 344.3 | 209.7 |
| Narrow RAM revisit | 14–16 | 0 | 108.6 | 17.1 |
| Narrow disk revisit | 14–16 | 0 | 333.2 | 209.3 |
| Wide uncached fresh | 35 | 35 | 1,239.1 | 1,220.8 |
| Wide uncached second | 35 | 35 | 510.4 | 497.1 |
| Wide cold cache | 36 | 36 | 1,290.2 | 1,337.2 |
| Wide RAM revisit | 34 | 34 | 847.5 | 705.5 |
| Wide disk revisit | 34 | 34 | 1,426.2 | 1,377.0 |

Each median covers four untraced observations. Narrow cold medians by invocation went from 331.0 to 205.2 ms and from 377.2 to 209.7 ms. Wide cold medians went from 1,260.6 to 1,314.2 ms and from 1,400.4 to 1,371.4 ms. Both wheels fetched 37,239,478 bytes on wide cold reads and 35,396,955 bytes on each wide revisit. The prior wide disk revisit medians ranged from 1,293 to 4,227 ms. The uncached controls also varied. Use the traffic counts for the decision.

Narrow cold occupancy dropped from 8,135,003 to at most 1,276,797 RAM bytes and from 16,522,587 to at most 1,268,173 disk bytes. All recorded occupancy samples stayed within the 8 and 16 MiB limits. Maximum sampled process-tree RSS over the untraced runs was 527.8 MiB prior and 520.5 MiB new, including the emulator and generation. Test mixed projection orders across concurrent clients and files with many row groups before expanding selection. Provider latency, real egress cost and provider-side throttling remain unmeasured.

### Concurrent cache misses

At `3035855` the [read coordinator](../../src/QEngine.Iceberg/IO/Cache/IcebergS3BlockReads.cs) shares an outstanding transfer within a read session for a pinned object. A narrow read can join a covering wide request. When the narrow read starts first, a wide reader still needs bytes outside its range. [Controlled tests](../../tests/QEngine.Iceberg.Tests/IO/S3/IcebergS3FileIOTests.CacheConcurrency.cs) exercise both orders, cancellation by the first or last reader, blocked cache lookups, request saturation, failed transfers and retry. The focused suite of 70 S3 tests passed three consecutive runs under loopback isolation.

A separate installed-wheel check at `f81a1ad` used SHA-256 `dcd6fbd5df0499b1d179b01296203c2e9ef302e1224d1b37e1ae60cab5fc3903`. Run the [projection command](#projection-and-pressure-follow-up) once with `--rows 65536 --runs 1 --payload-columns 8 --block-size-kib 2048 --memory-mib 8 --disk-mib 16 --trace-parquet-ranges`. The counts below cover Parquet payload traffic against the loopback emulator.

| Projection | Cold bytes | Cold GETs | RAM revisit bytes | RAM GETs | Fresh disk revisit bytes | Disk GETs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Narrow | 1,252,699 | 20 | 0 | 0 | 0 | 0 |
| Wide | 37,239,478 | 36 | 35,396,955 | 34 | 35,396,955 | 34 |

This checks traffic under pressure in a single client. Provider latency, multi-file contention, cross-process work and recovery on a remote service remain unmeasured. Each read session coordinates its own requests.

### Multiple files and historical versions

The [read-session tests](../../tests/QEngine.Iceberg.Tests/IO/S3/IcebergS3FileIOTests.CacheSessions.cs) use the production stream factories, a controlled HTTP handler and a disk backend that always misses. The session opens factories on one thread before independent streams read concurrently. The test gates completion of the first GET until all four readers have reached the cache. A 512 KiB block takes eight 64 KiB requests, and only one request can be active at a time.

| Two-file test | Cold GETs | Cold payload | GETs after pressure and revisit |
| --- | ---: | ---: | ---: |
| Wide starts first on each file | 16 | 1,048,576 bytes | 40 |
| Narrow starts first on each file | 18 | 1,179,648 bytes | 42 |

With wide reads in flight, both narrow reads join the covering requests. In reverse order, each narrow read fetches one additional range. The RAM budget holds two full blocks including cache overhead. Two further wide reads evict the first file's block. Reloading it costs eight GETs. Its next narrow read hits the reloaded wide block.

The historical-version test changes both object heads while preserving lengths and ETags. Two new read sessions with separate principals each fetch their own narrow blocks. After eviction, the original session reads both original versions again using 16 GETs and no new HEAD requests. A separate three-file test cancels a shared request's first reader and the only reader queued for a second file. The surviving readers finish under the same request limit and the cancelled file can be retried.

These checks verify byte identity, transfers and cleanup at the pinned object layer. They do not exercise a remote catalog, disk persistence, snapshot expiration or provider throughput. To repeat, run the Release Iceberg suite under [loopback isolation](../../scripts/iceberg/offline.sh) with `--filter FullyQualifiedName~IcebergS3FileIOTests`.

### Persistent cache and worker restarts

[Native disk session tests](../../tests/QEngine.Iceberg.Tests/IO/S3/IcebergS3FileIOTests.CacheDiskSessions.cs) repeat both start orders on two objects with a 512 KiB wide block, 64 KiB requests, one request slot and a two-block RAM budget. Wide-first costs 16 GETs and narrow-first costs 18. Reading two more blocks costs 16 GETs and evicts the original RAM entries. Revisiting from disk adds zero GETs. Four simultaneous reads after cache disposal and reopen also add zero GETs. In the separate corruption test, one damaged old-version block requires eight GETs while the healthy old object hits disk. Equal lengths and ETags do not let other versions or principals share those bytes.

[Native snapshot scans](../../tests/QEngine.Tests/CachedS3StreamAndDiskTests.cs) check typed values, duplicates, nulls and delete visibility at snapshots 1001 and 1002 after reopening the cache and evicting RAM. Both reads reuse persisted Parquet bytes. The [Spark SQL test](../../tests/iceberg/test_spark_iceberg_sql_and_df_parity.py) adds a loopback Glue catalog, an append and six separate reader processes. It checks all ordered Arrow values for 4,096 original and 8,192 current rows. After appending, the historical read incurs zero Parquet GETs. Flipping a byte in one cached 64 KiB range without changing its length causes exactly one 65,536-byte Parquet GET on the next historical read. The repaired bytes match the original. For the final check two new processes first confirm empty RAM caches. They then start historical and current queries together against the same disk directory. Both report disk hits, both return the expected Arrow table and the pair incurs zero Parquet GETs. Metadata requests and writes are outside those counts.

Run the native tests above under loopback isolation, then use the installed wheel for the process test.

```bash
scripts/iceberg/offline.sh "$PYTHON" -m pytest -q \
  tests/iceberg/test_spark_iceberg_sql_and_df_parity.py -k cache_restart
```

### Interrupted publication and concurrent eviction

The [process tests](../../tests/iceberg/test_spark_iceberg_sql_and_df_parity.py) use synthetic Parquet files in a disposable Glue and S3 emulator. No remote credentials or production tables are involved. The tests compare two installed `0.90.0` Linux x64 Release wheels.

| Build | Runtime sources | Wheel SHA-256 |
| --- | --- | --- |
| A | `be5b8e7` | `b02c5bf24a5133822d808f18f6aa5b2c06df322da0cd24ed9f7b0c52090c21d4` |
| B | `b1dcc78` | `35483edd0b41cf342a76c40008d93c00725832fe06681026ecb58af56d71b2d2` |

A bounded test-only SQLite trigger delays the first full-range index insertion. The driver stops its private .NET worker when a 65,536-byte blob appears. It checks for a failed request and confirms that the blob exists without a committed row. On A the blob remained unaccounted for after a new worker opened the directory. B removed it before the next query. All 4,096 rows were readable and the table snapshot ID stayed unchanged.

The pressure test holds the first response for a shared Parquet object until a second request reaches the loopback server. Two workers start with empty caches and read historical and current snapshots under a 192 KiB disk cap. The two-worker test passed on both builds. B preserved all 4,096 historical and 8,192 current rows and their Arrow types. A final fresh worker read the current table again. After shutdown, physical blob names, lengths and checksums matched the SQLite index, the total payload stayed within the cap and no owned temporary files remained.

[Native tests](../../tests/QEngine.Iceberg.Tests/IcebergDiskCacheTests.Recovery.cs) also cover a failed SQL publication, a stale reader detecting a subsequent repair, smaller quotas on reopen, oversized writes under tiny quotas, missing files, length changes and preservation of unrelated files and links. The [recovery implementation](../../src/QEngine.Iceberg/IO/Cache/IcebergDiskCache.Recovery.cs) checks names and lengths on open and verifies content on reads. A same-length replacement with different bytes becomes a cache miss at read time.

```bash
scripts/iceberg/offline.sh "$PYTHON" -m pytest -q \
  tests/iceberg/test_spark_iceberg_sql_and_df_parity.py -k cache_
scripts/iceberg/offline.sh dotnet test tests/QEngine.Iceberg.Tests -c Release --no-restore \
  --filter 'FullyQualifiedName~IcebergDiskCacheTests|FullyQualifiedName~IcebergS3FileIOTests'
```

These checks cover abrupt worker loss and local eviction. Power loss, shared network filesystems, snapshot expiration and live provider behavior remain outside this evidence. Keep the cache opt-in.

### Cache startup cost

Build B reconciles the index and blob directory when opening the persistent cache. On this host the median time from starting session construction to receiving the first `cache_stats()` result rose by **37.24 ms (35.2%)** with 4,096 entries. We saw an increase in both run orders. The empty-cache difference changed direction. These measurements include .NET process startup and local IPC. They exclude Python imports, data generation, remote calls and query execution.

| Indexed entries | Payload | A startup ms | B startup ms | A subsequent call ms | B subsequent call ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 99.64 | 101.50 | 0.246 | 0.222 |
| 4,096 | 16 MiB | 105.95 | 143.19 | 0.691 | 0.561 |

We used .NET 11.0.0 on four CPUs (10, 13, 7, 12), with `DOTNET_PROCESSOR_COUNT=4`, `OMP_NUM_THREADS=1` and `ARROW_IO_THREADS=1`. The [two builds](#interrupted-publication-and-concurrent-eviction) ran in A, B, B, A order. We tested the empty cache first in the first two legs and last in the other two. Both directories were initialized by A with a 256 MiB payload limit. We seeded a synthetic index and matching 4 KiB files once, outside the timers. Each size and leg used one Python process to create and close five independent sessions in sequence. The table reports medians over ten workers per build and size, using the five-call mean per worker for subsequent calls.

The populated-cache startup medians for the four legs were 109.5, 145.3, 142.0 and 101.2 ms. These are restarts on a shared host with a warm filesystem. The order matches an extra traversal cost, though this test does not isolate directory enumeration, SQLite access, allocations or time waiting for the writer lock. Measure those separately before optimizing recovery. Retain the crash and concurrency tests as requirements for any faster implementation.

We repeated all 40 sessions with the script below on fresh fixtures. The populated medians were 120.48 ms for A and 172.68 ms for B (+52.20 ms). Both run orders again favored A. Empty medians were 116.91 and 114.59 ms. Use the two populated comparisons to prioritize startup work. The empty-cache results varied in direction.

Use the [supervised shell setup](reader-queue-and-retention.md#reproduce) through the definition of `observe`. Set `A` and `B` to the two installed Python interpreter paths. Use a fresh `out` from `mktemp -d` and set `left` to your chosen four CPUs. Each log contains the cache entry count and five pairs of timings in milliseconds.

```bash
cat > "$out/measure.py" <<'PY'
import hashlib
import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from time import perf_counter

from qengine.spark.sql import SparkSession

count = int(sys.argv[1])
root = Path(__file__).parent / f"cache-{count}"
root.mkdir(exist_ok=True)
limit = str(256 << 20)
os.environ.update(
    QENGINE_ICEBERG_CACHE_ROOT=str(root),
    QENGINE_ICEBERG_CACHE_ENABLED="0",
    QENGINE_ICEBERG_CACHE_MAX_BYTES=limit,
)


def measure(entries: int) -> tuple[float, float]:
    start = perf_counter()
    with (
        SparkSession.builder.config("qengine.cache.enabled", "true")
        .config("qengine.cache.directory", str(root))
        .config("qengine.cache.maxDiskBytes", limit)
        .create() as reader
    ):
        first = reader.cache_stats()
        ready = perf_counter()
        following = [reader.cache_stats() for _ in range(5)]
        elapsed = perf_counter() - ready
        for stats in [first, *following]:
            assert (stats["diskEntries"], stats["diskBytes"]) == (entries, entries * 4096)
        return (ready - start) * 1000, elapsed * 1000 / 5


db = root / "cache_index.sqlite"
if not db.exists():
    measure(0)
    with closing(sqlite3.connect(db)) as con, con:
        for i in range(count):
            key = hashlib.sha256(f"synthetic-{i}".encode()).hexdigest()
            blob = hashlib.shake_128(key.encode()).digest(4096)
            path = root / "blobs" / key[:2] / f"{key}.bin"
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(blob)
            con.execute(
                "INSERT INTO cache_entries(key_hash,size_bytes,sha256,last_access_ms) VALUES (?,?,?,?)",
                (key, len(blob), hashlib.sha256(blob).hexdigest(), i),
            )
print(json.dumps({"entries": count, "timings_ms": [measure(count) for _ in range(5)]}))
PY
for leg in a1 b1 b2 a2; do
  python=$A
  if [[ $leg == b* ]]; then python=$B; fi
  sizes=(0 4096)
  if [[ $leg == *2 ]]; then sizes=(4096 0); fi
  for size in "${sizes[@]}"; do
    observe "open-$leg-$size" taskset -c "$left" "$python" -I "$out/measure.py" "$size"
  done
done
```

### Reducing allocations during recovery

On December 24 we compared build B from the [crash test](#interrupted-publication-and-concurrent-eviction) with build C at `032f4a3`. Both include recovery. C is a Linux x64 `0.90.0` Release wheel with SHA-256 `f696fcf1fd24ccf75c506132fb8a67f1742228fb904a44f2fe3020bea7e6ce27`.

The [C# traversal](../../src/QEngine.Iceberg/IO/Cache/IcebergDiskCache.Recovery.cs) reads names and lengths from directory entries. For a healthy file it uses a span of the existing name to look up the indexed hash. It avoids creating a `FileInfo` and copying the hash into a second string. Eviction reuses the total length of the confirmed matches after removing stale rows, saving a second index scan. Clearing the cache uses the same file ownership and link checks. Opening still scans every shard under the writer reservation. Reads still check the content digest.

**With 4,096 entries the median managed allocation fell 52% and the median time to first statistics fell 14.25 ms.** At 16,384 entries the reductions were 65% and 24.35 ms. Each of the four paired legs favored C for both populated sizes. The individual startup times overlapped. With an empty directory the direction depended on run order. These are session startup measurements on one shared Linux host with warm filesystem caches.

| Entries | Time B / C ms | Managed B / C MiB | GC pause B / C ms | Worker peak B / C MiB | Subsequent call B / C ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 112.32 / 110.20 | 0.450 / 0.449 | 0 / 0 | 66.11 / 67.66 | 0.231 / 0.297 |
| 4,096 | 160.03 / 145.78 | 6.268 / 3.015 | 0 / 0 | 72.45 / 70.71 | 0.635 / 0.611 |
| 16,384 | 269.61 / 245.25 | 20.052 / 7.045 | 8.65 / 0 | 81.33 / 76.23 | 2.547 / 2.691 |

Each cell gives the median over 20 independent workers per build and size. Managed allocation is cumulative through dispatch of `workerRuntime` after all six statistics calls. The worker peak is a process-lifetime measurement taken next, including the first diagnostic. The largest sampled process trees including Python were 155.0 and 140.4 MiB for B and C. Neither measurement isolates the traversal itself.

The 4,096-entry startup ranges were 145–190 ms for B and 133–196 ms for C. At 16,384 they were 247–296 ms and 218–286 ms. The subsequent statistics call grew by 0.144 ms at the largest size. Its index scan remains a separate cost. The optimized implementation still paid about 36 ms more for 4,096 entries than for an empty cache. Keep caching opt-in.

To repeat, use the [startup procedure](#cache-startup-cost) with new temporary directories on CPUs 13, 14, 17 and 21. Set `A` to build B's interpreter and `B` to build C's interpreter. Use the sequence below in place of the earlier four legs. Initialize each size once with the previous build.

```bash
for leg in a1 b1 b2 a2 b3 a3 a4 b4; do
  python=$A
  if [[ $leg == b* ]]; then python=$B; fi
  sizes=(0 4096 16384)
  if [[ $leg == *[24] ]]; then sizes=(16384 4096 0); fi
  for size in "${sizes[@]}"; do
    observe "recovery-$leg-$size" taskset -c "$left" "$python" -I "$out/measure.py" "$size"
  done
done
```

For the additional process metrics, issue the existing read-only `workerRuntime` and `workerMemory` requests through the session's worker after recording the five-call time. Verify both responses came from the same PID and that no release was requested. Read `workerGc.allocatedBytes` and `workerGc.pauseMilliseconds` from the first response and `processPeakResidentBytes` from the second. Outside the timed experiment, we checked SQLite integrity, index counts, file sizes, content hashes and absence of temporary blobs in all three directories.

### Four simultaneous opens

The allocation saving survived concurrent startup. **Time until all four workers were ready stayed at 617 ms.** This test covers shared-directory startup. The [interrupted writer tests](#interrupted-publication-and-concurrent-eviction) exercise publication and eviction.

We reused the 4,096-entry directory and pinned all four clients together to the same four CPUs as the single-worker test. We ran B, C, C, B with three groups per leg. Each group launched four independent sessions from a four-thread executor in one Python process. Release a barrier immediately before each session's construction, then run the same statistics calls and post-timer observations as in the [recovery comparison](#reducing-allocations-during-recovery). Require four distinct .NET PIDs, overlapping startup intervals and matching counts and lengths in every group. Close all four sessions before starting the next group. We verified index integrity, blob lengths, content digests and scratch cleanup again after the final group.

| Median across six groups per build | B | C |
| --- | ---: | ---: |
| First worker ready, ms | 153.57 | 152.92 |
| Second worker ready, ms | 299.36 | 318.74 |
| Third worker ready, ms | 457.48 | 476.45 |
| Last worker ready, ms | 615.49 | 616.62 |
| First start to last result, ms | 617.05 | 617.06 |

Rank workers by their own elapsed startup time inside each group. The final row uses the earliest start and latest first statistics response in each group. Across 24 workers per build, the median individual time rose from 379 to 407 ms. Median managed allocation fell from 6.268 to 3.021 MiB. The largest sampled tree fell from 351.3 to 341.3 MiB.

Completion times were roughly 150 ms apart. All workers also shared the CPU budget. Measure time waiting for SQLite's writer reservation separately from enumeration and index access before attributing the delay or changing retry behavior. Preserve full reconciliation and avoid skipping it based on a prior worker's success.

### Lock-free clean reconciliation and concurrent session opens

Two bottlenecks serialized concurrent startup: `SparkSession.builder.create()` held the process-global `SparkSession._lock` across worker startup and disk-cache initialization, and `IcebergDiskCache` acquired SQLite's exclusive `BEGIN IMMEDIATE` writer lock and re-ran DDL/mode writes on every open even when the cache was clean. Reading `sha256` strings through `SqliteDataReader` and growing `Dictionary` capacity dynamically also accounted for half of recovery allocations, while `GetDiskStats()` scanned the entire table on every call.

The updated path preserves **full index and 256-shard verification on every open** without skipping reconciliation based on any prior worker's success:

1. `SparkSession.builder.create()` constructs the independent session and its worker outside `SparkSession._lock`, taking the lock only to register `_default` and `_current.active` (`getOrCreate()` retains the lock so default-session initialization stays atomic).
2. `IcebergDiskCache` checks `PRAGMA journal_mode` and `sqlite_master` read-only before running DDL, avoids redundant `chmod` calls when permissions already match, verifies clean index + shard state under a `BEGIN DEFERRED` read snapshot first, and falls back to the serialized `BEGIN IMMEDIATE` repair/eviction pass on any discrepancy (missing/truncated/orphan/temporary file, invalid row, or over-budget quota).
3. `ReadIndexedEntries` pre-sizes the dictionary from `SELECT COUNT(*)` and validates `key_hash`/`sha256` directly over `SQLitePCL.raw` UTF-8 spans with zero `sha256` string allocations.
4. `GetDiskStats()` caches `(entries, bytes)` keyed by `PRAGMA data_version` (invalidated on local writes and automatically refreshed when another connection commits).

On December 25, 2026 we ran a paired `A1, B1, B2, A2` installed-wheel comparison (`0.100.0`, Linux x64 Release, `.NET 11.0.0`, Python `3.12.3`, `PyArrow 26.0.1`, four cores `10,12,14,16`, `DOTNET_PROCESSOR_COUNT=4`, `OMP_NUM_THREADS=1`, `ARROW_IO_THREADS=1`, loopback-only) between baseline wheel A (`caa7e1f`, SHA-256 `29601d083bfb6c25f29df837fe2c9d7e3709137ad12e5cbe2263223c2a16adac`) and candidate wheel B (SHA-256 `d2e4d322adcbf70169d358a09d0ede88363742fb41a23574372d7619cb8bd8f0`). Each leg ran 5 single-worker opens per size, 3 four-thread groups, and 3 four-process groups (isolating C# SQLite concurrency from Python thread locking) on identical seeded 4 KiB blob fixtures.

| Workload (entries) | A1 / A2 | B1 / B2 | Mean ratio (B / A) |
| --- | ---: | ---: | ---: |
| Single open, 4,096 (ms) | 200.3 / 223.6 | 169.4 / 159.1 | 0.77× (−22.6%) |
| Single open, 16,384 (ms) | 300.1 / 296.7 | 244.9 / 301.0 | 0.91× (−8.5%) |
| Subsequent `cache_stats()`, 4,096 (ms) | 0.887 / 0.815 | 0.234 / 0.293 | 0.31× (3.2× faster) |
| Subsequent `cache_stats()`, 16,384 (ms) | 2.988 / 4.769 | 0.205 / 0.391 | 0.08× (13.0× faster) |
| Managed allocation, 4,096 (MiB) | 2.576 / 2.586 | 1.275 / 1.272 | 0.49× (−50.7%) |
| Managed allocation, 16,384 (MiB) | 6.621 / 6.634 | 3.396 / 3.380 | 0.51× (−48.9%) |
| Worker peak RSS, 16,384 (MiB) | 75.63 / 75.58 | 72.75 / 72.93 | −2.8 MiB |
| 4-thread open last ready, 4,096 (ms) | 681.8 / 803.3 | 191.3 / 221.5 | 0.28× (3.6× faster) |
| 4-thread open last ready, 16,384 (ms) | 1,045.6 / 1,682.7 | 229.3 / 434.8 | 0.24× (4.1× faster) |
| 4-process open last ready, 4,096 (ms) | 392.8 / 416.1 | 196.3 / 210.0 | 0.50× (2.0× faster) |
| 4-process open last ready, 16,384 (ms) | 831.6 / 1,451.6 | 453.7 / 415.9 | 0.38× (2.6× faster) |

**Decision:** Keep. Peak sampled child-tree RSS across all four legs was 479.4 MiB (min available RAM 93.9 GiB, min free disk 275.3 GiB). All 90 C# disk/S3 cache tests (including cross-connection `data_version` stats refresh, 8-way concurrent clean opens, and 4-way concurrent anomaly fallback) and installed-wheel interruption/eviction Python tests passed. Cold-filesystem metadata, network filesystems, and power-loss durability remain unmeasured; caching remains opt-in.
