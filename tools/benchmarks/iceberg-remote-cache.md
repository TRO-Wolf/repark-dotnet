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
