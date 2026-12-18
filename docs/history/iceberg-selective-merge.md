# Iceberg REST SQL MERGE in 0.88

Updating one row in a 128-file table read **1 file instead of 128**. The native writer uploaded **952 bytes of Parquet**, down from 9,511. The remaining 127 files kept their paths, contents and original sequence numbers. Avro metadata accounted for 9,941 of the 10,893 uploaded bytes. Including metadata, upload volume fell 44%. An out-of-range insert and a no-match delete each read zero data files.

This is an offline comparison of two installed Linux wheels. All inputs were generated for this test. The storage service, catalog, journal and readers ran in disposable loopback namespaces. Live catalog behavior, cloud latency, cost, and endurance remain [separate qualification gates](../iceberg-production-qualification.md).

## Measured writes

Each pair shows 0.87.0 → 0.88.0. A single value indicates equal results. The last column includes both Parquet and Avro uploads, divided by the number of changed rows. A dash means zero rows changed. The [complete measurements](iceberg-selective-merge.csv) include request counts, read traffic, staging, scratch use and elapsed seconds for all 30 executions.

| Files | MERGE | Files read | Parquet bytes uploaded | Avro bytes uploaded | Total bytes uploaded per changed row |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | single | 1 | 9,511 | 8,135 → 8,132 | 17,646 → 17,643 |
| 1 | scattered | 1 | 9,510 | 8,138 → 8,132 | 4,412 → 4,410.5 |
| 1 | insert | 1 → 0 | 9,514 → 887 | 8,142 → 4,927 | 17,656 → 5,814 |
| 1 | delete | 1 | 9,289 | 8,134 → 8,132 | 17,423 → 17,421 |
| 1 | no-match | 1 → 0 | 0 | 1,614 → 1,615 | — |
| 8 | single | 8 → 1 | 9,511 → 1,976 | 8,306 → 8,321 | 17,817 → 10,297 |
| 8 | scattered | 8 → 4 | 9,510 → 5,206 | 8,301 → 8,321 | 4,452.75 → 3,381.75 |
| 8 | insert | 8 → 0 | 9,514 → 887 | 8,314 → 4,931 | 17,828 → 5,818 |
| 8 | delete | 8 → 1 | 9,289 → 1,924 | 8,308 → 8,320 | 17,597 → 10,244 |
| 8 | no-match | 8 → 0 | 0 | 1,611 → 1,614 | — |
| 128 | single | 128 → 1 | 9,511 → 952 | 9,925 → 9,941 | 19,436 → 10,893 |
| 128 | scattered | 128 → 4 | 9,510 → 1,158 | 9,930 → 9,953 | 4,860 → 2,777.75 |
| 128 | insert | 128 → 0 | 9,514 → 887 | 9,930 → 4,929 | 19,444 → 5,816 |
| 128 | delete | 128 → 1 | 9,289 → 923 | 9,916 → 9,927 | 19,205 → 10,850 |
| 128 | no-match | 128 → 0 | 0 | 1,617 → 1,615 | — |

Apache Iceberg Java 1.10.0 created a fresh unpartitioned v2 table for each run. One manifest indexed 1,024 rows with consecutive long IDs from 0 to 1,023. Java wrote equal-sized groups of rows to Parquet. The single update and delete used ID 7. The scattered update used IDs 7, 258, 514 and 1,019. The insert and no-match cases used ID 1,024. All changes used the public Python `SparkSession.sql` interface with a table UUID and operation ID.

- Each run timed one eager SQL operation including native process startup. Setup, reconciliation and independent verification were outside that interval. Other verification tasks ran concurrently. Use the timings as observations only.
- Traffic counts cover data and Avro payloads observed by the versioned Moto endpoint during SQL execution. They exclude HTTP headers, catalog JSON, the Java catalog's metadata JSON and later validation reads. The fixture allows 128 staged files per scan. The product default stays at 64. The Python verification split its current read at ID 512 to cover the 129-file insert result.
- Staged Parquet and publication bytes come from the complete workspace at the first PUT. Scratch size includes the input staging directory and native temporary files, sampled every 5 ms and at publication. Short-lived peaks can be missed. The supervisor reserved 16 GiB of available RAM and 20 GiB of free disk.
- Java reopened the catalog and checked current and pinned rows, manifest additions and removals, snapshot ancestry, sequence numbers and summary counts and bytes. The harness compared SHA-256 hashes of the original object versions and checked the UUID, snapshot, schema, spec and sort-order preconditions on every commit.

## Correctness and recovery

The [C# implementation](../../src/QEngine.Iceberg/Catalogs/Rest/IcebergRestWriter.SqlMerge.cs) validates the whole inventory before staging. It charges the configured input limits even for excluded files. Candidate files contribute every row to residual evaluation. Files with missing or overlapping statistics may still be rewritten. In the separate eight-file case without metrics, all eight files were read and replaced. A no-op retains the data files and publishes one metadata-only snapshot for replay.

The identity test started with one row each in `A`, `B`, null and `keep`. It moved `A` to null and both `B` and the original null row to `C`. Java checked the original and replacement file tuples against physical Parquet values. The `keep` file remained live. The [supported profile](../iceberg-dotnet.md#merge-into-an-existing-rest-table) requires one spec and excludes delete manifests, other transforms and sorted targets.

Two writers selected disjoint files on the same snapshot. Each won once. Apache Iceberg rejected the stale commit and the fixture dropped the winner's acknowledgement after catalog success. Replaying both IDs in fresh sessions produced no staging workspaces, PUTs or commit POSTs. The [interruption drill](../../scripts/iceberg/qualify_upload_recovery.py) killed ten writers across four upload positions and the commit boundary. It checked recovery after restart and proof expiry. Recovery made zero PUTs and zero commit POSTs.

## Repeat locally

Use the [offline qualification setup](../iceberg-production-qualification.md) with Linux, JDK 17, the eight pinned jars and a fresh evidence directory. Use its `run` function and installed 0.88 wheel. Each case starts a new Java catalog and versioned bucket. To collect the baseline, repeat only the first loop in a fresh directory with the 0.87 wheel and add `--baseline` to the command. These matrices stay outside hosted CI.

```bash
for n in 1 8 128; do
  for op in single scattered insert delete no-match; do
    run "selective-$n-$op" scripts/iceberg/qualify_selective_merge.py \
      --jars "$out/jars" --files "$n" --case "$op"
  done
done
run fallback scripts/iceberg/qualify_selective_merge.py --jars "$out/jars" --files 8 --case no-metrics
run moves scripts/iceberg/qualify_selective_merge.py --jars "$out/jars" --files 4 --case moves
for winner in 0 1; do
  run "race-$winner" scripts/iceberg/qualify_selective_contention.py --jars "$out/jars" --winner "$winner"
done
run interruption scripts/iceberg/qualify_upload_recovery.py --jars "$out/jars" --report "$out/interruption.json"
```

The locally compared wheel SHA-256 digests were `f539b067fff1ac74cc32e3ed9e813c2d0658b76118a8a09d85d8aaf61afafd0a` for 0.87.0 and `df1a10b6fccb90b30cdb30f07220721ef2e5c5bfb79eb9e6c9bac5f2ad72ede3` for 0.88.0. Each build generates its own checksum alongside the wheel.
