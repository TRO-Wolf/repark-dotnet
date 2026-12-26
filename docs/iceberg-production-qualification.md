# Iceberg production qualification

This is the execution plan for [N9–N12](iceberg-integration-plan.md#n12--production-qualification-and-rollout). Qualify a specific engine build, catalog, storage backend, table format, operation and deployment topology together. An approval for one combination never transfers to another. The [coverage matrix](../scripts/iceberg/native-matrix.json) counts individually scoped behaviors. Its percentages do not measure spec conformance or operational readiness.

## Decision and boundaries

See the [December 21 audit](audit-2026-12-21.md) for current gates and the static partition finding and its local resolution. The dated studies below describe specific earlier builds, starting with v2 Parquet on a single Linux machine. Hosted [CI](ci.md) now includes the independent Spark 4.1 / Iceberg 1.12 JDBC round trip, bounded recovery and loopback cases. Keep large comparisons, endurance, managed-provider and physical recovery runs separate.

The engine, commit state machine and storage decisions belong in C#. Python exposes typed session, DataFrame, WriterV2 and catalog operations. It must preserve UUID, snapshot, schema and partition-spec preconditions, operation IDs, receipts and error categories. Python must never issue its own fallback commit. Java, Spark, Moto and boto3 are test tools. The installed base wheel needs only PyArrow alongside RePark .NET. Keep the dependency and type checks in every release.

Use [offline.sh](../scripts/iceberg/offline.sh) for local data tests. It clears inherited settings and creates a Linux network namespace with only loopback. Stop on namespace failure. Use fresh scratch, an empty catalog and synthetic records or verified immutable exports. Never point these commands at a deployed warehouse, trigger a production DAG, reuse its credentials or modify an existing table. Live provider and physical tests require their own isolated inventory and separate evidence.

## 0.72 · Establish independent correctness checks

| Workload | Injected event | Evidence required |
| --- | --- | --- |
| [Apache Java catalog](../scripts/iceberg/qualify_java_catalog.py) | Lose the first append response after successful commit, reconcile, overwrite, replay the old operation, then try a stale append | Two POSTs, one parent chain, the original receipt and no new data or manifest uploads during replay or stale rejection. A reopened Java catalog must report the native UUID and both snapshot IDs and read exact duplicate, null and Unicode values from both generations. |
| [REST contention](../scripts/iceberg/qualify_rest_contention.py) | Hold independent append and overwrite submissions at the same base, release both possible winners in separate trials, lose the winning response and publish a successor before recovery | One rejection per race, three committed snapshots including the seed, exact old and current rows, one version per immutable object, durable rejection of the loser and no extra staging, upload or POST on retry. |
| [Maintenance contention](../scripts/iceberg/qualify_maintenance_contention.py) | Race a guarded append with compaction and with moving a column, using fresh sessions and an already pinned reader | Verify actual submission overlap, exactly one winner, one conflict, stable old rows, correct current rows and files, schema IDs and history, a unique durable receipt, rejection of changed intent and stale retries. Record the observed winner mix. |
| [Mixed endurance](../scripts/iceberg/qualify_mixed_soak.py) | Rotate lost acknowledgement, crash before checkpoint and crash after checkpoint while independent processes scan the pin and head. Recover, replay and compact in every epoch. | At least 7,200 seconds, all three fault points, multiple completed epochs, active scans, no partial state, correct row multiplicity, durable progress and replay, three files compacted to one, successful cleanup and a passing resource report. Each epoch uses fresh tables. Long-lived warehouse growth needs a separate test. |

The [Java transport](../scripts/iceberg/java/QualificationCatalog.java) serves config and one table on an ephemeral loopback port. Apache Iceberg 1.10.0 parses the request, validates the requirements, updates a SQLite-backed JdbcCatalog and reads through S3FileIO. Moto provides versioned object storage. Closing and reopening the catalog checks persistence within the same JVM. The transport omits managed authentication, network infrastructure, throttling and service policy. The two-writer REST test uses a separate deterministic protocol fixture.

The [staging observer](../scripts/iceberg/_staging_events.py) counts short-lived publication directories even when a failed write removes them before returning. If Linux reports an exhausted inotify instance or watch limit, the observer tries fanotify on the same private directory. It requires both the directory entry name and the target file handle so that repeated creations stay distinct. If neither queue is available or events are lost, the check fails. Keep the host limits in place.

### Reproduce the offline checks

Use Linux, Python 3.12 and the installed Linux wheel. Run the following from the repository root. Prepare dependencies before isolation. The example reserves 16 GiB available RAM and 20 GiB free disk on this host. Set the reserve for the target machine before the run. Use a fresh evidence directory each time.

```bash
set -euo pipefail
out=$(mktemp -d)
uv venv --python 3.12 "$out/env"
py="$out/env/bin/python"
uv pip install --python "$py" -r scripts/spark/ice-py312.lock 'moto[server]==5.2.6' \
  dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
mkdir "$out/scratch"
export TMPDIR="$out/scratch"
run() {
  local label=$1
  shift
  python3 scripts/ci/watch_resources.py --interval 0.5 \
    --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
    --disk-path . --disk-path "$TMPDIR" --report "$out/$label-resources.json" \
    -- scripts/iceberg/offline.sh "$py" "$@" >"$out/$label.log" 2>&1
}
run smoke -m pytest -q scripts/iceberg/test_{java_catalog,maintenance_contention,rest_contention,mixed_soak}.py
run rest scripts/iceberg/qualify_rest_contention.py
for delay in 0 100; do
  run "maintenance-$delay" scripts/iceberg/qualify_maintenance_contention.py \
    --rounds 5 --rows 256 --append-delay-ms "$delay" --output "$out/trials-$delay.json"
done
run short scripts/iceberg/qualify_mixed_soak.py --duration-seconds 60 --report "$out/short.json"
```

For the independent check use JDK 17 and the eight [pinned artifacts](../scripts/iceberg/java/qualification.sha256). Reuse an existing verified jar cache or fetch from Maven Central before isolating the process. The runner hashes every jar before compilation. No Spark session or cloud account is needed.

```bash
mkdir "$out/jars"
while read -r expected artifact; do
  file="$out/jars/${artifact##*/}"
  curl -fsS --retry 2 "https://repo.maven.apache.org/maven2/$artifact" -o "$file"
  printf '%s  %s\n' "$expected" "$file" | sha256sum -c -
done < scripts/iceberg/java/qualification.sha256
run java scripts/iceberg/qualify_java_catalog.py --jars "$out/jars"
run java-sql-merge scripts/iceberg/qualify_java_catalog.py --jars "$out/jars" --sql-merge
run endurance scripts/iceberg/qualify_mixed_soak.py --qualify-two-hours --report "$out/endurance.json"
scripts/iceberg/offline.sh "$py" scripts/iceberg/verify_mixed_soak.py \
  --require-run-binding --report "$out/endurance.json" --log "$out/endurance.log" \
  --resources "$out/endurance-resources.json"
```

Run the [evidence check](../scripts/iceberg/verify_mixed_soak.py) after the supervisor exits. Keep the original log, final report, resource summary and adjacent `.samples.jsonl` timeline together. The check reconciles fault order, reader progress, the last checkpoint and compaction receipts, cleanup, process exit, resource minima and peak sampled memory. Each reader iteration checks both the pinned snapshot and the current table. The output counts these pairs. It checks consistency within the supplied artifacts. Keep the wheel hash, revision and host identity separately to establish provenance.

Preserve incomplete evidence on failure. Short runs exercise the harness. Only a completed run meeting every duration and fault check counts as local endurance. Any missing or interrupted run leaves its gate open.

### Interrupting the mixed soak

The 0.87 runner defers SIGINT, SIGTERM and epoch deadline exceptions while registering and reaping reader and fault processes. This closes the interval in which a newly started writer could outlive cleanup and recreate the scratch directory. The workload and writer wait remain interruptible. A handled termination returns 130. An expired epoch returns 1. Check the report and the parent directory after the runner exits. Neither outcome qualifies endurance.

## Local endurance on December 14, 2026

**The installed QEngine 0.88.0 Linux wheel passed the two-hour mixed recovery check on one host.** The run used generated v2 Parquet tables, the native local catalog and two reader processes. Each cycle created fresh tables. No production data or provider credentials were used.

| Observation | Verified result |
| --- | --- |
| Elapsed workload time | 7,201.68 seconds, with 1,380 completed cycles |
| Injected failures | 460 lost acknowledgements, 460 crashes before checkpoint and 460 after checkpoint |
| Reader progress | 557,077 paired checks of a pinned snapshot and the current table, including 550,118 during active work |
| Per-cycle checks | Reconcile the original 256-row append, replay the receipt, check the source and target checkpoint together, compact three files to one and verify all 768 rows with duplicates and the original pinned rows |
| Resources | 14,244 samples, 87.91 GiB minimum available RAM and 300.36 GiB minimum free disk against reserves of 16 and 20 GiB. Peak sampled process-tree RSS was 612.72 MiB |
| Final state | Zero REST staging attempts. The supervisor and child exited successfully. The fixture and scratch directories were empty |

The run started at 12:24:28 UTC. Its [runner](../scripts/iceberg/qualify_mixed_soak.py) came from `84061c6`, with engine and Python runtime sources matching `d594ef0`. The [verifier](../scripts/iceberg/verify_mixed_soak.py) at `bd68749` reconciled the original epoch log, final report, resource summary and sample timeline. The runner checks every cycle and retains detailed receipts for the final cycle.

- Run ID `b166a90e0e764f27968124b7737cbad2`
- Wheel SHA-256 `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd`
- Final report SHA-256 `4907d735ec3ce4ea451ec2cee4a4631bc6745fe6a89b43e6a1a5dc687462e257`

### Separate interruption checks

On the same wheel, the disposable Java REST catalog and versioned Moto storage passed ten interruptions spanning four PUT positions and two commit boundaries. Recovery added zero staging attempts, PUTs or commit POSTs and deleted no objects. Java checked current and historical rows. Expired proof left the outcome unresolved as required.

Local MERGE checks recovered 80,000 rows after interruption during spill, Parquet output or acknowledgement. Four promotion cases covered native and driver loss and both publication orders. Four reservation cases covered scheduler loss for mutations and no-ops in both orders. The test controller now owns temporary Arrow files and diagnostic pipes left by forcibly terminated children. Both repeated MERGE interruption drills left their outer temporary directories empty.

To repeat these checks with the same installed wheel on both sides, use the [isolated environment and launcher](#reproduce-the-offline-checks) above. Use a fresh output directory. The [cross-version checks](#086-recovery-drills) need separate evidence.

```bash
run upload scripts/iceberg/qualify_upload_recovery.py --jars "$out/jars" --report "$out/upload.json"
run recovery scripts/iceberg/qualify_merge_recovery.py
run promotion scripts/iceberg/qualify_merge_promotion.py --output "$out/promotion.json"
run reservation scripts/iceberg/qualify_merge_reservation.py --require-installed-wheel --output "$out/reservation.json"
```

This evidence covers a single build on a single Linux host. A later [60-cycle warehouse drill](iceberg-retained-files.md) measured cumulative growth and replay on another build. Managed providers, independent physical failures, coordinator restoration, rollback and workload budgets remain open. Keep unattended promotion and mixed-version writes disabled.

## REST recovery on December 15, 2026

The installed Linux 0.88.0 wheel from `f53aafb` passed the [journal fault cases](iceberg-recovery.md#verify-rest-journal-transitions) and [read-only reconciliation](iceberg-recovery.md#reconcile-a-rest-operation-without-a-writer). The wheel SHA-256 was `d1bc83177d2cf90d8a7d15c5e78f8980a87738f5689313d0d86a62e8b2a4f948`. Use the test scripts at that revision with the [offline launcher and pinned JDK 17 classpath](#reproduce-the-offline-checks) and disposable storage.

```bash
run journal -m pytest -q scripts/iceberg/test_rest_journal.py
run rest-recovery scripts/iceberg/rest_roundtrip.py
run java scripts/iceberg/qualify_java_catalog.py --jars "$out/jars"
run java-merge scripts/iceberg/qualify_java_catalog.py --jars "$out/jars" --sql-merge
run interruptions scripts/iceberg/qualify_upload_recovery.py --jars "$out/jars" --report "$out/uploads.json"
```

| Check | Observed result |
| --- | --- |
| Read-only recovery | Missing journal or publication table returned an unknown outcome without initializing storage. A legacy journal and a catalog advertising only table reads both replayed the original snapshot. |
| Conditional writes | Apache Iceberg 1.10.0 JdbcCatalog retained two snapshots. Java read three historical rows and one current row. One stale base conflicted and replay after a lost acknowledgement added no PUTs. |
| SQL MERGE | Java verified four historical rows and six current rows. The test checked the abandoned object version after manifest denial and every commit precondition. Six retries added no staging, uploads or commit requests. |
| Interrupted uploads | All eight interruptions immediately before or after the four PUTs left no publication claim. The pre-commit interruption retained an unresolved claim. The post-commit interruption had verified proof. Expiring that proof returned the operation to unresolved. |

The interruption drill added no staging, PUTs, commit POSTs or object deletions during recovery. The final upload report SHA-256 was `88b561bd9e771fa20e0b7aaeda3facbaba609152a0061c4be4921b01994238bd`. All endpoints ran on loopback with versioned Moto storage. The earlier endurance result belongs to its original wheel. Independent provider recovery and the separate 0.85 replay drill remain outside these results.

### Installed recovery and Spark checks

The same `f53aafb` wheel passed 444 distinct installed Iceberg tests. The Release suites passed 1,102 native Iceberg tests and 2,152 query engine tests. Run the following disposable checks using the [offline environment](#reproduce-the-offline-checks) above.

```bash
run epochs scripts/iceberg/recovery_soak.py --epochs 32
run creator scripts/iceberg/qualify_creation_recovery.py
run interrupted-epoch scripts/iceberg/qualify_epoch_recovery.py
run retained scripts/iceberg/qualify_warehouse_retention.py --cycles 30 --rows-per-append 128 \
  --report "$out/retained.json"
```

- The [restart drill](iceberg-recovery.md#interrupted-local-append-epoch) lost eight replies and interrupted progress 16 times before saving the cursor and eight times after. All 32 operations had distinct IDs and context digests. The sink retained 48 rows across 24 snapshots, including duplicates. Eight epochs produced no change. Neither table had pending activity at the end.
- The [interrupted creator](iceberg-recovery.md#interrupted-local-table-creation) left one private file alongside the winner's single three-row snapshot. The interrupted 400,000-row append epoch left one pending epoch and one private file. Both drills preserved the evidence for inspection.
- The [retention drill](iceberg-retained-files.md#what-the-warehouse-retained) verified all 90 snapshots and 90 unique Parquet files. Replaying 30 compactions left the inventory unchanged. The final snapshot had 15,360 rows in one data file. The warehouse reached 5,476,383 bytes. The supervisor recorded 93 samples with at least 78.05 GiB available RAM and 257.44 GiB free disk. Peak sampled tree RSS was 303.41 MiB.

The [installed Spark matrix](../scripts/spark/README.md#installed-wheel-integration-matrix) ran S0, S2 and S3 on `local[2]` with separate Python 3.12 environments. Spark 3.5.8 on JDK 17 verified 56 required cases through 67 distinct tests. Spark 4.3.0 on JDK 21 verified 60 through 71 tests. The 3.5.8 S2 run also passed all eight required cases on `local-cluster[2,1,512]`. Its [JDBC round trip](../scripts/iceberg/spark_roundtrip.py) with Apache Iceberg 1.10.0 checked six rows after the Spark append, nine after the native append and eight after the Spark delete.

At the time of that run, composed pipelines, speculative execution and worker cancellation were pending. The [current matrix](../scripts/spark/case-matrix.json) targets Spark 4.3. These tests used local workers and disposable catalogs. Physical worker recovery and managed provider behavior remain open.

### Recovery after binding the complete upload inventory

Revision `7d446ed` added the [original plan digest](iceberg-recovery.md#verify-rest-journal-transitions) to new claims. Its installed Linux 0.88.0 wheel had SHA-256 `fd20ba10efb422902f0b1ea0750fcfa6533b1e7f49b631bc8764f37822017c3d`. All 1,107 native Iceberg tests and 444 distinct installed Iceberg tests passed.

Repeating the [Java catalog, SQL MERGE and upload checks](#rest-recovery-on-december-15-2026) produced the same current and historical row counts. The ten interrupted writers triggered no additional staging, uploads, commit POSTs or deletions during recovery. The upload report SHA-256 was `8c80bd1cc159c2d1e081a15c4da92ed9df9a957afe506000080a82c59e3af3b8`.

For a short mixed recovery check, use a fresh evidence directory with the [offline launcher](#reproduce-the-offline-checks).

```bash
run mixed scripts/iceberg/qualify_mixed_soak.py --duration-seconds 300 --report "$out/mixed.json"
```

Two readers completed a combined 17,426 pairs of scans against the pin and current table, including 17,183 pairs during active work. In 302.79 seconds the client recovered 44 interrupted epochs, with 15 lost replies, 15 exits before saving progress and 14 after. The final checkpoint matched the replayed receipt. Compaction preserved 768 rows in one file. Scratch cleanup completed. The supervisor recorded 301 samples with at least 74.61 GiB available RAM and 253.60 GiB free disk. Peak sampled tree RSS was 616.66 MiB.

The mixed report SHA-256 was `16a05643516282dc69886132c69824aad40f4de2e29a5cbddc6e3147ff8e8a54`. This smoke check leaves the two-hour endurance gate open for this wheel.

### Mixed recovery with registered readers

The [mixed runner](../scripts/iceberg/qualify_mixed_soak.py) can hold one [durable registration](iceberg-retained-files.md#register-a-local-reader) per reader process. In this mode the coordinator records all reader IDs, the table UUID, snapshot and metadata digest in the disposable epoch directory. It registers the readers before starting them. Each reader checks both the original snapshot and the current table, including duplicate rows.

After the writer exits, the [coordinator](../scripts/iceberg/mixed_readers.py) checks the native catalog before replaying the registrations. Replaying first could hide a missing pin. Recovery must preserve the committed head. Compaction must leave all readers on one earlier snapshot and revision. Only after every reader reports progress and exits successfully does the coordinator release each registration, then retry that release through a reopened catalog. The last release moves one manifest list from pinned to history without changing the metadata digest. Each inventory check requires zero pending writer activity in this fixture. No step authorizes deletion of retained table files.

Use a fresh [offline environment](#reproduce-the-offline-checks) for the five-minute smoke check.

```bash
run pins scripts/iceberg/qualify_mixed_soak.py --register-readers --readers 2 \
  --duration-seconds 300 --report "$out/pins.json"
```

On December 15 the installed Linux 0.88.0 wheel built from the engine at `a205b25` had SHA-256 `9000ebcf9dc16a3cbcc4aca2a29d956e7c73c434dcdf1927e7667ccef52216e1`. The check ran on logical CPUs 20–25 with one Arrow I/O thread and one OpenMP thread. The supervisor sampled every second with 18 GiB RAM and 20 GiB disk reserved.

| Observation | Result |
| --- | --- |
| Elapsed and completed epochs | 306.27 seconds, 34 epochs |
| Writer interruptions | 12 lost acknowledgements, 11 before checkpoint, 11 after checkpoint |
| Paired reader scans | 17,731 total, 17,548 during active work |
| Registered readers in every epoch | Two after interruption, replay and compaction, then one and zero after successive releases |
| Last compaction | Three input files, one output file, 768 rows |
| Supervisor | 306 samples, minimum 77.17 GiB available RAM and 250.68 GiB free disk, peak sampled tree RSS 611.93 MiB |

The report SHA-256 was `b1976c71ad52d3181bef40f10c1ae6121e92980122639544a26d4b59186285a1`. All disposable epochs were removed. This result covers writer interruption with the coordinator alive. A [separate check](#interrupting-the-reader-coordinator) covers interruption of the process that owns the registrations.

**Two-hour coverage with registrations is pending.** Run the following separately to require registration evidence in every epoch. The verifier rejects short runs and, with this flag, earlier runs without registration evidence.

```bash
run held scripts/iceberg/qualify_mixed_soak.py --register-readers --readers 2 \
  --qualify-two-hours --report "$out/held.json"
scripts/iceberg/offline.sh "$py" scripts/iceberg/verify_mixed_soak.py \
  --require-registered-readers --require-run-binding --report "$out/held.json" --log "$out/held.log" \
  --resources "$out/held-resources.json"
```

### Interrupting the reader coordinator

The [interruption mode](../scripts/iceberg/qualify_mixed_soak.py) runs the [registration owner](../scripts/iceberg/mixed_readers.py) in its own process group. That process saves both reader IDs before registration and sends a SHA-256 digest to the supervisor once both pins are visible. Only then does the supervisor start the independent readers. It kills the registration owner with `SIGKILL` after both readers have checked the pinned snapshot and the current head. It counts active scans only after reaping that process. The writer then exits at one of the three recovery points.

The surviving supervisor checks the original digest and epoch identity before reusing the saved IDs. It verifies both active pins before replaying registration. Each reader must report progress and exit successfully before release. A lost or changed checkpoint fails the drill. A failed drill never authorizes releasing pins in another catalog.

Use the [offline setup](#reproduce-the-offline-checks) with a fresh evidence directory.

```bash
run restart scripts/iceberg/qualify_mixed_soak.py --interrupt-reader-coordinator \
  --readers 2 --duration-seconds 300 --report "$out/restart.json"
```

The December 15 run used the installed Linux 0.88.0 wheel at `cb1c1e9`, SHA-256 `155c670e2f97ec385bda7bd311d689b5dfbf98a8aad786a8766d9d06a7d742f7`. It used logical CPUs 20–25 with one Arrow I/O thread and one OpenMP thread. In 306.87 seconds the supervisor recovered 34 interrupted reader coordinators and as many interrupted writers. The writers lost 12 acknowledgements, exited 11 times before the checkpoint and 11 times after it. The two readers completed 16,571 scan pairs, including 16,347 after the coordinator exits. Every epoch retained both pins through compaction and verified one remaining reader after the first release and zero after the second. The last compaction preserved 768 rows. All disposable fixtures were removed.

The supervisor sampled every second with 18 GiB RAM and 20 GiB disk reserves. Across 306 samples, at least 83.97 GiB RAM and 244.15 GiB disk remained available. Peak sampled process-tree RSS was 610.12 MiB. The report SHA-256 was `7d3e48735eb077c45c6231ba986c8994139fbd235cb6be011c947dfd44846527`.

This short check leaves the supervisor, host and filesystem alive. Supervisor loss, power failure and cross-host recovery remain open. For separate endurance evidence use `--qualify-two-hours` in place of the duration and add `--require-coordinator-loss --require-run-binding` to the [verifier](../scripts/iceberg/verify_mixed_soak.py). This requires registration evidence and an exact coordinator exit status in every epoch.

### Independent Java checks on the reader recovery build

We repeated the [three Java checks](#rest-recovery-on-december-15-2026) on the same installed `cb1c1e9` wheel as the reader drill. We used the scripts at `2df6794`, JDK 17, the eight pinned jars, a disposable JdbcCatalog and loopback Moto storage. Java verified three historical rows and one current row for conditional writes, then four historical rows and six current rows for SQL MERGE. Six MERGE retries added no staging, PUTs or commit requests.

Ten writer interruptions covered both sides of four uploads and the catalog commit. Recovery added no staging, PUTs, commit POSTs or object deletions. Expiring the publication proof left the operation unresolved. The upload report SHA-256 was `85154ac68e7166ca88c2ff733385a2212122dd52ea62e9d489250ff2584f977d`. This check covers one installed version. Independent provider recovery and mixed-version writes remain outside its scope.

### Matching recovery to supervision

An unrelated resource report can show enough free memory for the full two hours. To check that it belongs to this run, use `--require-run-binding`. The runner records its process group and UTC interval. The [verifier](../scripts/iceberg/verify_mixed_soak.py) checks the group against the supervisor’s child group and requires the first and last samples to cover the entire run. The log records the actual writer exit and each reader’s scan pairs per epoch. The verifier checks progress from every reader, sums both counts and checks the last epoch against the final report. It rejects duplicate JSON keys. These checks detect inconsistent evidence. Retain the original files and build identifiers to establish provenance.

The verifier checks these fields whenever present. Older reports can still be checked without this flag. They return `run_binding_verified` as false and cannot satisfy the stricter gate.

We repeated the [coordinator interruption check](#interrupting-the-reader-coordinator) on December 15 with the same wheel, settings and generated workload. Over 303.24 seconds all 31 epochs matched the writer exit sequence (11 lost acknowledgements, 10 exits before the checkpoint and 10 after it). The individual readers’ counts summed to 16,071 scan pairs, including 15,877 during recovery and maintenance. The process group and UTC interval matched the supervisor. Across 303 samples, at least 75.03 GiB RAM and 242.75 GiB disk remained free. Peak sampled process-tree RSS was 617.60 MiB. The report SHA-256 was `a55d3f5386d62eb0c88119208216bb6003c127523e1f24a6c17b8e07a69522da`. The verifier rejected this short run for endurance.

## Full 6-gate matrix, recovery drills and two-hour registered-reader endurance on December 19, 2026

**The installed QEngine 0.88.0 Linux wheel passed all six integration gates (63/63 required cases on both Spark 3.5.8 and Spark 4.3.0), all twelve offline recovery drills, and both two-hour endurance modes with run binding verified.** All checks ran on one Linux x86-64 host with synthetic data, disposable catalogs and loopback-only network isolation (`offline.sh`). Managed cloud accounts, multi-host physical failover and mixed-version writes remain outside this evidence.

- **Source base:** `4f728c5` (engine and runtime unchanged across the six-gate matrix and drills; Spark 3.5 legacy oracle closure in `tests/spark/test_spark_parity.py` and `scripts/spark/case-matrix.json`).
- **Installed wheel:** `qengine-0.88.0-py3-none-linux_x86_64.whl`, SHA-256 `01edd8936460c39e6c3e269bf4713285e8e7ede3ba7bacbde16c9f09cee7062c` (native host SHA-256 `278c6fa02004ddfa81649eacf7db98365cda81c2161572c9e960d05f53557807`, package record SHA-256 `7f3e21fda9668d9ce695d52be37a9e1a725e079773b54b2011ead5a1db98c967`).

### Six-gate integration matrix (`scripts/verify_integrations.sh`)

| Gate | Runtime / Profile | Verified Result | Supervisor Min RAM / Peak Tree RSS |
| --- | --- | --- | --- |
| `spark35` | PySpark 3.5.8, JDK 17 (`local[2]`) | **63/63 verified** (74 tests passed, 0 skipped; all 4 `legacy-*` cases closed) | 90.80 GiB / 2,971.3 MiB |
| `spark43` | PySpark 4.3.0, JDK 21 (`local[2]`) | **63/63 verified** (74 tests passed, 0 skipped) | 86.91 GiB / 3,191.7 MiB |
| `spark35-dual` | PySpark 3.5.8, JDK 17 (`local-cluster[2,1,512]`) | **10/10 verified** (two executor JVMs) | 85.51 GiB / 2,702.0 MiB |
| `connect43` | Stock PySpark 4.3.0 → `QEngine.Connect.dll` | Passed (zero JVM processes) | 86.34 GiB / 442.1 MiB |
| `iceberg-catalog` | `scripts/iceberg` pytest suite (`moto[server]==5.2.6`) | **494 passed**, 0 failed, 0 skipped | 78.26 GiB / 665.7 MiB |
| `iceberg-jdbc` | PySpark 3.5.8 + Apache Iceberg 1.10.0 + SQLite JDBC | Passed (bidirectional read/write & delete round trip) | 79.18 GiB / 2,177.1 MiB |

### Offline Java, Moto and recovery drills

All twelve disposable offline checks passed under `watch_resources.py` (16 GiB RAM and 20 GiB disk reserves) with JDK 17 and the eight pinned SHA-256-verified jars:

- **Independent Java catalog & SQL MERGE (`qualify_java_catalog.py`, with and without `--sql-merge`):** Passed against Apache Iceberg 1.10.0 `JdbcCatalog` and versioned Moto S3.
- **Interrupted REST uploads (`qualify_upload_recovery.py`):** Passed all 10 writer interruptions across 4 PUT positions and 2 commit boundaries with `0` recovery stages, `0` recovery PUTs, `0` recovery POSTs, `0` deleted objects and verified Java current/historical reads (report SHA-256 `030d85eb2d1e9826e9ab75fe870f434ab6f221e432f82b15d2e5af034d9205b7`).
- **Contention & recovery drills (`qualify_rest_contention.py`, `qualify_maintenance_contention.py` at 0 ms and 100 ms, `qualify_merge_recovery.py`, `qualify_merge_promotion.py`, `qualify_merge_reservation.py --require-installed-wheel`, `qualify_creation_recovery.py`, `qualify_epoch_recovery.py`):** All passed with clean temporary directory removal.
- **Warehouse retention (`qualify_warehouse_retention.py --cycles 30 --rows-per-append 128`):** Passed in 114.05 s, verifying 90 snapshots, 90 unique Parquet files, 30 replayed compactions and complete cleanup (report SHA-256 `b1d9262c42061a7f38be6e2f70843576cdfd7618b07e51d61443531d8fa07209`).

### Two-hour registered-reader and coordinator-loss endurance

Both previously pending two-hour endurance modes ran concurrently on disjoint physical CPU sets (CPUs 16–21 and 22–27, `OMP_NUM_THREADS=1`, `ARROW_IO_THREADS=1`) in separate `offline.sh` network namespaces and temporary directories, supervised at 1.0 s intervals with 16 GiB RAM and 20 GiB disk reserves, and verified with `verify_mixed_soak.py --require-run-binding`:

| Endurance Mode | Elapsed / Epochs | Fault Mix (lost_ack / before / after) | Coordinator Kills | Paired Reader Scans (Active) | Supervisor Samples / Min RAM / Min Disk / Peak Tree RSS | Report SHA-256 |
| --- | --- | --- | ---: | --- | --- | --- |
| `--register-readers --readers 2` (`--require-registered-readers`) | 7,201.87 s / **777** | 259 / 259 / 259 | 0 | 463,413 (458,901) | 7,148 / 76.02 GiB / 251.53 GiB / 714.03 MiB | `787da5bcd47c63f0f206829bf774106d587c0de60ffd475a6ff34e62990ab7e8` |
| `--interrupt-reader-coordinator --readers 2` (`--require-coordinator-loss`) | 7,208.26 s / **764** | 255 / 255 / 254 | **764** (`SIGKILL`) | 446,246 (440,446) | 7,156 / 76.01 GiB / 251.54 GiB / 713.48 MiB | `27613914c4f5f9d5af4c48dc87c78429100a67785747bfae5aac9e87cc6fc671` |

Both runs reported `classification: two_hour_qualification`, `run_binding_verified: true`, `rest_staging_attempts: 0`, `cleanup_complete: true`, two verified active reader pins through interruption, replay and compaction in every epoch, and exact release transitions `[1, 0]` to history. Supervisor loss, multi-host physical failover, live cloud provider accounts and mixed-version writes remain open for separate qualification.

## 0.88 selective REST qualification

The [offline measurement report](history/iceberg-selective-merge.md) includes the 30-run comparison, writer contention, fallback, identity moves and publication recovery. Use the environment and jar cache above to repeat the checks. This evidence applies to the disposable Java catalog and versioned Moto storage only.

## 0.86 recovery drills

Use fresh environments containing the two installed Linux wheels. The Java qualification also needs the pinned offline jars, JDK 17 and the test dependencies above. All catalogs and storage below are disposable. The interruption harness uses Linux pidfds to terminate only its own child processes. Keep these longer checks outside automatic CI.

```bash
old=/path/to/0.85/bin/python
new=/path/to/0.86/bin/python
scripts/iceberg/offline.sh "$new" scripts/iceberg/qualify_merge_reservation.py \
  --require-installed-wheel --writer-python "$old" --output /tmp/reservation-086.json
scripts/iceberg/offline.sh "$new" scripts/iceberg/qualify_merge_upgrade.py --previous-python "$old"
scripts/iceberg/offline.sh "$new" scripts/iceberg/qualify_upload_recovery.py \
  --jars "$out/jars" --previous-python "$old" --report /tmp/upload-086.json
```

Use unused output paths. The reservation drill covers scheduler death, both publication orders, changes, no-ops, table replacement and rollback of a legacy attempt. The upgrade drill checks both client directions through new processes, retaining historical reads. Record legacy ambiguity separately from a committed MERGE.

The REST drill derives the upload count from a real SQL MERGE plan. At each position, the fixture interrupts before storage accepts the PUT and again after it stores the version but before the response. It also interrupts after the durable claim when the request has reached the Java server but before the catalog applies it, and after catalog success before the reply. It checks every retained version against the plan, then checks a second and third version of an unclaimed object. Java Iceberg reads historical rows, expires the original proof without deleting files and reopens the retained snapshots. Retries with missing proof must not stage, upload or POST. Retain the generated inventory with the exact wheel digests.

## Subsequent delivery order

### 1. Qualify the first independent nonproduction provider

1. Obtain a separate test account or tenant, a disposable versioned bucket and prefix, a test Glue database and an independent REST endpoint. Record the expected account, principal, region, bucket owner, canonical REST origin, namespace, table UUID, warehouse prefix, expiration and quota. Require deny rules outside the test scope. Fail before the first data request on a missing or mismatched identity. Keep credentials out of repository files, command lines and reports.
2. Create tables with an independent engine. Check empty tables, nested data, partition evolution, both v2 delete types, branches or tags in scope and explicit time travel. Compare field IDs, schema, file set, snapshot lineage, nulls, duplicate counts and exact rows on native .NET, installed Python and Spark. Exercise Glue discovery and S3 reads separately from REST publication. Glue writes need an implemented and qualified conditional update path.
3. Rotate credentials during reads and before commit. Revoke a grant between planning and execution. Inject 403, 409, throttling, connection loss and ambiguous acknowledgement. Verify bounded retries, identity revalidation, safe redaction and no publication after loss of authority. Keep ambiguous outcomes pending until ancestry and immutable journal proof agree.
4. Repeat both winning orders with an independent competing writer. Interleave maintenance, snapshot expiration and a pinned reader. Verify reachability before any cleanup. Compare retained versions, file lists and request counts after retries. Remove only run-owned resources after collecting evidence. A blocked cleanup needs an explicit inventory and owner.

### 2. Prove recovery across failure domains

Start with the [cluster drill](cluster-drill.md). Inventory a coordinator and two dedicated physical workers with distinct machine and boot identities, independent scratch disks, authenticated transport, synchronized clocks and the same verified binaries. Record per-host limits, RAM, disk, spill and network traffic. Preserve the distinction between separate processes, two guests on one host and physical hosts.

Pin a table revision, distribute real scan tasks, and record shard placement and attempt IDs. Lose a worker during read, shuffle and result publication, then lose a second worker in a separate attempt. Restart the coordinator with a pending journal entry. Fence old attempts, retain winners, reissue only unfinished shards and verify bounded exhaustion. Recover with stable operation IDs, compare exact sorted output and business totals, then replay the completed run with no extra publication. Prove cleanup on every machine after success and cancellation. Missing telemetry, silent single-host fallback or a duplicate winner fails this gate.

### 3. Close API and maintenance gaps by operation

Use the [native audit](iceberg-audit.md) and the matrix as the backlog. For each WriterV2, SQL DML, evolution, branch, tag or procedure operation, define the Spark reference version, supported providers and rejection cases before implementation. Add a C# plan, validation before staging, a conditional commit and reconciliation path, a typed Python adapter and Spark differential fixtures. Cover zero matches, duplicates, nulls, concurrent changes, field IDs, historical reads and replay. Require cross-engine readback in both directions. Publish each verified combination separately.

For expiration, orphan removal and rewrites, ship read-only candidate inventories first. Protect active pins, all branch and tag heads, recent files and unknown commit outcomes. Revalidate the metadata pointer before execution, enforce retention and byte limits, and keep deletion receipts. Never promote unsupported destructive operations via a generic fallback.

### 4. Extend formats, streaming and Connect

Prioritize outstanding v2/v3 Parquet and delete gaps. Scope Avro and ORC data files and remaining v3 features independently with golden fixtures, malformed input tests and explicit refusal until semantics are complete. Bind every Spark profile to a tested connector: active qualification uses Spark 4.3 Classic/Connect and the independent Spark 4.1.4 / Iceberg 1.12.0 JDBC lane. Keep Spark 4.3 Iceberg connector interop unqualified until an actual compatible connector passes.

Checkpointed micro-batch Structured Streaming (pinned append intervals, tumbling/sliding time windows, WAL-durable watermarks, stateful `update`/`append` eviction, and native Iceberg `MERGE` upsert sinks) and expanded Spark Connect 4.3 (relations, `spark.catalog.*` RPCs, parameterized SQL, and local Iceberg v3 reads/DDL/DML) are implemented and tested locally and in hosted CI. Continue qualifying restart boundaries, changed query identity, expired history, disconnected Connect stream reattachment, and multi-host failover separately before unattended promotion.

### 5. Decide rollout per workload

Run the [performance and business gates](iceberg-integration-plan.md#n12--production-qualification-and-rollout) on 1M, 10M and 100M rows with cold and warm caches, skew, small files, deletes and evolving schemas. Record latency distributions by stage, throughput, CPU, peak memory, spill, request counts and temporary bytes. Agree budgets with the workload owner before comparison. For each workload compare exact keys, types, nullability, counts, timestamps, lineage and per-field values using generated data or an approved isolated copy.

Archive the commit and wheel hashes, dependency inventory, fixture hashes, sanitized provider and host identities, versions, fault schedule, receipts, limits, actual resource minima and any exclusions. Obtain separate deployment approval. Advance from a read-only shadow to a dedicated canary writer and then small batches. Stop on any unexplained difference, unknown commit, authority failure or budget breach. Pause writers, preserve the journal, inspect the actual head, reconcile pending work with the original compatible binary and restore reader routing. A binary rollback does not undo a published snapshot. Any corrective commit needs its own reviewed base and operation ID.
