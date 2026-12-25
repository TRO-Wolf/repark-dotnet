# Classic Spark qualification

See the [local query API audit](../../docs/query-api-audit.md) for signature probes, generated order comparisons and installation checks.

Run this suite separately from the core release verifier. Use an independent Python 3.12 environment with the RePark .NET wheel, pytest, and the matching Spark and Arrow dependencies. The runner records the Python package inventory, JVM and Scala versions, Spark configuration, CPU affinity, plans, event logs, JUnit, and the measured case matrix.

| Profile | PySpark | Java | Scala |
| --- | --- | --- | --- |
| spark43 | 4.3.0 | 21 | 2.13 |

Spark 4.3 is the only Classic profile. Spark 3.5 qualification ended in December 2026.

From the repository root, with the corresponding environment active and `JAVA_HOME` set, run:

```bash
JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=4 python scripts/ci/watch_resources.py \
  --report artifacts/verification/spark/spark43-resources.json --disk-path . -- \
  python scripts/spark/verify.py --profile spark43 \
    --output artifacts/verification/spark/spark43
```

Each output directory must be new. For a source checkout run, point `PYTHONPATH` at the repository's `python` directory and make the native Release host available. A run from an installed wheel uses the bundled host.

- `--phase s0` runs the comparators, Classic baselines, compatible parity tests and [six order queries, eight source-free result cases, three ANSI errors and two invoice aggregates](test_generated_orders.py). Both APIs read the same generated Parquet files for the order and invoice cases. The tests compare exact schemas, typed values and duplicate counts. Source-free cases also compare both Python SQL entry points to Classic. Error cases check the Spark condition and its RePark error code.
- `--phase s2` runs the bridge alone. The order case writes Spark Parquet sinks with driver collection disabled and correlates each native worker receipt with a Spark task event.
- Add `--spark-master 'local-cluster[2,1,512]'` to the S2 invocation for separate executor JVMs on one machine. The order case requires receipts from both executors in that mode. The retry case injects a downstream Spark task failure after its first RePark attempt finishes, then verifies winner counts and exact downstream shuffle results. Other cases verify Spark AQE coalescing, cancellation after the native stage completes, and the worker staging quota.

The runner treats missing and skipped required cases as failures. The manifest records pending scope.

## Stock Spark Connect 4.3 smoke test

Build the RePark Connect host with the pinned protocol via `prepare_connect.py`, then use the Python environment with `pyspark[connect]==4.3.0` to run:

```bash
python scripts/spark/test_connect.py --dotnet .tools/dotnet/dotnet \
  --server src/RePark.Connect/bin/Release/net11.0/RePark.Connect.dll \
  artifacts/verification/spark/connect43
```

The verifier starts an isolated loopback endpoint with a disposable Parquet table and launches the unmodified client in a separate Python process. The Connect verifier runs separately from the Classic matrix.

## Installed-wheel integration matrix

Install the same built RePark .NET wheel and each lane's dependencies in
`.tools/integration/{spark43,iceberg-spark,ice}/`. Use the locks in this directory. From the repository root, run:

```bash
env -u PYTHONPATH -u REPARK_CLI -u QENGINE_CLI scripts/verify_integrations.sh \
  --output artifacts/verification/integrations/run-001
```

The verifier runs Classic Spark 4.3, Spark 4.3 with two executor JVMs, stock
Connect 4.3, the Iceberg tests, and the JDBC round trip on Spark 4.1 with the
Iceberg 1.12 connector. It writes each
lane's evidence under the output directory, resource reports under
`resources/`, and the aggregate result in `status.tsv`. It verifies that the
interpreters load the same wheel and bundled host. Run `scripts/verify_integrations.sh --help` for interpreter, JVM and JAR overrides.

## CI profiles

On pull requests and code pushes to `main`, and on manual dispatch, the [Linux workflow](../../docs/ci.md) runs `scripts/spark/ci.sh spark43`, `scripts/spark/ci.sh iceberg-spark` and `scripts/spark/ci.sh ice` as independent jobs. Each builds and installs the wheel against a Python 3.12 version lock in this directory. The Spark 4.3 job uses generated S2 fixtures, exercises dual executors, builds the Connect host and exercises stock and protocol clients. The `iceberg-spark` job runs the JDBC round trip with checksum-verified jars. [`fetch_jar.sh`](fetch_jar.sh) takes them from the CI cache, Maven Central or Google's Maven Central mirror, and uses a copy only if it matches the pinned SHA-256. The Iceberg job runs conditional publication, recovery, storage authorization and append range tests.

Apache Iceberg publishes Spark runtimes only up to Spark 4.1, and the 4.0 and 4.1 runtimes fail to load on Spark 4.3. The `iceberg-spark` lane therefore pins PySpark 4.1.4 with `iceberg-spark-runtime-4.1_2.13` 1.12.0. Move it onto the Spark 4.3 environment when Iceberg ships a 4.3 runtime.

To check the measured gates against a particular wheel, run the following command with the matrix directory and wheel path. The verifier recomputes the package record from the wheel, rejects mismatched packages, checks the required gate statuses, rejects JUnit skips and checks the Spark retry, Connect session and Iceberg snapshot evidence.

```bash
python scripts/spark/summarize.py artifacts/verification/integrations/run-001 \
  --wheel dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
```

The S3 phase runs the native batch API comparisons on the Classic profile. Select it with `--phase s3` on `verify.py`. CI also runs the [REST and recovery drills](../../docs/iceberg-recovery.md) in the Iceberg job.
