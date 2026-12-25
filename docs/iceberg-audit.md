# Native Iceberg dependency audit and upgrade

## Dependency inventory

RePark .NET uses its [C# catalog](../src/RePark.Iceberg/) and [storage implementation](../src/RePark/Storage/Iceberg/) for local and remote tables. The [typed Python API](../python/repark_dotnet/iceberg/) serializes requests and checks results. PyArrow is the base Python dependency. The empty `iceberg` and `glue` extras preserve installation commands. No PyIceberg backend is installed.

| Check | Evidence |
| --- | --- |
| Runtime and extras | [Python metadata](../python/pyproject.toml) and [installed package check](../scripts/iceberg/check_install.py) |
| Native libraries | [Locked CLI dependencies](../src/RePark.Cli/packages.lock.json) and the CycloneDX inventory generated with the wheel |
| Protocol and feature coverage | [Native capability matrix](../scripts/iceberg/native-matrix.json) and [integration checks](../scripts/spark/README.md) |
| Format compatibility | [Java-generated fixtures](../tests/fixtures/iceberg/README.md) and the independent Spark 4.1 and Iceberg 1.12 JDBC round trip |

## Verify a local build

From the repository root with the 0.100 artifacts in `dist/`, use a fresh environment. Set the full wheel name so an older local wheel cannot match.

```bash
set -eu
wheel=repark_dotnet-0.100.0-py3-none-linux_x86_64
(cd dist && sha256sum --check "$wheel.sha256")
work=$(mktemp -d)
uv venv --python 3.12 "$work/venv"
py="$work/venv/bin/python"
uv pip install --python "$py" "dist/$wheel.whl[iceberg,glue]"
uv pip check --python "$py"
"$py" -I scripts/iceberg/check_install.py
uv pip list --python "$py"
```

### Upgrade applications

1. Stop old writers, reconcile any uncertain commits using their original journal and back up catalog pointers, journals and checkpoints. Keep the old environment isolated for recovery. Check the [upgrade procedure](iceberg-recovery.md#upgrade-or-roll-back-local-writers) before replacing writers.
2. Install into a fresh environment. Remove direct provider imports and update any deployment-specific dependency locks. Installing over an older environment can leave its transitive packages behind.
3. Register the catalog with the smallest necessary namespace and storage grants. Check table UUID, snapshot, schema IDs, file counts and business totals on a copy before enabling publication. Verify time travel and permissions before retrying a write.
4. Use one durable commit UUID per operation. Reconcile uncertain outcomes before changing the schema or retrying. Follow the [recovery guide](iceberg-recovery.md) for stale bases, lost acknowledgments and checkpoints.

| Previous caller | Native equivalent |
| --- | --- |
| `catalog.client.create_namespace(ns)` | `catalog.create_namespace(ns)` on a writable local catalog |
| `catalog.client.load_table(name)` | `catalog.inspect(name)` for metadata, `catalog.files(name)` for files or `spark.table(qualified_name)` for a DataFrame |
| Provider schema and `catalog.client.create_table(...)` | `catalog.create_table(name, schema=arrow_schema)` for an empty table, or `df.writeTo(qualified_name).using("iceberg").create()` for a first snapshot |
| Provider table append | `df.writeTo(qualified_name).option("repark.commit-id", operation_id).append()` (legacy `qengine.commit-id` accepted as fallback) or the explicit conditional [write API](iceberg-recovery.md) |
| `reader="arrow"` or `reader="native"` | Both select the C# planner and scanner. The default is native. |

Use names relative to the catalog for catalog methods and include the registered alias in Spark table names. Unsupported provider-specific methods require an explicit replacement. Native C# catalogs support Iceberg v2 and v3 reads, writes, DML (`UPDATE`, `DELETE`, `MERGE INTO` in both COW and MOR modes), DDL, partition/schema/sort evolution, compaction, maintenance, and opt-in RAM + persistent disk caching across local SQLite, REST, AWS Glue (RPC & REST), and AWS S3 Tables catalogs (requiring explicit host write opt-in for remote mutations). Automated CI checks use loopback services and emulated storage; qualify live cloud accounts and IAM policies separately using [qualify_aws_live.py](../scripts/iceberg/qualify_aws_live.py) and [aws-glue-s3tables-qualification.md](aws-glue-s3tables-qualification.md).
