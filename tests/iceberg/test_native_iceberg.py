"""Exercise Java-created v2 snapshots through the installed library and the native host."""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession

_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "iceberg" / "v2-deletes"
_PREFIX = "iceberg-fixture://v2-deletes/"
_TABLE = "shop.sales.orders"


def _publish(root: Path, revision: int) -> None:
    with closing(sqlite3.connect(root / "catalog.db")) as db, db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS iceberg_tables (
            catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT,
            previous_metadata_location TEXT, PRIMARY KEY (catalog_name, table_namespace, table_name))"""
        )
        db.execute(
            "INSERT OR REPLACE INTO iceberg_tables VALUES ('shop','sales','orders',?,NULL)",
            (f"{_PREFIX}metadata/v{revision}.metadata.json",),
        )


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    shutil.copytree(_FIXTURE, tmp_path / "warehouse")
    _publish(tmp_path, 3)
    return tmp_path


def _session(root: Path) -> SparkSession:
    return (
        SparkSession.builder.config("spark.sql.catalog.shop", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.shop.type", "jdbc")
        .config("spark.sql.catalog.shop.uri", f"jdbc:sqlite:{root / 'catalog.db'}")
        .config("spark.sql.catalog.shop.warehouse", (root / "warehouse").as_uri())
        .config("spark.sql.catalog.shop.logical-prefix", _PREFIX)
        .create()
    )


def test_native_iceberg_spark_surface_matches_java(catalog: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    monkeypatch.setitem(sys.modules, "pyiceberg_core", None)
    expected = json.loads((_FIXTURE / "expected.json").read_text())
    with _session(catalog) as spark:
        current = spark.table(_TABLE)
        assert [list(row) for row in current.orderBy("id").collect()] == expected["current"]["orderedRows"]
        historical = spark.read.format("iceberg").option("SNAPSHOT-ID", "1001").load(_TABLE)
        assert [list(row) for row in historical.orderBy("id").collect()] == expected["historical"]["orderedRows"]
        assert spark.sql(f"SELECT COUNT(*) AS n FROM {_TABLE} VERSION AS OF 1001").collect()[0].n == 8
        assert spark.read.option("as-of-timestamp", 1710000001000).table(_TABLE).count() == 8
        assert spark.read.options(branch="main").table(_TABLE).count() == 6
        assert spark.read.load(_TABLE, format="iceberg", **{"snapshot-id": "1001"}).count() == 8
        assert spark.read.table(_TABLE).filter(current.id > 4).select("value").count() == 3
        with spark.newSession() as other:
            assert other.table(_TABLE).count() == 6
        with pytest.raises(ValueError, match="only one"):
            spark.read.option("snapshot-id", "1001").option("branch", "main").table(_TABLE)
        with pytest.raises(QueryError, match="reference kind"):
            spark.read.option("tag", "main").table(_TABLE)
        with pytest.raises(QueryError, match="expired"):
            spark.read.option("snapshot-id", 999).table(_TABLE)


@pytest.mark.parametrize("worker", [False, True])
def test_catalog_changes_preserve_existing_pins(catalog: Path, worker: bool) -> None:
    with Session(reuse_worker=worker) as session:
        session.register_catalog("shop", NativeCatalog.local(catalog, name="shop", logical_prefix=_PREFIX))
        _publish(catalog, 1)
        empty = session.table(_TABLE)
        _publish(catalog, 2)
        previous = session.table(_TABLE)
        _publish(catalog, 3)
        current = session.table(_TABLE)
        assert empty.count() == 0
        assert previous.count() == 8
        assert current.count() == 6
        assert session.read.iceberg(_TABLE, columns=["value"], snapshot_id=1001).count() == 8
        metadata = catalog / "warehouse/metadata/v3.metadata.json"
        metadata.write_bytes(metadata.read_bytes() + b" ")
        with pytest.raises(QueryError, match="changed after"):
            current.collect()
        assert previous.count() == 8


def test_native_file_policy_and_corrupt_delete(catalog: Path) -> None:
    with _session(catalog) as spark:
        data = spark.table(_TABLE)
        delete = catalog / "warehouse/delete/equality.parquet"
        moved = catalog / "outside.parquet"
        delete.rename(moved)
        delete.symlink_to(moved)
        with pytest.raises(QueryError, match="Links are forbidden"):
            data.collect()
        delete.unlink()
        delete.write_bytes(moved.read_bytes() + b"0")
        with pytest.raises(QueryError):
            data.limit(1).collect()
        assert spark.read.option("snapshot-id", 1001).table(_TABLE).count() == 8


def test_manifest_pruning_skips_irrelevant_files_and_keeps_delete_keys(catalog: Path) -> None:
    with _session(catalog) as spark:
        orders = spark.table(_TABLE)
        assert sorted(row.value for row in orders.select("value").collect()) == [
            "eight",
            "five",
            "four",
            "one",
            "reinserted",
            "seven",
        ]
        # Only c.parquet can contain id 8. A full scan must still detect the missing file.
        (catalog / "warehouse/data/a.parquet").unlink()
        matching = orders.filter(orders.id >= 8).select("value")
        assert [row.value for row in matching.collect()] == ["eight"]
        with pytest.raises(QueryError):
            orders.collect()


def test_new_field_rename_and_reordered_columns_use_ids(catalog: Path) -> None:
    path = catalog / "warehouse/metadata/v3.metadata.json"
    revision = json.loads(path.read_text())
    revision["schemas"].append(
        {
            "type": "struct",
            "schema-id": 1,
            "fields": [
                {"id": 2, "name": "id", "type": "string", "required": False},
                {"id": 1, "name": "number", "type": "long", "required": True},
                {"id": 3, "name": "extra", "type": "string", "required": False},
            ],
        }
    )
    revision.update({"current-schema-id": 1, "last-column-id": 3})
    path.write_text(json.dumps(revision))
    with _session(catalog) as spark:
        frame = spark.table(_TABLE)
        assert frame.columns == ["id", "number", "extra"]
        assert [list(r) for r in frame.filter(frame.number == 3).collect()] == [["reinserted", 3, None]]
        assert spark.read.option("snapshot-id", 1002).table(_TABLE).columns == ["id", "value"]


def test_native_inspection_is_metadata_only_and_redacted(catalog: Path) -> None:
    backend = NativeCatalog.local(catalog, name="shop", logical_prefix=_PREFIX)
    metadata = catalog / "warehouse/metadata/v3.metadata.json"
    source = json.loads(metadata.read_text())
    source["snapshots"][0]["summary"]["private"] = "sensitive-value"
    source["refs"]["original"] = {"snapshot-id": 1001, "type": "tag", "max-ref-age-ms": 2500}
    metadata.write_text(json.dumps(source))
    for path in metadata.parent.glob("*.avro"):
        path.unlink()
    info = backend.inspect("sales.orders")
    assert info["snapshot_id"] == 1002
    assert info["refs"]["original"].max_ref_age_ms == 2500
    assert tuple(entry.snapshot_id for entry in info["history"]) == (1001, 1002)
    rows = backend.snapshots(("sales", "orders"))
    assert [s["snapshot_id"] for s in rows] == [1001, 1002]
    assert rows[1]["summary"]["total-equality-deletes"] == 3
    assert rows[0]["refs"][0]["type"] == "tag"
    assert "sensitive-value" not in repr(rows) and _PREFIX not in repr(rows)
    first = backend.inspect_snapshot("sales.orders", ref="original")
    assert first["snapshot"] == rows[0] and first["schema_source"] == "snapshot"
    assert first["ancestors"] == () and first["explicit"]
    assert isinstance(first["schema"]["fields"], tuple)
    assert first["schema"]["fields"][0]["field_id"] == 1
    latest = backend.inspect_snapshot("sales.orders")
    assert latest["ancestors"] == (1001,) and latest["lineage_complete"]
    assert latest["pin"]["table_uuid"] == info["uuid"]
    assert backend.inspect_snapshot("sales.orders", as_of_ms=1710000001000)["pin"] == first["pin"]
    with pytest.raises(ValueError):
        backend.inspect_snapshot("sales.orders", snapshot_id=1001, ref="main")
    with pytest.raises(ValueError):
        backend.inspect_snapshot("sales.orders", snapshot_id=True)
    source["snapshots"][0]["summary"]["added-records"] = "-99"
    metadata.write_text(json.dumps(source))
    with pytest.raises(QueryError, match="summary count"):
        backend.snapshots("sales.orders")


def test_native_inspection_empty_table(catalog: Path) -> None:
    _publish(catalog, 1)
    backend = NativeCatalog.local(catalog, name="shop", logical_prefix=_PREFIX)
    assert backend.snapshots("sales.orders") == ()
    row = backend.inspect_snapshot("sales.orders")
    assert row["pin"]["snapshot_id"] is None and row["snapshot"] is None
    assert row["schema"] == row["current_schema"]
    assert row["lineage_complete"] and not row["explicit"]


def test_spark_catalog_discovery_and_refresh_keep_old_pins(catalog: Path) -> None:
    with _session(catalog) as spark:
        assert spark.catalog.tableExists(_TABLE)
        assert spark.catalog.tableExists("orders", "shop.sales")
        assert not spark.catalog.tableExists("shop.sales.missing")
        assert spark.catalog.listTables("shop.sales", pattern="ORD*|wrong") == [spark.catalog.getTable(_TABLE)]
        table = spark.catalog.getTable(_TABLE)
        assert not table.isTemporary and table.catalog == "shop" and table.namespace == ["sales"]
        assert table.name == "orders"
        original = spark.table(_TABLE)
        _publish(catalog, 2)
        spark.catalog.refreshTable(_TABLE)
        assert spark.table(_TABLE).count() == 8
        assert original.count() == 6
        with pytest.raises(KeyError):
            spark.catalog.refreshTable("shop.sales.missing")


def test_native_estimates_need_no_parquet_files(catalog: Path) -> None:
    from repark_dotnet import functions as F

    for path in (catalog / "warehouse").rglob("*.parquet"):
        path.unlink()
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.local(catalog, name="shop", logical_prefix=_PREFIX))
        estimate = session.read.plan_iceberg(_TABLE, columns=["value"])
        assert (estimate.snapshot_id, estimate.data_files, estimate.record_count) == (1002, 3, 10)
        assert estimate.delete_files == 2 and estimate.delete_bytes > 0
        assert estimate.output_columns == ("value",)
        assert estimate.partition_spec_ids == (0,)
        old = session.read.plan_iceberg(_TABLE, snapshot_id=1001)
        assert old.data_files == 2 and old.record_count == 8 and old.delete_files == 0
        none = session.read.plan_iceberg(_TABLE, predicate=F.col("id").between(30, 31))
        assert (none.data_files, none.delete_files, none.data_bytes) == (0, 0, 0)
        assert not session._sources


def test_manifest_estimates_reuse_only_matching_local_revisions(catalog: Path) -> None:
    from repark_dotnet import functions as F

    with Session() as session:
        session.register_catalog("shop", NativeCatalog.local(catalog, name="shop", logical_prefix=_PREFIX))
        first = session.read.plan_iceberg(_TABLE)
        assert not first.planning_reused
        projected = session.read.plan_iceberg(_TABLE, columns=["value"])
        assert projected.planning_reused and projected.output_columns == ("value",)
        assert not session.read.plan_iceberg(_TABLE, predicate=F.col("id") == 2).planning_reused
        assert session.read.plan_iceberg(_TABLE, predicate=F.col("id") == 2).planning_reused
        assert not session.read.plan_iceberg(_TABLE, predicate=F.col("id") == 3).planning_reused
        _publish(catalog, 2)
        new = session.read.plan_iceberg(_TABLE)
        assert not new.planning_reused and new.snapshot_id != first.snapshot_id
        assert session._iceberg_scan_cache is not None
        assert 0 < session._iceberg_scan_cache.bytes <= session._iceberg_scan_cache.capacity
    assert not session._iceberg_scan_cache.entries


def test_rest_builder_validates_storage_and_excludes_secrets(tmp_path: Path) -> None:
    config = {
        "spark.sql.catalog.shop.type": "rest",
        "spark.sql.catalog.shop.uri": "https://catalog.example",
        "spark.sql.catalog.shop.local-warehouse": str(tmp_path),
    }
    with SparkSession.builder.config(map=config).create() as spark:
        assert isinstance(spark._session._catalogs["shop"], NativeCatalog)
    with pytest.raises(NotImplementedError):
        SparkSession.builder.config("spark.sql.catalog.shop.token", "not-a-secret")
    with pytest.raises(PermissionError):
        SparkSession.builder.config(map={**config, "spark.sql.catalog.shop.write-namespaces": "sales"}).create()


def test_toml_catalog_reads_disposable_java_snapshot(catalog: Path) -> None:
    from repark_dotnet import ReparkSession, sql

    config = catalog / "repark.toml"
    config.write_text(f"""
[research.catalog.shop]
type = "jdbc"
warehouse = "{(catalog / "warehouse").as_uri()}"
uri = 'jdbc:sqlite:{catalog / "catalog.db"}'
logical-prefix = "{_PREFIX}"
""")
    with ReparkSession.builder.config_file(config, profile="research").create() as spark:
        query = f"SELECT COUNT(*) AS n FROM {_TABLE} VERSION AS OF 1001"
        assert sql(query).collect()[0].n == spark.sql(query).collect()[0].n == 8


def test_iceberg_null_prefix_float32_and_fixed_binary_pruning(tmp_path: Path) -> None:
    import pyarrow as pa
    from repark_dotnet import functions as F

    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["pruning"])
    catalog.create_namespace("pruning")
    table_name = "lab.pruning.items"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("tag", pa.string(), nullable=True),
            pa.field("code", pa.binary(4), nullable=True),
            pa.field("score", pa.float32(), nullable=True),
        ]
    )
    f1 = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "tag": pa.array(["alpha-1", "alpha-2"], type=pa.string()),
            "code": pa.array([b"\x01\x00\x00\x01", b"\x01\x00\x00\x02"], type=pa.binary(4)),
            "score": pa.array([1.0, 2.0], type=pa.float32()),
        },
        schema=schema,
    )
    f2 = pa.table(
        {
            "id": pa.array([3, 4], type=pa.int64()),
            "tag": pa.array([None, None], type=pa.string()),
            "code": pa.array([None, None], type=pa.binary(4)),
            "score": pa.array([None, None], type=pa.float32()),
        },
        schema=schema,
    )
    f3 = pa.table(
        {
            "id": pa.array([5, 6], type=pa.int64()),
            "tag": pa.array([None, "gamma-é"], type=pa.string()),
            "code": pa.array([None, b"\x08\x00\x00\x09"], type=pa.binary(4)),
            "score": pa.array([8.0, float("nan")], type=pa.float32()),
        },
        schema=schema,
    )
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame(f1).writeTo(table_name).create()
        spark.createDataFrame(f2).writeTo(table_name).append()
        spark.createDataFrame(f3).writeTo(table_name).append()

        sess = spark._session
        assert sess.read.plan_iceberg(table_name, predicate=F.col("tag").isNull()).data_files == 2
        assert sess.read.plan_iceberg(table_name, predicate=F.col("tag").isNotNull()).data_files == 2
        assert sess.read.plan_iceberg(table_name, predicate=F.col("tag").startswith("alpha")).data_files == 1
        assert sess.read.plan_iceberg(table_name, predicate=F.col("tag").like("gamma-%")).data_files == 1
        assert sess.read.plan_iceberg(table_name, predicate=F.col("code") == F.lit(b"\x08\x00\x00\x09")).data_files == 1
        assert sess.read.plan_iceberg(table_name, predicate=F.col("score") < F.lit(3.0).cast("float")).data_files == 1
        # NaN file (f3) must be kept for > 5.0 under Spark total float ordering.
        assert sess.read.plan_iceberg(table_name, predicate=F.col("score") > F.lit(5.0).cast("float")).data_files == 1

        # Verify actual rows before unlinking any files.
        tbl = spark.table(table_name)
        assert sorted(r.id for r in tbl.filter(F.col("tag").isNull()).collect()) == [3, 4, 5]
        assert sorted(r.id for r in tbl.filter(F.col("tag").isNotNull()).collect()) == [1, 2, 6]
        assert sorted(r.id for r in tbl.filter(F.col("tag").startswith("alpha")).collect()) == [1, 2]
        assert sorted(r.id for r in tbl.filter(F.col("tag").like("gamma-%")).collect()) == [6]
        assert sorted(r.id for r in tbl.filter(F.col("code") == F.lit(b"\x08\x00\x00\x09")).collect()) == [6]
        assert sorted(r.id for r in tbl.filter(F.col("score") > F.lit(5.0).cast("float")).collect()) == [5, 6]
        assert sorted(r.id for r in tbl.filter(F.col("score") < F.lit(3.0).cast("float")).collect()) == [1, 2]

        # Delete the non-alpha Parquet files to prove execution never opens pruned files.
        data_files = sorted(
            (p for p in catalog.root.rglob("*.parquet")),
            key=lambda p: p.stat().st_mtime_ns,
        )
        assert len(data_files) == 3
        data_files[1].unlink()
        data_files[2].unlink()
        assert sorted(r.id for r in spark.table(table_name).filter(F.col("tag").startswith("alpha")).collect()) == [
            1,
            2,
        ]
        assert sorted(
            r.id for r in spark.table(table_name).filter(F.col("score") < F.lit(3.0).cast("float")).collect()
        ) == [1, 2]

        # Partitioned table exercises Iceberg manifest-level pruning (BindManifestPredicate),
        # including IS NULL, IS NOT NULL, startsWith, LIKE, Float32 {null, NaN}, and FixedSizeBinary.
        part_tbl = "lab.pruning.part_items"
        spark.createDataFrame(f1).writeTo(part_tbl).partitionedBy("tag", "score", "code").create()
        spark.createDataFrame(f2).writeTo(part_tbl).append()
        spark.createDataFrame(f3).writeTo(part_tbl).append()
        # Separate manifest containing ONLY {null, NaN} score partition values.
        f4 = pa.table(
            {
                "id": pa.array([7, 8], type=pa.int64()),
                "tag": pa.array(["delta", "delta"], type=pa.string()),
                "code": pa.array([b"\x09\x00\x00\x01", b"\x09\x00\x00\x02"], type=pa.binary(4)),
                "score": pa.array([None, float("nan")], type=pa.float32()),
            },
            schema=schema,
        )
        spark.createDataFrame(f4).writeTo(part_tbl).append()

        pt = spark.table(part_tbl)
        assert sorted(r.id for r in pt.filter(F.col("tag").isNull()).collect()) == [3, 4, 5]
        assert sorted(r.id for r in pt.filter(F.col("tag").isNotNull()).collect()) == [1, 2, 6, 7, 8]
        assert sorted(r.id for r in pt.filter(F.col("tag").startswith("alpha")).collect()) == [1, 2]
        assert sorted(r.id for r in pt.filter(F.col("tag").like("gamma-%")).collect()) == [6]
        assert sorted(r.id for r in pt.filter(F.col("code") == F.lit(b"\x08\x00\x00\x09")).collect()) == [6]
        # {null, NaN} manifest (f4) MUST NOT be pruned for IS NOT NULL or > 5.0!
        assert sorted(r.id for r in pt.filter(F.col("score").isNotNull()).collect()) == [1, 2, 5, 6, 8]
        assert sorted(r.id for r in pt.filter(F.col("score") > F.lit(5.0).cast("float")).collect()) == [5, 6, 8]
        assert sess.read.plan_iceberg(part_tbl, predicate=F.col("tag").startswith("alpha")).data_files == 2
        assert sess.read.plan_iceberg(part_tbl, predicate=F.col("code") == F.lit(b"\x08\x00\x00\x09")).data_files == 1

        # Verify OCTET_LENGTH works in Iceberg DELETE row-mutation predicates.
        spark.sql(f"DELETE FROM {part_tbl} WHERE OCTET_LENGTH(tag) = 5").collect()
        assert sorted(r.id for r in spark.table(part_tbl).collect()) == [1, 2, 3, 4, 5, 6]
