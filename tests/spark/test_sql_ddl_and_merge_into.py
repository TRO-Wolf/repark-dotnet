"""End-to-end tests for SQL DDL/DML parity (CREATE/DROP/DESCRIBE/USE/SHOW CATALOGS) and fluent mergeInto."""

from __future__ import annotations

import importlib.util
import os
import sys
import threading
from pathlib import Path
from types import ModuleType

import pytest
from repark_dotnet import ReparkSession
from repark_dotnet.iceberg import IcebergConflict
from repark_dotnet.spark.sql import functions as F


def _load_aws_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_glue_s3tables_ddl_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_sql_ddl_lifecycle_use_describe_unquoted_tblproperties_and_merge_into_local(tmp_path: Path) -> None:
    cfg = tmp_path / "reparkdn.yaml"
    cfg.write_text(
        """
version: 1
session:
  app_name: ddl-test
  default_catalog: lab
catalogs:
  lab:
    kind: sqlite
    warehouse: ./lake
  mem:
    kind: memory
""",
        encoding="utf-8",
    )

    with ReparkSession.builder.configFile(cfg).create() as reparkdn:
        # SHOW CATALOGS & USE navigation
        assert [r.catalog for r in reparkdn.sql("SHOW CATALOGS").collect()] == ["lab", "mem"]
        assert reparkdn.catalog.currentCatalog() == "lab"

        # CREATE NAMESPACE [IF NOT EXISTS] + bare SHOW NAMESPACES (uses default_catalog=lab)
        reparkdn.sql("CREATE NAMESPACE IF NOT EXISTS lab.trading")
        reparkdn.sql("CREATE NAMESPACE IF NOT EXISTS lab.trading")
        reparkdn.sql("CREATE SCHEMA lab.scratch_ns")
        assert [r.namespace for r in reparkdn.sql("SHOW NAMESPACES").collect()] == ["scratch_ns", "trading"]

        # USE catalog.namespace allows 1-part DDL/DML targets
        reparkdn.sql("USE lab.trading")
        reparkdn.sql(
            """
            CREATE TABLE IF NOT EXISTS positions (
                pos_id BIGINT NOT NULL,
                symbol STRING,
                qty BIGINT,
                px DOUBLE
            )
            USING iceberg
            PARTITIONED BY (symbol)
            TBLPROPERTIES ('format-version' = 3, 'write.merge.mode' = 'merge-on-read', 'demo.enabled' = true)
            """
        )
        # Re-running IF NOT EXISTS is a clean no-op
        reparkdn.sql(
            """
            CREATE TABLE IF NOT EXISTS lab.trading.positions (
                pos_id BIGINT NOT NULL,
                symbol STRING
            )
            USING iceberg
            """
        )

        # INSERT + SELECT
        reparkdn.createDataFrame(
            [(1, "ES", 10, 5900.0), (2, "NQ", 5, 21000.0)],
            "pos_id BIGINT, symbol STRING, qty BIGINT, px DOUBLE",
        ).createOrReplaceTempView("seed_pos")
        reparkdn.sql("INSERT INTO lab.trading.positions SELECT pos_id, symbol, qty, px FROM seed_pos")
        # 3-part, 2-part (via default_catalog), 1-part (via USE lab.trading), metadata table, and spark.table()
        expected_seed = [(1, 10), (2, 5)]
        assert [
            (r.pos_id, r.qty)
            for r in reparkdn.sql("SELECT pos_id, qty FROM lab.trading.positions ORDER BY pos_id").collect()
        ] == expected_seed
        assert [
            (r.pos_id, r.qty) for r in reparkdn.sql("SELECT pos_id, qty FROM positions ORDER BY pos_id").collect()
        ] == expected_seed
        assert [
            (r.pos_id, r.qty)
            for r in reparkdn.sql("SELECT pos_id, qty FROM trading.positions ORDER BY pos_id").collect()
        ] == expected_seed
        assert len(reparkdn.sql("SELECT snapshot_id FROM positions.snapshots").collect()) == 1
        assert [
            (r.pos_id, r.qty) for r in reparkdn.table("positions").select("pos_id", "qty").orderBy("pos_id").collect()
        ] == expected_seed
        assert [
            (r.pos_id, r.qty)
            for r in reparkdn.table("trading.positions").select("pos_id", "qty").orderBy("pos_id").collect()
        ] == expected_seed

        # DESCRIBE TABLE EXTENDED on Iceberg table + DESCRIBE on temp view
        desc_pairs = [(r.col_name, r.data_type) for r in reparkdn.sql("DESCRIBE TABLE EXTENDED positions").collect()]
        assert ("pos_id", "long") in desc_pairs
        assert ("symbol", "string") in desc_pairs
        assert ("symbol", "identity") in desc_pairs
        desc_rows = dict(desc_pairs)
        assert desc_rows["Format Version"] == "3"
        assert desc_rows["Catalog"] == "lab"
        assert desc_rows["Namespace"] == "trading"
        assert "# Partition Information" in desc_rows
        assert "# Detailed Table Information" in desc_rows

        view_desc = {r.col_name: r.data_type for r in reparkdn.sql("DESC seed_pos").collect()}
        assert view_desc["pos_id"] == "bigint"

        # Fluent DataFrame.mergeInto(...) with Column condition + updateAll / insertAll
        updates = reparkdn.createDataFrame(
            [(1, "ES", 25, 5915.5), (3, "CL", 40, 72.0)],
            "pos_id BIGINT, symbol STRING, qty BIGINT, px DOUBLE",
        )
        (
            updates.mergeInto("lab.trading.positions", F.col("target.pos_id") == F.col("source.pos_id"))
            .whenMatched()
            .updateAll()
            .whenNotMatched()
            .insertAll()
            .merge()
        )
        assert [
            (r.pos_id, r.symbol, r.qty, r.px)
            for r in reparkdn.sql("SELECT pos_id, symbol, qty, px FROM lab.trading.positions ORDER BY pos_id").collect()
        ] == [(1, "ES", 25, 5915.5), (2, "NQ", 5, 21000.0), (3, "CL", 40, 72.0)]

        # Fluent mergeInto with conditional delete + partial update
        delta = reparkdn.createDataFrame(
            [(2, "NQ", 0, 0.0), (3, "CL", 50, 73.25)],
            "pos_id BIGINT, symbol STRING, qty BIGINT, px DOUBLE",
        )
        (
            delta.merge_into("lab.trading.positions", F.col("target.pos_id") == F.col("source.pos_id"))
            .when_matched(F.col("source.qty") == 0)
            .delete()
            .when_matched()
            .update({"qty": F.col("source.qty"), "px": F.col("source.px")})
            .merge()
        )
        assert [
            (r.pos_id, r.qty, r.px)
            for r in reparkdn.sql("SELECT pos_id, qty, px FROM lab.trading.positions ORDER BY pos_id").collect()
        ] == [(1, 25, 5915.5), (3, 50, 73.25)]

        # CREATE TABLE IF NOT EXISTS ... AS SELECT (unquoted format-version = 2)
        reparkdn.sql(
            """
            CREATE TABLE IF NOT EXISTS lab.trading.ctas_demo
            USING iceberg
            TBLPROPERTIES ('format-version' = 2)
            AS SELECT pos_id, symbol FROM seed_pos
            """
        )
        # Re-run IF NOT EXISTS must preserve existing rows
        reparkdn.sql(
            "CREATE TABLE IF NOT EXISTS lab.trading.ctas_demo USING iceberg AS SELECT pos_id, symbol FROM seed_pos WHERE pos_id = 999"
        )
        assert [
            r.pos_id for r in reparkdn.sql("SELECT pos_id FROM lab.trading.ctas_demo ORDER BY pos_id").collect()
        ] == [1, 2]

        # Non-empty namespace drop fails with IcebergConflict; after DROP TABLE it succeeds!
        with pytest.raises(IcebergConflict):
            reparkdn.sql("DROP NAMESPACE lab.trading")

        reparkdn.sql("DROP TABLE lab.trading.positions PURGE")
        reparkdn.sql("DROP TABLE IF EXISTS lab.trading.positions")
        reparkdn.sql("DROP TABLE lab.trading.ctas_demo PURGE")
        assert reparkdn.sql("SHOW TABLES IN lab.trading").collect() == []

        reparkdn.sql("DROP NAMESPACE lab.trading")
        reparkdn.sql("DROP NAMESPACE IF EXISTS lab.trading")
        reparkdn.sql("DROP SCHEMA lab.scratch_ns")
        assert reparkdn.sql("SHOW NAMESPACES IN lab").collect() == []

        # DROP VIEW [IF EXISTS]
        reparkdn.sql("DROP VIEW seed_pos")
        reparkdn.sql("DROP VIEW IF EXISTS seed_pos")


def test_remote_s3tables_ddl_and_fluent_merge_into_via_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _load_aws_qual_module()
    region = mod.REGION
    arn = f"arn:aws:s3tables:{region}:600211469453:bucket/ddl-s3t-bucket"

    for k in list(os.environ):
        if k.startswith("REPARK_ICEBERG_"):
            monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", mod.LOOPBACK_ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", mod.LOOPBACK_SECRET_KEY)
    monkeypatch.setenv("AWS_SESSION_TOKEN", mod.LOOPBACK_SESSION_TOKEN)

    state = mod._AwsLoopbackState(
        omit_config_endpoints=True,
        omit_create_vended_creds=True,
        s3t_ambient_no_vending=True,
    )
    state.s3t_buckets[arn] = {"arn": arn, "name": "ddl-s3t-bucket", "ownerAccountId": "600211469453"}

    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    base = f"http://127.0.0.1:{server.server_address[1]}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        cfg = tmp_path / "reparkdn.yaml"
        cfg.write_text(
            f"""
version: 1
session:
  default_catalog: s3tables
storage:
  region: {region}
  s3_endpoint: {base}/
catalogs:
  s3tables:
    kind: s3tables
    warehouse: {arn}
    uri: {base}/iceberg/
""",
            encoding="utf-8",
        )
        with ReparkSession.builder.configFile(cfg).create() as reparkdn:
            reparkdn.sql("CREATE NAMESPACE IF NOT EXISTS s3tables.testing_ns")
            assert [r.namespace for r in reparkdn.sql("SHOW NAMESPACES").collect()] == ["testing_ns"]

            reparkdn.createDataFrame([(1, 10.0), (2, 20.0)], "id BIGINT, px DOUBLE").createOrReplaceTempView("bars")
            reparkdn.sql(
                """
                CREATE TABLE IF NOT EXISTS s3tables.testing_ns.demo_bars
                USING iceberg
                TBLPROPERTIES ('format-version' = 2, 'write.merge.mode' = 'merge-on-read')
                AS SELECT id, px FROM bars
                """
            )
            delta = reparkdn.createDataFrame([(2, 25.5), (3, 30.0)], "id BIGINT, px DOUBLE")
            (
                delta.mergeInto("s3tables.testing_ns.demo_bars", F.col("target.id") == F.col("source.id"))
                .whenMatched()
                .updateAll()
                .whenNotMatched()
                .insertAll()
                .merge()
            )
            assert [
                (r.id, r.px)
                for r in reparkdn.sql("SELECT id, px FROM s3tables.testing_ns.demo_bars ORDER BY id").collect()
            ] == [(1, 10.0), (2, 25.5), (3, 30.0)]

            desc = {
                r.col_name: r.data_type for r in reparkdn.sql("DESCRIBE TABLE EXTENDED testing_ns.demo_bars").collect()
            }
            assert desc["Format Version"] == "2"
            assert desc["Catalog"] == "s3tables"

            reparkdn.sql("DROP TABLE IF EXISTS s3tables.testing_ns.demo_bars")
            assert reparkdn.sql("SHOW TABLES IN s3tables.testing_ns").collect() == []
            reparkdn.sql("DROP NAMESPACE s3tables.testing_ns")
            assert reparkdn.sql("SHOW NAMESPACES IN s3tables").collect() == []
    finally:
        server.shutdown()
        server.server_close()


def test_merge_into_expressions_typed_literals_cast_immutability_and_guardrails(tmp_path: Path) -> None:
    from datetime import date, datetime, timezone
    from decimal import Decimal

    import pyarrow as pa
    import repark_dotnet as qe

    cfg = tmp_path / "merge_expr.yaml"
    cfg.write_text(
        "version: 1\nsession:\n  default_catalog: lab\ncatalogs:\n  lab:\n    kind: sqlite\n    warehouse: ./lake\n",
        encoding="utf-8",
    )
    with ReparkSession.builder.configFile(cfg).create() as spark:
        spark.sql("CREATE NAMESPACE lab.trading")
        spark.sql("USE lab.trading")
        spark.sql(
            """
            CREATE TABLE acct_items (
                id BIGINT NOT NULL,
                tag STRING NULL,
                qty BIGINT,
                amount DECIMAL(12, 4),
                rate DECIMAL(6, 4),
                trade_date DATE,
                updated_at TIMESTAMP
            ) USING iceberg
            """
        )
        t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 6, 15, 12, 30, 0, tzinfo=timezone.utc)
        seed = pa.table(
            {
                "id": pa.array([1, 2, 3], pa.int64()),
                "tag": pa.array(["a", None, "c"], pa.string()),
                "qty": pa.array([10, 20, 30], pa.int64()),
                "amount": pa.array([Decimal("1.2500"), Decimal("2.5000"), Decimal("3.7500")], pa.decimal128(12, 4)),
                "rate": pa.array([Decimal("1.0000"), Decimal("2.0000"), Decimal("3.0000")], pa.decimal128(6, 4)),
                "trade_date": pa.array([date(2026, 6, 1)] * 3, pa.date32()),
                "updated_at": pa.array([t0] * 3, pa.timestamp("us", tz="UTC")),
            }
        )
        spark.createDataFrame(seed).writeTo("acct_items").append()

        # Core DataFrame exposes snake_case create_or_replace_temp_view
        with qe.Session() as core:
            core_df = core.createDataFrame(pa.table({"x": pa.array([1, 2], pa.int64())}))
            core_df.create_or_replace_temp_view("core_v")
            assert core.sql("SELECT COUNT(*) AS n FROM core_v").to_arrow().to_pylist() == [{"n": 2}]

        from repark_dotnet.spark.sql._merge_into import _expr_to_sql

        assert _expr_to_sql(F.col("source.raw_amt").cast("decimal(12, 4)")._expr) == (
            "CAST(`source`.`raw_amt` AS DECIMAL(12, 4))"
        )

        # Exercise isNull, isNotNull, unary negate, isin (non-empty and empty), F.when/otherwise,
        # Decimal BD literal, date/UTC timestamp literals, CAST AS DECIMAL(12, 4), qualified target LHS,
        # backticked target, trailing `--` comment, and immutable builder branching.
        src = pa.table(
            {
                "id": pa.array([1, 2, 3, 4], pa.int64()),
                "tag": pa.array(["x", "filled", "z", "new"], pa.string()),
                "qty": pa.array([5, 7, 9, 11], pa.int64()),
                "raw_amt": pa.array(
                    [Decimal("10.1234"), Decimal("20.5678"), Decimal("30.0001"), Decimal("40.2500")],
                    pa.decimal128(12, 4),
                ),
            }
        )
        src_df = spark.createDataFrame(src)
        base = src_df.mergeInto("`lab`.`trading`.`acct_items`", F.col("target.id") == F.col("source.id"))

        # Branching a writer must not mutate the shared base writer
        branch_a = base.whenMatched(F.col("source.id").isin([])).delete()
        assert len(base._clauses) == 0
        assert len(branch_a._clauses) == 1

        # whenNotMatchedBySource builds a clause without mutating base
        branch_b = base.whenNotMatchedBySource().delete()
        assert len(base._clauses) == 0
        assert len(branch_b._clauses) == 1

        # Naive datetime and NaN float fail fast
        with pytest.raises(NotImplementedError, match="UTC"):
            base.whenMatched().update({"updated_at": F.lit(datetime(2026, 6, 15, 12, 0))}).merge()
        with pytest.raises(ValueError, match="Non-finite"):
            base.whenMatched().update({"qty": F.lit(float("nan"))}).merge()

        (
            base.whenMatched(F.col("target.tag").isNull())
            .update(
                {
                    "target.tag": F.col("source.tag"),
                    "qty": -F.col("source.qty"),
                    "amount": F.col("source.raw_amt").cast("decimal(12, 4)"),
                    "trade_date": F.lit(date(2026, 6, 15)),
                    "updated_at": F.lit(t1),
                }
            )
            .whenMatched(
                F.col("target.tag").isNotNull()
                & F.col("source.id").isin([1])
                & (F.col("target.amount") >= F.lit(Decimal("1.0000")))
            )
            .update(
                {
                    "tag": F.when(F.col("source.qty") > 0, F.lit("pos")).otherwise(F.lit("neg")),
                    "rate": F.lit(Decimal("99.8765")),
                }
            )
            .whenMatched("source.id = 3 -- trailing comment must not eat next clause")
            .delete()
            .whenNotMatched(F.col("source.id").isin([4]) & ~F.col("source.id").isin([]))
            .insert(
                {
                    "id": F.col("source.id"),
                    "tag": F.col("source.tag"),
                    "qty": F.col("source.qty"),
                    "amount": F.col("source.raw_amt").cast("decimal(12, 4)"),
                    "rate": F.lit(Decimal("12.3456")),
                    "trade_date": F.lit(date(2026, 6, 15)),
                    "updated_at": F.lit(t1),
                }
            )
            .merge()
        )
        rows = [
            (r.id, r.tag, r.qty, r.amount, r.rate, r.trade_date, r.updated_at)
            for r in spark.sql(
                "SELECT id, tag, qty, amount, rate, trade_date, updated_at FROM acct_items ORDER BY id"
            ).collect()
        ]
        assert rows == [
            (1, "pos", 10, Decimal("1.2500"), Decimal("99.8765"), date(2026, 6, 1), t0.replace(tzinfo=None)),
            (2, "filled", -7, Decimal("20.5678"), Decimal("2.0000"), date(2026, 6, 15), t1.replace(tzinfo=None)),
            (4, "new", 11, Decimal("40.2500"), Decimal("12.3456"), date(2026, 6, 15), t1.replace(tzinfo=None)),
        ]


def test_sql_ddl_catalog_resolution_metadata_disambiguation_and_atomic_replace(tmp_path: Path) -> None:
    import pyarrow as pa
    from repark_dotnet.iceberg import NativeCatalog

    # 1. Uninitialized local dir and 0-byte catalog.db do not crash namespace_exists / DROP NAMESPACE IF EXISTS
    empty_dir = tmp_path / "uninit"
    empty_dir.mkdir()
    uninit = NativeCatalog.local(empty_dir, name="u", write_namespaces=("ns",))
    assert uninit.namespace_exists("ns") is False

    zero_db_dir = tmp_path / "zero_db"
    (zero_db_dir / "warehouse").mkdir(parents=True)
    (zero_db_dir / "catalog.db").write_bytes(b"")
    zero_cat = NativeCatalog.local(zero_db_dir, name="z", write_namespaces=("ns",))
    assert zero_cat.namespace_exists("ns") is False

    cfg = tmp_path / "cat_res.yaml"
    cfg.write_text(
        "version: 1\nsession:\n  default_catalog: lab\ncatalogs:\n  lab:\n    kind: sqlite\n    warehouse: ./lake\n",
        encoding="utf-8",
    )
    with ReparkSession.builder.configFile(cfg).create() as spark:
        spark.sql("DROP NAMESPACE IF EXISTS lab.never_created")
        spark.sql("CREATE NAMESPACE lab.trading")
        spark.sql("CREATE NAMESPACE lab.audit")
        spark.sql("CREATE NAMESPACE lab.org")
        spark.sql("CREATE NAMESPACE lab.org.team")

        # Local WITH DBPROPERTIES fails fast; CREATE TABLE column COMMENT is persisted
        with pytest.raises(NotImplementedError, match="namespace properties"):
            spark.sql("CREATE NAMESPACE lab.bad_props WITH DBPROPERTIES ('owner' = 'me')")
        spark.sql("CREATE TABLE lab.trading.with_c (id BIGINT COMMENT 'row identifier') USING iceberg")
        desc_c = {r.col_name: r.comment for r in spark.sql("DESCRIBE lab.trading.with_c").collect()}
        assert desc_c["id"] == "row identifier"

        # Real table named `audit.history` alongside `trading.positions`
        spark.createDataFrame([(1, 100), (2, 200)], "id BIGINT, v BIGINT").createOrReplaceTempView("tmp_seed")
        spark.sql(
            """
            CREATE TABLE lab.trading.positions
            USING iceberg
            TBLPROPERTIES ('retention.offset' = -1, 'max.delta' = +5)
            AS WITH cte AS (SELECT id, v, id % 2 AS parity FROM tmp_seed)
            SELECT id, v, parity FROM cte
            """
        )
        spark.sql("CREATE TABLE lab.audit.history USING iceberg AS SELECT id, v FROM tmp_seed WHERE id = 1")
        spark.sql(
            "CREATE TABLE lab.trading.staging USING iceberg AS SELECT CAST(2 AS BIGINT) AS id, CAST(999 AS BIGINT) AS v, CAST(0 AS BIGINT) AS parity"
        )

        spark.sql("USE lab.trading")

        # Bare SHOW TABLES includes BOTH current namespace tables and temp views
        shown = [(r.namespace, r.tableName, r.isTemporary) for r in spark.sql("SHOW TABLES").collect()]
        assert ("trading", "positions", False) in shown
        assert ("trading", "staging", False) in shown
        assert ("", "tmp_seed", True) in shown

        # 2-part metadata disambiguation: audit.history is a real table; positions.snapshots is metadata!
        assert [(r.id, r.v) for r in spark.sql("SELECT id, v FROM audit.history").collect()] == [(1, 100)]
        assert len(spark.sql("SELECT snapshot_id FROM positions.snapshots").collect()) == 1

        # 1-part parity across Catalog, read.option().table, writeTo, and MERGE USING <iceberg_table>
        assert spark.catalog.tableExists("positions")
        assert spark.catalog.getTable("positions").name == "positions"
        assert spark.catalog.getTable("positions").namespace == ["trading"]
        listed_names = {t.name for t in spark.catalog.listTables()}
        assert {"positions", "staging", "tmp_seed"}.issubset(listed_names)
        assert {t.name for t in spark.catalog.listTables("trading")} >= {"positions", "staging"}

        snap_id = spark._session._catalogs["lab"].inspect("trading.positions")["snapshot_id"]
        assert snap_id is not None
        assert spark.read.option("snapshot-id", snap_id).table("positions").count() == 2

        spark.createDataFrame([(3, 300, 1)], "id BIGINT, v BIGINT, parity BIGINT").writeTo("positions").append()
        assert spark.table("positions").count() == 3

        spark.sql(
            """
            MERGE INTO positions t
            USING staging s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET v = s.v
            """
        )
        assert [(r.id, r.v) for r in spark.sql("SELECT id, v FROM positions ORDER BY id").collect()] == [
            (1, 100),
            (2, 999),
            (3, 300),
        ]

        # WITH CTE in INSERT INTO
        spark.sql(
            "INSERT INTO positions WITH extra AS (SELECT CAST(4 AS BIGINT) AS id, CAST(400 AS BIGINT) AS v, CAST(0 AS BIGINT) AS parity) SELECT * FROM extra"
        )
        assert spark.table("positions").count() == 4

        # Empty-schema CREATE OR REPLACE TABLE must reject invalid partition specs atomically without modifying existing table!
        from repark_dotnet.spark.sql.errors import AnalysisException

        with pytest.raises((ValueError, AnalysisException), match="Unknown partition source"):
            spark.sql(
                "CREATE OR REPLACE TABLE positions (id BIGINT, name STRING) USING iceberg PARTITIONED BY (missing_col)"
            )
        with pytest.raises((ValueError, AnalysisException), match="does not support source type"):
            spark.sql(
                "CREATE OR REPLACE TABLE positions (id BIGINT, name STRING) USING iceberg PARTITIONED BY (days(name))"
            )
        assert spark.table("positions").count() == 4

        # Multi-level namespace support after USE lab + parent drop guard
        spark.sql("USE lab")
        spark.sql("CREATE TABLE org.team.events USING iceberg AS SELECT id FROM tmp_seed")
        assert [r.id for r in spark.sql("SELECT id FROM org.team.events ORDER BY id").collect()] == [1, 2]
        assert [r.tableName for r in spark.sql("SHOW TABLES IN org.team").collect()] == ["events"]
        assert [r.namespace for r in spark.sql("SHOW NAMESPACES IN org").collect()] == ["org.team"]
        with pytest.raises(IcebergConflict):
            spark.sql("DROP NAMESPACE org")
        spark.sql("DROP TABLE org.team.events")
        spark.sql("DROP NAMESPACE org.team")
        spark.sql("DROP NAMESPACE org")

        # DESCRIBE formats nested ARRAY / MAP / STRUCT cleanly (no raw dict repr)
        nested_schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("tags", pa.list_(pa.string())),
                pa.field("attrs", pa.map_(pa.string(), pa.int64())),
                pa.field("meta", pa.struct([pa.field("k", pa.int32()), pa.field("v", pa.string())])),
            ]
        )
        spark._session._catalogs["lab"].create_table("trading.nested_tbl", schema=nested_schema)
        desc = {r.col_name: r.data_type for r in spark.sql("DESCRIBE lab.trading.nested_tbl").collect()}
        assert desc["tags"] == "array<string>"
        assert desc["attrs"] == "map<string,long>"
        assert desc["meta"] == "struct<k:int,v:string>"
