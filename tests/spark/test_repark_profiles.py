"""Explicit profiles never discover or contact the user's catalogs."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import ReparkSession, sql
from repark_dotnet.spark.sql import SparkSession

_CONFIG = """
[default.session]
app_name = "base"
memory_limit_gb = 1
batch_size = 7
[default.conf]
spark.sql.sources.partitionOverwriteMode = "dynamic"
"repark.maxStateRows" = 4096
[research.session]
app_name = "desk"
batch_size = 3
execution_parallelism = 2
[research.conf]
repark.maxStateRows = 2000
"""


@pytest.mark.parametrize("first", [True, False])
def test_profile_snapshot_and_precedence_in_both_builder_orders(tmp_path: Path, first: bool) -> None:
    path = tmp_path / "repark.toml"
    path.write_text(_CONFIG)
    builder = ReparkSession.builder.app_name("explicit")
    if first:
        builder.config("repark.maxStateRows", 1000)
    builder.config_file(path, profile="research")
    if not first:
        builder.config("repark.maxStateRows", 1000)
    path.unlink()
    with builder.get_or_create() as spark:
        assert spark.appName == "explicit"
        assert spark.conf.get("repark.maxStateRows") == "1000"
        assert spark.conf.get("repark.maxMemoryBytes") == str(1 << 30)
        assert spark._session._options["executionParallelism"] == 2
        assert spark.conf.get("repark.batchSize") == "3"
        assert SparkSession.builder.getOrCreate() is builder.get_or_create() is spark
        assert spark.conf.get("spark.sql.sources.partitionOverwriteMode") == "dynamic"
        spark.create_dataframe(pa.table({"n": range(10)})).create_or_replace_temp_view("nums")
        with sql("SELECT n FROM nums").iter_batches() as batches:
            assert [b.num_rows for b in batches] == [3, 3, 3, 1]
        with spark.new_session() as child:
            child.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
            assert spark.conf.get("spark.sql.sources.partitionOverwriteMode") == "dynamic"
            assert child.catalog.listTables() == []


def test_conflicting_profile_cannot_mutate_existing_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "repark.toml"
    path.write_text(_CONFIG)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("REPARK_ENV", "research")
    with SparkSession.builder.create() as plain:
        assert plain.conf.get("repark.batchSize", None) is None
        with pytest.raises(ValueError, match="different configuration"):
            ReparkSession.builder.config_file(path).get_or_create()
        assert plain.conf.get("spark.sql.sources.partitionOverwriteMode") == "static"
    with SparkSession.builder.configFile(path).create() as base:
        assert base.appName == "base"
        assert ReparkSession.builder.config_file(path).get_or_create() is base
        with pytest.raises(ValueError, match="different configuration"):
            SparkSession.builder.configFile(path, profile="research").getOrCreate()
        with ReparkSession.builder.config_file(path, profile="research").create() as research:
            assert research.appName == "desk"
            assert research.conf.get("repark.maxStateRows") == "2000"
            assert base.conf.get("repark.maxStateRows") == "4096"
            assert sql("SELECT 42 AS n", session=base).sparkSession is base


@pytest.mark.parametrize("override", ["profile", "builder"])
def test_catalog_replacement_never_inherits_write_grants(tmp_path: Path, override: str) -> None:
    path = tmp_path / "repark.toml"
    src = tmp_path / "base" / "warehouse"
    other = tmp_path / "other" / "warehouse"
    path.write_text(f"""
[default.catalog.lab]
type = "sqlite"
warehouse = "{src.as_posix()}"
write-namespaces = "sales"
[research.catalog.lab]
type = "sqlite"
warehouse = "{other.as_posix()}"
""")
    builder = SparkSession.builder
    if override == "profile":
        builder.config_file(path, profile="research")
    else:
        builder.config_file(path).config(
            map={"spark.sql.catalog.lab.type": "sqlite", "spark.sql.catalog.lab.warehouse": str(other)}
        )
    with builder.create() as session:
        assert session.conf.get("spark.sql.catalog.lab.write-namespaces", None) is None
        assert session._session._catalogs["lab"].root == other.parent
        assert not session._session._catalogs["lab"].write_namespaces
    assert not src.exists() and not other.exists()


@pytest.mark.parametrize(
    "bad",
    [
        "[default.session]\nbatch_size = true",
        "[default.session]\nunknown_key = 1",
        '[default.conf]\nrepark.maxStateRows = 12\n"repark.maxStateRows" = 42',
        "[default.catalog.lab]\ntype = 'sqlite'\npassword = 'sensitive-value'",
        "[default]\nmisspelled = 1",
        "[default.session]\napp_name = 'sensitive-value",
    ],
)
def test_profile_errors_are_atomic_and_do_not_echo_values(tmp_path: Path, bad: str) -> None:
    path = tmp_path / "repark.toml"
    path.write_text(_CONFIG)
    builder = ReparkSession.builder.config_file(path)
    with pytest.raises(ValueError, match="Unknown profile"):
        builder.config_file(path, profile="missing")
    path.write_text(bad)
    with pytest.raises((ValueError, NotImplementedError)) as failure:
        builder.config_file(path)
    assert "sensitive-value" not in str(failure.value)
    with builder.create() as spark:
        assert spark.appName == "base"
    with builder.config_file(None).create() as reset:
        assert reset.conf.get("repark.batchSize", None) is None


def test_polars_keeps_nullable_arrow_values(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("polars")
    with ReparkSession.builder.create() as spark:
        table = pa.table({"id": [1, 2, 3], "n": pa.array([12, None, -34], pa.decimal128(12, 2))})
        frame = spark.create_dataframe(table)

        def reject_rows() -> None:
            raise AssertionError("Polars conversion must not call collect()")

        monkeypatch.setattr(frame, "collect", reject_rows)
        assert frame.to_polars().to_arrow().equals(table)
        assert frame.toPolars().to_arrow().equals(table)


def test_polars_rejects_series_conversion(monkeypatch: pytest.MonkeyPatch) -> None:
    polars = pytest.importorskip("polars")
    with ReparkSession.builder.create() as spark:
        frame = spark.create_dataframe(pa.table({"id": [1]}))
        monkeypatch.setattr(polars, "from_arrow", lambda *args, **kwargs: polars.Series("id", [1]))
        with pytest.raises(TypeError, match="Expected a Polars DataFrame"):
            frame.to_polars()


def test_legacy_qengine_env_and_config_keys_work_as_fallbacks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from repark_dotnet import _transport

    legacy_cli = tmp_path / "legacy-cli"
    legacy_cli.write_text("#!/bin/sh\n")
    legacy_cli.chmod(0o755)
    canonical_cli = tmp_path / "canonical-cli"
    canonical_cli.write_text("#!/bin/sh\n")
    canonical_cli.chmod(0o755)

    with monkeypatch.context() as cli_env:
        cli_env.delenv("REPARK_CLI", raising=False)
        cli_env.setenv("QENGINE_CLI", str(legacy_cli))
        assert _transport._host_command() == [str(legacy_cli.resolve())]

        cli_env.setenv("REPARK_CLI", str(canonical_cli))
        assert _transport._host_command() == [str(canonical_cli.resolve())]

    path = tmp_path / "legacy.toml"
    path.write_text(
        """
[default.conf]
"qengine.maxStateRows" = 2048
"qengine.batchSize" = 5
""",
        encoding="utf-8",
    )
    with ReparkSession.builder.config_file(path).create() as spark:
        assert spark._session._options["maxStateRows"] == 2048
        assert spark._session._options["batchSize"] == 5
