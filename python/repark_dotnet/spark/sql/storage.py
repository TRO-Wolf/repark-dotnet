"""Local readers and writers for the Spark-shaped façade."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from os import PathLike
from typing import TYPE_CHECKING, NoReturn, TypedDict, cast

import pyarrow.parquet as pq

from ._iceberg import SELECTORS, read_options
from ._partition import _partition_fields
from .dataframe import DataFrame

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from ...functions import Column
    from ...iceberg._types import CommitId, TableIdentifier, WriteReceipt
    from .session import SparkSession
    from .types import StructType


_Path = str | PathLike[str]


class _IcebergReadOptions(TypedDict, total=False):
    snapshot_id: int | None
    ref: str | None
    reference_type: str | None
    as_of_ms: int | None
    start_snapshot_id: int | None
    end_snapshot_id: int | None
    columns: Iterable[str] | None
    predicate: Column | None
    max_stage_bytes: int
    reader: str


class _IcebergRequiredWriteOptions(TypedDict):
    expected_snapshot_id: int | None
    commit_id: CommitId


class _IcebergWriteOptions(_IcebergRequiredWriteOptions, total=False):
    expected_table_uuid: str | None
    expected_schema_id: int | None
    expected_spec_id: int | None
    max_stage_bytes: int


class DataFrameReader:
    def __init__(
        self,
        session: SparkSession,
        *,
        _format: str = "parquet",
        _selectors: dict[str, object] | None = None,
        _file_options: dict[str, object] | None = None,
    ) -> None:
        self._session = session
        self._format = _format
        self._selectors: dict[str, object] = dict(_selectors) if _selectors is not None else {}
        self._file_options: dict[str, object] = dict(_file_options) if _file_options is not None else {}

    def _clone(
        self,
        *,
        fmt: str | None = None,
        selectors: dict[str, object] | None = None,
        file_options: dict[str, object] | None = None,
    ) -> DataFrameReader:
        return DataFrameReader(
            self._session,
            _format=self._format if fmt is None else fmt,
            _selectors=self._selectors if selectors is None else selectors,
            _file_options=self._file_options if file_options is None else file_options,
        )

    def format(self, source: str) -> DataFrameReader:
        if source not in ("parquet", "arrow", "iceberg", "csv", "json"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        return self._clone(fmt=source)

    def option(self, key: str, value: object) -> DataFrameReader:
        lowered = key.lower()
        if lowered in SELECTORS:
            new_sel = dict(self._selectors)
            new_sel[lowered] = value
            return self._clone(selectors=new_sel)
        if lowered in ("header", "sep", "delimiter", "inferschema"):
            new_opts = dict(self._file_options)
            new_opts[lowered] = value
            return self._clone(file_options=new_opts)
        if key != "mergeSchema" or str(value).lower() != "false":
            raise NotImplementedError(f"Unsupported reader option {key!r}")
        return self._clone()

    def options(self, **options: object) -> DataFrameReader:
        reader = self
        for key, value in options.items():
            reader = reader.option(key, value)
        return reader

    def schema(self, schema: StructType | str) -> NoReturn:
        raise NotImplementedError("Reader schema overrides are unsupported")

    def parquet(self, *paths: _Path, **options: object) -> DataFrame:
        from ..._hive_parquet import build_hive_frame, discover_parquet

        reader_obj = self.options(**options) if options else self
        reader_obj._reject_selectors()
        flat, hive = discover_parquet(paths)
        if hive is not None:
            return DataFrame(self._session, build_hive_frame(self._session._session, hive))
        if len(flat) > 1:
            first = pq.read_schema(flat[0])
            for path in flat[1:]:
                if not pq.read_schema(path).equals(first):
                    raise ValueError(f"Parquet fragment schema differs from the first file at {path}")
        reader = self._session._session.read
        # Build a balanced union DAG for directories with many fragments.
        frames = [reader.parquet(path) for path in flat]
        while len(frames) > 1:
            frames = [
                frames[i].union(frames[i + 1]) if i + 1 < len(frames) else frames[i] for i in range(0, len(frames), 2)
            ]
        return DataFrame(self._session, frames[0])

    def _reject_selectors(self) -> None:
        if self._selectors:
            raise ValueError("Iceberg selectors require an Iceberg table")

    def table(self, tableName: str) -> DataFrame:
        if not self._selectors:
            return self._session.table(tableName)
        return self.iceberg(tableName)

    def arrow(self, path: _Path) -> DataFrame:
        self._reject_selectors()
        return DataFrame(self._session, self._session._session.read.arrow(path))

    def csv(
        self,
        path: _Path,
        *,
        schema: StructType | str | None = None,
        sep: str | None = None,
        header: bool | str | None = None,
        inferSchema: bool | str | None = None,
    ) -> DataFrame:
        from .types import _to_arrow

        self._reject_selectors()
        raw_header = self._file_options.get("header", False) if header is None else header
        has_header = raw_header if isinstance(raw_header, bool) else str(raw_header).strip().lower() == "true"
        raw_infer = self._file_options.get("inferschema", True) if inferSchema is None else inferSchema
        infer = raw_infer if isinstance(raw_infer, bool) else str(raw_infer).strip().lower() == "true"
        delimiter = (
            sep if sep is not None else str(self._file_options.get("sep", self._file_options.get("delimiter", ",")))
        )
        arrow_schema = _to_arrow(schema) if schema is not None else None
        frame = self._session._session.read.csv(
            path, header=has_header, separator=delimiter, schema=arrow_schema, infer_schema=infer
        )
        if not has_header and schema is None:
            renames = {f"f{i}": f"_c{i}" for i in range(len(frame.columns)) if f"f{i}" in frame.columns}
            if renames:
                frame = frame.rename(renames)
        return DataFrame(self._session, frame)

    def json(self, path: _Path, *, schema: StructType | str | None = None) -> DataFrame:
        from .types import _to_arrow

        self._reject_selectors()
        arrow_schema = _to_arrow(schema) if schema is not None else None
        return DataFrame(self._session, self._session._session.read.json(path, schema=arrow_schema))

    def iceberg(self, identifier: TableIdentifier, **options: Unpack[_IcebergReadOptions]) -> DataFrame:
        translated = read_options(self._selectors, options)
        return DataFrame(self._session, self._session._session.read.iceberg(identifier, **translated))

    def load(
        self,
        path: _Path | Sequence[_Path],
        format: str | None = None,
        schema: StructType | str | None = None,
        **options: object,
    ) -> DataFrame:
        reader = self.format(format) if format is not None else self
        if reader._format in ("csv", "json") and isinstance(path, (str, PathLike)):
            reader = reader.options(**options) if options else reader
            return reader.csv(path, schema=schema) if reader._format == "csv" else reader.json(path, schema=schema)
        if schema is not None:
            reader.schema(schema)
        if reader._format == "iceberg":
            remaining = dict(options)
            for key in tuple(remaining):
                if key.lower() in SELECTORS:
                    reader = reader.option(key, remaining.pop(key))
            return reader.iceberg(cast("TableIdentifier", path), **cast(_IcebergReadOptions, remaining))
        reader = reader.options(**options) if options else reader
        if reader._format == "parquet" and isinstance(path, (list, tuple)):
            return reader.parquet(*path)
        return getattr(reader, reader._format)(path)


@dataclass(frozen=True)
class DataFrameWriter:
    _frame: DataFrame
    _mode: str = "error"
    _format: str = "parquet"
    _options: tuple[tuple[str, object], ...] = ()
    _partition_by: tuple[str, ...] = ()

    def mode(self, value: str) -> DataFrameWriter:
        if value not in ("error", "errorifexists", "overwrite", "append", "ignore"):
            raise NotImplementedError(f"Unsupported local write mode {value!r}")
        return replace(self, _mode=value)

    def partitionBy(self, *cols: str | Sequence[str]) -> DataFrameWriter:
        names: list[str] = []
        for item in cols:
            if isinstance(item, str):
                names.append(item)
            else:
                names.extend(item)
        if not names or any(not isinstance(c, str) or not c for c in names):
            raise ValueError("partitionBy requires one or more nonempty column names")
        if len(names) != len(set(names)):
            raise ValueError("partitionBy columns must be unique")
        return replace(self, _partition_by=tuple(names))

    def format(self, source: str) -> DataFrameWriter:
        if source not in ("parquet", "arrow", "csv", "json", "iceberg"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        return replace(self, _format=source)

    def option(self, key: str, value: object) -> DataFrameWriter:
        lowered = key.lower()
        if lowered == "qengine.commit-id":
            lowered = "repark.commit-id"
        if lowered not in (
            "header",
            "sep",
            "delimiter",
            "repark.commit-id",
            "branch",
            "target-file-size-bytes",
            "merge-schema",
            "fanout-enabled",
            "format-version",
        ):
            raise NotImplementedError(f"Unsupported writer option {key!r}")
        opts = dict(self._options)
        opts[lowered] = value
        return replace(self, _options=tuple(opts.items()))

    def options(self, **options: object) -> DataFrameWriter:
        writer = self
        for key, value in options.items():
            writer = writer.option(key, value)
        return writer

    def parquet(self, path: _Path, mode: str | None = None, **options: object) -> None:
        if options:
            key = next(iter(options))
            raise NotImplementedError(f"Unsupported writer option {key!r}")
        writer = self if mode is None else self.mode(mode)
        native_writer = self._frame._frame.write.mode(writer._mode)
        if writer._partition_by:
            native_writer = native_writer.partitionBy(*writer._partition_by)
        return native_writer.parquet(path)

    def arrow(self, path: _Path) -> None:
        return self._frame._frame.write.mode(self._mode).arrow(path)

    def csv(
        self,
        path: _Path,
        mode: str | None = None,
        *,
        sep: str | None = None,
        header: bool | str | None = None,
    ) -> None:
        writer = self if mode is None else self.mode(mode)
        opts = dict(writer._options)
        raw_header = opts.get("header", False) if header is None else header
        include_header = raw_header if isinstance(raw_header, bool) else str(raw_header).strip().lower() == "true"
        delimiter = sep if sep is not None else str(opts.get("sep", opts.get("delimiter", ",")))
        return self._frame._frame.write.mode(writer._mode).csv(path, header=include_header, separator=delimiter)

    def json(self, path: _Path, mode: str | None = None) -> None:
        writer = self if mode is None else self.mode(mode)
        return self._frame._frame.write.mode(writer._mode).json(path)

    def iceberg(
        self, identifier: TableIdentifier, *, mode: str, **options: Unpack[_IcebergWriteOptions]
    ) -> WriteReceipt:
        writer = self._frame._frame.write.mode(self._mode)
        return writer.iceberg(identifier, mode=mode, **options)

    def save(self, path: _Path, format: str | None = None, mode: str | None = None, **options: object) -> None:
        writer = self if format is None else self.format(format)
        if mode is not None:
            writer = writer.mode(mode)
        if options:
            writer = writer.options(**options)
        if writer._format == "iceberg":
            if not isinstance(path, str):
                raise TypeError("Iceberg save() requires a table identifier string")
            writer.saveAsTable(path)
            return
        return getattr(writer, writer._format)(path)

    def saveAsTable(
        self,
        name: str,
        format: str | None = None,
        mode: str | None = None,
        partitionBy: str | Sequence[str] | None = None,
        **options: object,
    ) -> None:
        """Write this DataFrame to an Iceberg catalog table using V1 save modes."""
        from ...iceberg._catalog import resolve_catalog

        writer = self
        if format is not None:
            if format.lower() != "iceberg":
                raise NotImplementedError(f"saveAsTable currently supports format='iceberg', got {format!r}")
            writer = writer.format("iceberg")
        if mode is not None:
            writer = writer.mode(mode)
        if partitionBy is not None:
            writer = writer.partitionBy(partitionBy)
        if options:
            writer = writer.options(**options)
        opts = dict(writer._options)
        v2 = self._frame.writeTo(name).using("iceberg")
        if writer._partition_by:
            v2 = v2.partitionedBy(*writer._partition_by)
        for k in ("repark.commit-id", "branch", "target-file-size-bytes", "merge-schema", "fanout-enabled"):
            if k in opts:
                v2 = v2.option(k, opts[k])
        if "format-version" in opts:
            v2 = v2.tableProperty("format-version", str(opts["format-version"]))
        catalog, parts = resolve_catalog(self._frame._frame._session, name)
        exists = catalog.table_exists(parts)
        if writer._mode == "ignore":
            if exists:
                return
            v2.create()
        elif writer._mode in ("error", "errorifexists"):
            v2.create()
        elif writer._mode == "append":
            if exists:
                v2.append()
            else:
                v2.create()
        elif writer._mode == "overwrite":
            if exists:
                if self._frame.sparkSession.conf.get("spark.sql.sources.partitionOverwriteMode", "static") == "dynamic":
                    v2.overwritePartitions()
                else:
                    v2.createOrReplace()
            else:
                v2.create()

    def insertInto(self, tableName: str, overwrite: bool | None = None) -> None:
        """Insert rows into an existing Iceberg table positionally, optionally overwriting."""
        from ... import functions as F
        from ...iceberg._catalog import resolve_catalog

        catalog, parts = resolve_catalog(self._frame._frame._session, tableName)
        snap = catalog.inspect_snapshot(parts)
        target_names = tuple(f["name"] for f in snap["current_schema"]["fields"])
        src_names = tuple(self._frame.columns)
        if len(src_names) != len(target_names):
            raise ValueError("insertInto requires the same number of columns as the target table")
        aligned = self._frame._frame.select(*(F.col(s).alias(t) for s, t in zip(src_names, target_names)))
        aligned_df = DataFrame(self._frame.sparkSession, aligned)
        v2 = aligned_df.writeTo(tableName).using("iceberg")
        opts = dict(self._options)
        for k in ("repark.commit-id", "branch", "target-file-size-bytes", "merge-schema", "fanout-enabled"):
            if k in opts:
                v2 = v2.option(k, opts[k])
        do_overwrite = self._mode == "overwrite" if overwrite is None else overwrite
        if do_overwrite:
            if self._frame.sparkSession.conf.get("spark.sql.sources.partitionOverwriteMode", "static") == "dynamic":
                v2.overwritePartitions()
            else:
                v2.overwrite("true")
        else:
            v2.append()


class DataFrameWriterV2:
    """Publish a DataFrame through a mounted native Iceberg catalog."""

    def __init__(self, df: DataFrame, table: str) -> None:
        if not isinstance(table, str) or not table:
            raise ValueError("Supply an Iceberg table identifier")
        self._df = df
        self._table = table
        self._commit_id: str | None = None
        self._partition: tuple[dict[str, str], ...] | None = None
        self._format_version: int | None = None
        self._table_properties: dict[str, str] = {}
        self._branch: str | None = None
        self._merge_schema: bool = False
        self._fanout_enabled: bool = False

    def using(self, provider: str) -> DataFrameWriterV2:
        if provider.lower() != "iceberg":
            raise NotImplementedError("Native writeTo currently supports Iceberg")
        return self

    def option(self, key: str, value: object) -> DataFrameWriterV2:
        lowered = key.lower()
        if lowered in ("repark.commit-id", "qengine.commit-id"):
            self._commit_id = str(value)
        elif lowered == "branch":
            branch_name = str(value).strip()
            if not branch_name:
                raise ValueError("Iceberg branch option must be a nonempty string")
            self._branch = branch_name
        elif lowered == "target-file-size-bytes":
            size = int(str(value))
            if size <= 0:
                raise ValueError("target-file-size-bytes must be positive")
            self._table_properties["write.target-file-size-bytes"] = str(size)
        elif lowered == "merge-schema":
            self._merge_schema = str(value).strip().lower() == "true" if not isinstance(value, bool) else value
        elif lowered == "fanout-enabled":
            self._fanout_enabled = str(value).strip().lower() == "true" if not isinstance(value, bool) else value
        elif lowered == "write-format":
            if str(value).strip().lower() != "parquet":
                raise NotImplementedError(f"Unsupported Iceberg write-format {value!r}; only 'parquet' is supported")
        else:
            raise NotImplementedError(f"Unsupported Iceberg option {key!r}")
        return self

    def options(self, **options: object) -> DataFrameWriterV2:
        for key, value in options.items():
            self.option(key, value)
        return self

    def tableProperty(self, property: str, value: str) -> DataFrameWriterV2:
        if not isinstance(property, str) or not property.strip():
            raise ValueError("Expected a nonempty Iceberg table property key")
        key = property.strip()
        val = str(value)
        if key == "format-version":
            if val not in ("2", "3"):
                raise ValueError("Iceberg format-version property must be '2' or '3'")
            self._format_version = int(val)
            return self
        if key == "write.format.default" and val.lower() != "parquet":
            raise NotImplementedError(f"Unsupported Iceberg write.format.default {val!r}; only 'parquet' is supported")
        self._table_properties[key] = val
        return self

    def partitionedBy(self, col: Column | str, *cols: Column | str) -> DataFrameWriterV2:
        """Declare identity or transformed fields for a single atomic table creation or replacement."""
        declarations: list[tuple[str, str]] = []
        for column in (col, *cols):
            expression = {"col": column} if isinstance(column, str) else column._expr
            source: object
            transform: object
            if expression.keys() == {"col"}:
                source, transform = expression["col"], "identity"
            elif expression.keys() == {"source", "partitionTransform"}:
                source, transform = expression["source"], expression["partitionTransform"]
            else:
                raise ValueError("Expected a column name or partition transform")
            if not isinstance(source, str) or not isinstance(transform, str):
                raise ValueError("Expected a column name or partition transform")
            declarations.append((source, transform))
        self._partition = _partition_fields(declarations)
        return self

    def _effective_branch(self) -> str | None:
        if self._branch is not None:
            return self._branch
        wap = self._df.sparkSession.conf.get("spark.wap.branch", "").strip()
        return wap or None

    def _maybe_evolve_schema(self, catalog: object, parts: tuple[str, ...]) -> None:
        if not self._merge_schema:
            return
        from uuid import uuid4

        from ...iceberg import NativeCatalog, SchemaChange
        from ._merge_into import _arrow_type_to_iceberg_str

        assert isinstance(catalog, NativeCatalog)
        head = catalog.inspect(parts)
        snap = catalog.inspect_snapshot(parts)
        existing = {f["name"] for f in snap["current_schema"]["fields"]}
        additions: list[SchemaChange] = [
            {"op": "add", "column": fld.name, "type": _arrow_type_to_iceberg_str(fld.type)}
            for fld in self._df._frame.schema
            if fld.name not in existing
        ]
        if additions:
            catalog.evolve_schema(
                parts,
                additions,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                expected_schema_id=head["schema_id"],
                commit_id=uuid4(),
            )

    def _publish(self, mode: str) -> None:
        from uuid import uuid4

        from ...iceberg._catalog import resolve_catalog

        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        if self._partition is not None and mode != "create":
            raise ValueError(
                "partitionedBy applies to table creation or replacement. Existing tables use their current spec"
            )
        if mode != "create":
            self._maybe_evolve_schema(catalog, parts)
        catalog._write_from_spark(
            frame,
            parts,
            mode=mode,
            commit_id=self._commit_id if self._commit_id is not None else uuid4(),
            initial_partition=self._partition,
            format_version=self._format_version if self._format_version is not None else 2,
            table_properties=self._table_properties or None,
            branch=self._effective_branch(),
        )

    def create(self) -> None:
        self._publish("create")

    def append(self) -> None:
        self._publish("append")

    def replace(self) -> None:
        """Atomically replace an existing Iceberg table in a single commit, preserving table UUID and history."""
        from uuid import uuid4

        from ...iceberg._catalog import resolve_catalog

        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        if not catalog.table_exists(parts):
            raise KeyError(f"Iceberg table {self._table!r} does not exist")
        catalog.replace_table(
            parts,
            frame=frame,
            commit_id=self._commit_id if self._commit_id is not None else uuid4(),
            format_version=self._format_version,
            initial_partition=self._partition,
            table_properties=self._table_properties or None,
        )

    def createOrReplace(self) -> None:
        """Create a new Iceberg table or atomically replace an existing one in a single commit."""
        from ...iceberg._catalog import resolve_catalog

        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        if catalog.table_exists(parts):
            self.replace()
        else:
            self.create()

    def overwritePartitions(self) -> None:
        """Replace only the partitions present in this DataFrame, using the table's current spec."""
        self._publish("overwritePartitions")

    def overwrite(self, condition: Column | str) -> None:
        """Replace rows matching a Column or SQL string; all incoming rows must match.

        SQL ``"true"`` and ``lit(True)`` retain whole-table overwrite behavior,
        including REST. Python booleans such as ``True`` are not predicates.
        Other predicates require a local or native S3 remote catalog and are evaluated natively.
        """
        from uuid import uuid4

        from ...functions import Column
        from ...iceberg._catalog import resolve_catalog

        if isinstance(condition, str):
            whole_table = condition.strip().lower() == "true"
        elif isinstance(condition, Column):
            whole_table = condition._expr.get("lit") is True and len(condition._expr) == 1
        else:
            raise TypeError("overwrite requires a Column or SQL predicate string")
        if whole_table:
            self._publish("overwrite")
            return
        if self._partition is not None:
            raise ValueError(
                "partitionedBy applies to table creation or replacement. Existing tables use their current spec"
            )
        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        catalog._row_mutation(
            frame,
            parts,
            mode="overwriteWhere",
            predicate=condition if isinstance(condition, str) else condition._expr,
            commit_id=self._commit_id if self._commit_id is not None else uuid4(),
            branch=self._effective_branch(),
        )
