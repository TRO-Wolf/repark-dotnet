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
    def __init__(self, session: SparkSession) -> None:
        self._session = session
        self._format = "parquet"
        self._selectors: dict[str, object] = {}
        self._file_options: dict[str, object] = {}

    def format(self, source: str) -> DataFrameReader:
        if source not in ("parquet", "arrow", "iceberg", "csv", "json"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        self._format = source
        return self

    def option(self, key: str, value: object) -> DataFrameReader:
        lowered = key.lower()
        if lowered in SELECTORS:
            self._selectors[lowered] = value
            return self
        if lowered in ("header", "sep", "delimiter", "inferschema"):
            self._file_options[lowered] = value
            return self
        if key != "mergeSchema" or str(value).lower() != "false":
            raise NotImplementedError(f"Unsupported reader option {key!r}")
        return self

    def options(self, **options: object) -> DataFrameReader:
        for key, value in options.items():
            self.option(key, value)
        return self

    def schema(self, schema: StructType | str) -> NoReturn:
        raise NotImplementedError("Reader schema overrides are unsupported")

    def parquet(self, *paths: _Path, **options: object) -> DataFrame:
        from ..._hive_parquet import build_hive_frame, discover_parquet

        self.options(**options)
        self._reject_selectors()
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
        if format is not None:
            self.format(format)
        if self._format in ("csv", "json") and isinstance(path, (str, PathLike)):
            self.options(**options)
            return self.csv(path, schema=schema) if self._format == "csv" else self.json(path, schema=schema)
        if schema is not None:
            self.schema(schema)
        if self._format == "iceberg":
            for key in tuple(options):
                if key.lower() in SELECTORS:
                    self.option(key, options.pop(key))
            return self.iceberg(cast("TableIdentifier", path), **cast(_IcebergReadOptions, options))
        self.options(**options)
        if self._format == "parquet" and isinstance(path, (list, tuple)):
            return self.parquet(*path)
        return getattr(self, self._format)(path)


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
        if source not in ("parquet", "arrow", "csv", "json"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        return replace(self, _format=source)

    def option(self, key: str, value: object) -> DataFrameWriter:
        lowered = key.lower()
        if lowered not in ("header", "sep", "delimiter"):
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
        return getattr(writer, writer._format)(path)


class DataFrameWriterV2:
    """Publish a DataFrame through a mounted native Iceberg catalog."""

    def __init__(self, df: DataFrame, table: str) -> None:
        if not isinstance(table, str) or not table:
            raise ValueError("Supply an Iceberg table identifier")
        self._df = df
        self._table = table
        self._commit_id: str | None = None
        self._partition: tuple[dict[str, str], ...] | None = None

    def using(self, provider: str) -> DataFrameWriterV2:
        if provider.lower() != "iceberg":
            raise NotImplementedError("Native writeTo currently supports Iceberg")
        return self

    def option(self, key: str, value: object) -> DataFrameWriterV2:
        if key.lower() != "qengine.commit-id":
            raise NotImplementedError(f"Unsupported Iceberg option {key!r}")
        self._commit_id = str(value)
        return self

    def options(self, **options: object) -> DataFrameWriterV2:
        for key, value in options.items():
            self.option(key, value)
        return self

    def tableProperty(self, property: str, value: str) -> DataFrameWriterV2:
        if (property, value) not in (("format-version", "2"), ("write.format.default", "parquet")):
            raise NotImplementedError(f"Unsupported Iceberg table property {property!r}")
        return self

    def partitionedBy(self, col: Column | str, *cols: Column | str) -> DataFrameWriterV2:
        """Declare identity or transformed fields for a single atomic table creation."""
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

    def _publish(self, mode: str) -> None:
        from uuid import uuid4

        from ...iceberg._catalog import resolve_catalog

        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        if self._partition is not None and mode != "create":
            raise ValueError("partitionedBy applies to table creation. Existing tables use their current spec")
        catalog._write_from_spark(
            frame,
            parts,
            mode=mode,
            commit_id=self._commit_id if self._commit_id is not None else uuid4(),
            initial_partition=self._partition,
        )

    def create(self) -> None:
        self._publish("create")

    def append(self) -> None:
        self._publish("append")

    def overwritePartitions(self) -> None:
        """Replace only the partitions present in this DataFrame, using the table's current spec."""
        self._publish("overwritePartitions")

    def overwrite(self, condition: Column | str) -> None:
        """Replace rows matching a Column or SQL string; all incoming rows must match.

        SQL ``"true"`` and ``lit(True)`` retain whole-table overwrite behavior,
        including REST. Python booleans such as ``True`` are not predicates.
        Other predicates require a local catalog and are evaluated natively.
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
            raise ValueError("partitionedBy applies to table creation. Existing tables use their current spec")
        frame = self._df._frame
        catalog, parts = resolve_catalog(frame._session, self._table)
        catalog._row_mutation(
            frame,
            parts,
            mode="overwriteWhere",
            predicate=condition if isinstance(condition, str) else condition._expr,
            commit_id=self._commit_id if self._commit_id is not None else uuid4(),
        )
