"""Local readers and writers for the Spark-shaped façade."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from os import PathLike
from pathlib import Path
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


def _parquet_files(locations: Sequence[_Path]) -> Iterator[Path]:
    if not locations:
        raise ValueError("Provide at least one Parquet path")
    for location in locations:
        path = Path(location).expanduser().resolve(strict=True)
        if path.is_file():
            yield path
            continue
        if not path.is_dir():
            raise ValueError(f"Expected a Parquet file or directory at {path}")
        children = sorted(child for child in path.iterdir() if not child.name.startswith((".", "_")))
        if any(child.is_dir() for child in children):
            raise NotImplementedError("Partitioned or nested Parquet directories are unsupported")
        files = [child.resolve() for child in children if child.is_file() and child.suffix == ".parquet"]
        if not files:
            raise FileNotFoundError(f"No Parquet files in {path}")
        yield from files


class DataFrameReader:
    def __init__(self, session: SparkSession) -> None:
        self._session = session
        self._format = "parquet"
        self._selectors: dict[str, object] = {}

    def format(self, source: str) -> DataFrameReader:
        if source not in ("parquet", "arrow", "iceberg"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        self._format = source
        return self

    def option(self, key: str, value: object) -> DataFrameReader:
        if key.lower() in SELECTORS:
            self._selectors[key.lower()] = value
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
        self.options(**options)
        self._reject_selectors()
        files = list(dict.fromkeys(_parquet_files(paths)))
        if len(files) > 1:
            first = pq.read_schema(files[0])
            for path in files[1:]:
                if not pq.read_schema(path).equals(first):
                    raise ValueError(f"Parquet fragment schema differs from the first file at {path}")
        reader = self._session._session.read
        # Build a balanced union DAG for directories with many fragments.
        frames = [reader.parquet(path) for path in files]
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
        if schema is not None:
            self.schema(schema)
        if format is not None:
            self.format(format)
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

    def mode(self, value: str) -> DataFrameWriter:
        if value not in ("error", "errorifexists", "overwrite"):
            raise NotImplementedError(f"Unsupported local write mode {value!r}")
        return replace(self, _mode=value)

    def format(self, source: str) -> DataFrameWriter:
        if source not in ("parquet", "arrow"):
            raise NotImplementedError(f"Unsupported format {source!r}")
        return replace(self, _format=source)

    def option(self, key: str, value: object) -> NoReturn:
        raise NotImplementedError(f"Unsupported writer option {key!r}")

    def parquet(self, path: _Path, mode: str | None = None, **options: object) -> None:
        if options:
            self.option(*next(iter(options.items())))
        writer = self if mode is None else self.mode(mode)
        return self._frame._frame.write.mode(writer._mode).parquet(path)

    def arrow(self, path: _Path) -> None:
        return self._frame._frame.write.mode(self._mode).arrow(path)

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
            writer.option(*next(iter(options.items())))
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
