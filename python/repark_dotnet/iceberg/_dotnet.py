"""Thin client for the C# catalog and snapshot binder."""

from __future__ import annotations

import json
from base64 import b64encode
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from hashlib import sha256
from os import PathLike, environ
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

from .. import _transport
from .._env import env_get as _env_get
from ..dataframe import DataFrame
from ._dotnet_receipts import _decode_receipt, _merge_fence, _merge_lookup, _merge_reservation, _receipt
from ._file_pages import IcebergFilePages
from ._promotion import MergePromotionInventory, decode_inventory
from ._staging import decode_creation, decode_creation_staging, decode_write_staging
from ._types import (
    CatalogActivity,
    CommitId,
    CommitReceipt,
    CompactionReceipt,
    CreationInventory,
    CreationStagingInventory,
    ExpirationInventory,
    FormatUpgradeReceipt,
    IcebergConflict,
    IcebergFileInfo,
    MergeFenceResult,
    MergeLookupResult,
    MergeReceipt,
    MergeReservationResult,
    MergeStagingRecoveryResult,
    MetadataInventory,
    OrphanInventory,
    PartitionChange,
    PartitionReceipt,
    ReaderRegistration,
    RefOptions,
    RefReceipt,
    RetentionInventory,
    SchemaChange,
    SchemaReceipt,
    SnapshotInfo,
    SnapshotInspection,
    SnapshotLogEntry,
    SnapshotRef,
    SortFieldSpec,
    SortOrderReceipt,
    TableIdentifier,
    TableInspection,
    WriteReceipt,
    WriteStagingInventory,
)
from ._uploads import RestUploadInventory
from ._uploads import inspect_uploads as _inspect_uploads

if TYPE_CHECKING:
    import pyarrow as pa

    from ..functions import Column
    from ..session import Session
    from ._scan import IcebergScanPlan


@dataclass(frozen=True)
class NativeCatalog:
    """A SQLite, REST or Glue catalog handled by the bundled .NET engine."""

    root: Path
    name: str
    logical_prefix: str | None = None
    write_namespaces: frozenset[str] = frozenset()
    _remote_json: str | None = field(default=None, repr=False)
    _host_env: Mapping[str, str] | None = field(default=None, repr=False, compare=False, hash=False)
    _worker: _transport.WorkerSlot | None = field(default=None, repr=False, compare=False, hash=False)

    @classmethod
    def rest(
        cls,
        uri: str,
        *,
        storage: Mapping[str, object],
        warehouse: str | None = None,
        name: str = "iceberg",
        write_namespaces: Iterable[str] = (),
        request_vended_credentials: bool = False,
    ) -> NativeCatalog:
        """Open a REST catalog. Writes require both a namespace grant and a host-authorized existing table."""
        from ._remote import remote_settings

        if not isinstance(name, str) or not name.strip():
            raise ValueError("A catalog name is required")
        settings = remote_settings(uri, storage=dict(storage), warehouse=warehouse)
        if request_vended_credentials:
            settings["requestVendedCredentials"] = True
        if isinstance(write_namespaces, str):
            raise TypeError("Provide a sequence of writable namespaces")
        grants = frozenset(write_namespaces)
        if grants and (
            not warehouse
            or storage.get("kind") != "s3"
            or storage.get("logicalPrefix") is not None
            or storage.get("storagePrefix") is not None
            or not all(isinstance(ns, str) and ns.strip() for ns in grants)
        ):
            raise ValueError("REST writes require a named warehouse, explicit namespaces and unremapped S3 storage")
        return cls(
            Path("."), name, write_namespaces=grants, _remote_json=json.dumps(settings, sort_keys=True, allow_nan=False)
        )

    @classmethod
    def glue(
        cls,
        *,
        region: str,
        catalog_id: str = "self",
        storage: Mapping[str, object],
        endpoint: str | None = None,
        warehouse: str | None = None,
        name: str = "glue",
        use_rest: bool = False,
        request_vended_credentials: bool = False,
        write_namespaces: Iterable[str] = (),
    ) -> NativeCatalog:
        """Open an AWS Glue catalog (native RPC or Glue Iceberg REST endpoint) with host-owned credentials."""
        from ._remote import remote_settings

        valid_id = isinstance(catalog_id, str) and (
            catalog_id == "self" or (len(catalog_id) == 12 and catalog_id.isascii() and catalog_id.isdigit())
        )
        if not valid_id:
            raise ValueError("A 12-digit AWS Glue catalog ID (or 'self') is required")
        if not region or storage.get("kind") != "s3" or storage.get("region") != region:
            raise ValueError("Provide S3 storage in the Glue catalog region")
        if not name.strip():
            raise ValueError("A catalog name is required")
        if isinstance(write_namespaces, str):
            raise TypeError("Provide a sequence of writable namespaces")
        grants = frozenset(write_namespaces)
        aws_domain = "amazonaws.com.cn" if region.startswith("cn-") else "amazonaws.com"
        default_uri = (
            f"https://glue.{region}.{aws_domain}/iceberg/" if use_rest else f"https://glue.{region}.{aws_domain}/"
        )
        normalized_warehouse = warehouse.rstrip("/") + "/" if warehouse else None
        settings = remote_settings(endpoint or default_uri, storage=storage, warehouse=normalized_warehouse)
        settings["glueCatalogId"] = catalog_id
        if use_rest:
            settings["glueUseRest"] = True
        if request_vended_credentials:
            settings["requestVendedCredentials"] = True
        return cls(
            Path("."), name, write_namespaces=grants, _remote_json=json.dumps(settings, sort_keys=True, allow_nan=False)
        )

    @classmethod
    def s3_tables(
        cls,
        *,
        table_bucket_arn: str,
        region: str,
        storage: Mapping[str, object],
        endpoint: str | None = None,
        request_vended_credentials: bool = True,
        name: str = "s3tables",
        write_namespaces: Iterable[str] = (),
    ) -> NativeCatalog:
        """Open an AWS S3 Tables catalog (Iceberg REST + Control Plane) with SigV4 signing."""
        import re

        from ._remote import remote_settings

        if not isinstance(table_bucket_arn, str) or not re.fullmatch(
            r"arn:aws(?:-us-gov|-cn)?:s3tables:[a-z0-9-]+:\d{12}:bucket/[a-z0-9][a-z0-9-]{1,61}[a-z0-9]",
            table_bucket_arn,
        ):
            raise ValueError("Expected a valid AWS S3 Tables bucket ARN")
        if not region or storage.get("kind") != "s3" or storage.get("region") != region:
            raise ValueError("Provide S3 storage in the S3 Tables bucket region")
        if not name.strip():
            raise ValueError("A catalog name is required")
        if isinstance(write_namespaces, str):
            raise TypeError("Provide a sequence of writable namespaces")
        grants = frozenset(write_namespaces)
        aws_domain = "amazonaws.com.cn" if region.startswith("cn-") else "amazonaws.com"
        default_uri = f"https://s3tables.{region}.{aws_domain}/iceberg/"
        settings = remote_settings(endpoint or default_uri, storage=storage)
        settings["s3TableBucketArn"] = table_bucket_arn
        settings["requestVendedCredentials"] = bool(request_vended_credentials)
        return cls(
            Path("."), name, write_namespaces=grants, _remote_json=json.dumps(settings, sort_keys=True, allow_nan=False)
        )

    def _read_settings(self) -> dict[str, object]:
        if self._remote_json is not None:
            return {"remote": json.loads(self._remote_json)}
        return {"root": str(self.root), "catalog": self.name, "logicalPrefix": self.logical_prefix}

    @classmethod
    def local(
        cls,
        root: str | PathLike[str],
        *,
        name: str = "repark",
        logical_prefix: str | None = None,
        write_namespaces: Iterable[str] = (),
    ) -> NativeCatalog:
        """Mount an existing catalog. A logical prefix explicitly relocates an immutable export."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("A catalog name is required")
        if isinstance(write_namespaces, str):
            raise TypeError("Provide a sequence of writable namespaces")
        grants = frozenset(write_namespaces)
        if grants and logical_prefix is not None:
            raise ValueError("Relocated exports are read-only")
        if not all(isinstance(ns, str) and ns.strip() for ns in grants):
            raise ValueError("Invalid write namespace")
        return cls(Path(root).expanduser().absolute(), name, logical_prefix, grants)

    def _invalidate_worker_table(self, request: Mapping[str, Any]) -> None:
        if self._worker is None or self._worker._process is None or self._worker._closed:
            return
        for key in ("identifier", "source", "destination"):
            ident = request.get(key)
            if isinstance(ident, (list, tuple)) and len(ident) >= 2:
                try:
                    self._text(
                        {
                            "version": 3,
                            "queryId": str(uuid4()),
                            "action": "icebergCacheControl",
                            "op": "invalidateTable",
                            "identifier": list(ident),
                            "options": {},
                        },
                        worker=self._worker,
                    )
                except Exception:
                    pass

    def _text(self, request: Mapping[str, Any], *, worker: _transport.WorkerSlot | None = None) -> str:
        if worker is not None:
            if self._host_env is not None:
                if worker.env == self._host_env:
                    return _transport.text_result(request, worker=worker, env=self._host_env)
                return _transport.text_result(request, env=self._host_env)
            return _transport.text_result(request, worker=worker)
        result = (
            _transport.text_result(request, env=self._host_env)
            if self._host_env is not None
            else _transport.text_result(request)
        )
        if request.get("action") not in ("icebergInspect", "icebergPin", "icebergCacheControl"):
            self._invalidate_worker_table(request)
        return result

    def _call_receipt(self, request: dict[str, Any], operation: str, context: str | None = None) -> CommitReceipt:
        receipt = (
            _receipt(request, operation, context, env=self._host_env)
            if self._host_env is not None
            else (_receipt(request, operation) if context is None else _receipt(request, operation, context))
        )
        self._invalidate_worker_table(request)
        return receipt

    def _inspection_request(self, identifier: TableIdentifier, action: str, **selection: object) -> dict[str, object]:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        return {
            "version": 3,
            "action": action,
            "queryId": str(uuid4()),
            "options": {},
            **self._read_settings(),
            "identifier": parts,
            **selection,
        }

    def _inspect(self, identifier: TableIdentifier, view: str, **selection: object) -> object:
        request = self._inspection_request(identifier, "icebergInspect", view=view, **selection)
        return json.loads(self._text(request, worker=self._worker), object_hook=_immutable_lists)

    def list_tables(self, namespace: str) -> tuple[str, ...]:
        """List table names in a namespace, excluding views."""
        return tuple(cast(list[str], self._inspect(namespace, "tables")))

    def table_exists(self, identifier: TableIdentifier) -> bool:
        """Check the current catalog pointer without scanning any table files."""
        return cast(bool, self._inspect(identifier, "exists"))

    def inspect(self, identifier: TableIdentifier) -> TableInspection:
        """Return the main history and named references without opening any manifests."""
        result = cast(dict[str, Any], self._inspect(identifier, "table"))
        result["history"] = tuple(SnapshotLogEntry(**row) for row in result["history"])
        result["refs"] = {key: SnapshotRef(**row) for key, row in result["refs"].items()}
        return cast(TableInspection, result)

    def describe(self, identifier: TableIdentifier) -> dict[str, Any]:
        """Return schema, partition spec, location and table properties for DESCRIBE TABLE."""
        return cast(dict[str, Any], self._inspect(identifier, "describe"))

    def retention_inventory(self, identifier: TableIdentifier) -> RetentionInventory:
        """Count distinct local data and delete files at a single revision, including retained history.

        Files shared by several snapshots count once, first under the current head, then other
        named heads, then history. Counts use manifest lengths and never authorize deletion.
        """
        if self._remote_json is not None:
            raise NotImplementedError("Retention inspection requires a local Iceberg catalog")
        return cast(RetentionInventory, self._inspect(identifier, "retention"))

    def creation_inventory(self, identifier: TableIdentifier) -> CreationInventory:
        """Inspect the local pointer and pending creators by name, including before publication."""
        if self._remote_json is not None:
            raise NotImplementedError("Creation inventory requires a local Iceberg catalog")
        return decode_creation(self._inspect(identifier, "creationInventory"))

    def creation_staging_inventory(self, identifier: TableIdentifier, commit_id: CommitId) -> CreationStagingInventory:
        """Observe registered data for one local creation operation, even before the table exists."""
        if self._remote_json is not None or self.logical_prefix is not None:
            raise NotImplementedError("Creation staging inventory requires native local file locations")
        operation = UUID(str(commit_id))
        if not operation.int:
            raise ValueError("Expected a nonempty operation ID")
        result = self._inspect(identifier, "creationStagingInventory", operationId=str(operation))
        return decode_creation_staging(result, operation)

    def write_staging_inventory(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> WriteStagingInventory:
        """Observe one operation’s registered output on a local table, without authorizing retry or cleanup."""
        if self._remote_json is not None or self.logical_prefix is not None:
            raise NotImplementedError("Write staging inventory requires native local file locations")
        operation = UUID(str(commit_id))
        table = UUID(str(expected_table_uuid))
        if not operation.int or not table.int:
            raise ValueError("Expected a nonempty operation ID and table UUID")
        result = self._inspect(
            identifier, "writeStagingInventory", operationId=str(operation), expectedTableUuid=str(table)
        )
        return decode_write_staging(result, operation, table)

    def metadata_inventory(
        self,
        identifier: TableIdentifier,
        *,
        pinned_snapshot_ids: Iterable[int] = (),
        expected_metadata_sha256: str | None = None,
    ) -> MetadataInventory:
        """Trace local manifest lists and manifests through the current metadata and its direct log.

        Current and named heads take precedence over explicit and registered pins, then history and
        previous-only snapshots. Statistics group by metadata revision. Unregistered readers are
        invisible. Retry after concurrent catalog changes. Counts never authorize deletion.
        """
        if self._remote_json is not None:
            raise NotImplementedError("Metadata inventory requires a local Iceberg catalog")
        pins: list[int] = []
        for snapshot_id in pinned_snapshot_ids:
            if type(snapshot_id) is not int or not 0 < snapshot_id < 2**63:
                raise ValueError("A positive 64-bit Iceberg snapshot ID is required")
            if len(pins) == 1000:
                raise ValueError("Metadata inventory accepts at most 1000 snapshot pins")
            pins.append(snapshot_id)
        if len(set(pins)) != len(pins):
            raise ValueError("Iceberg snapshot pins must be distinct")
        result = self._inspect(
            identifier,
            "metadataInventory",
            pinnedSnapshotIds=pins,
            expectedMetadataSha256=expected_metadata_sha256,
        )
        activity = result.get("activity") if isinstance(result, dict) else None
        if (
            not isinstance(activity, dict)
            or set(activity) != CatalogActivity.__required_keys__
            or any(type(value) is not int or value < 0 for value in activity.values())
            or not 0 <= activity["registered_snapshots"] <= activity["registered_readers"] <= 1000
            or activity["registered_revisions"] > activity["registered_readers"]
        ):
            raise ValueError("Missing or invalid Iceberg catalog activity")
        return cast(MetadataInventory, result)

    def register_reader(self, identifier: TableIdentifier, reader: ReaderRegistration) -> None:
        """Register before use. Requires a local write grant. Retry lost replies with the same identity."""
        self._reader_command(identifier, reader, release=False)

    def release_reader(self, identifier: TableIdentifier, reader: ReaderRegistration) -> None:
        """Retire a registration after the last read. Repeated release is safe."""
        self._reader_command(identifier, reader, release=True)

    def _reader_command(self, identifier: TableIdentifier, reader: ReaderRegistration, *, release: bool) -> None:
        if self._remote_json is not None or self.logical_prefix is not None:
            raise NotImplementedError("Reader registration requires a local catalog with native file locations")
        if not isinstance(reader, ReaderRegistration):
            raise TypeError("Expected a ReaderRegistration")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        identity = {
            "readerId": str(reader.reader_id),
            "snapshotId": reader.snapshot_id,
            "metadataSha256": reader.metadata_sha256.lower(),
        }
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergReleaseReader" if release else "icebergRegisterReader",
            "options": {},
            "identifier": parts,
            "reader": identity,
            **self._write_settings(".".join(parts[:-1])),
        }
        response = json.loads(self._text(request))
        if (
            response != {"reader": identity, "released": release}
            or response["released"] is not release
            or type(response["reader"]["snapshotId"]) is not int
        ):
            raise ValueError("Invalid Iceberg reader acknowledgement")

    def snapshot_proof(self, identifier: TableIdentifier, *, snapshot_id: int) -> dict[str, Any]:
        """Hash the immutable manifest list and return its counts without disclosing storage paths."""
        _validate_selection(snapshot_id, None, None)
        return cast(dict[str, Any], self._inspect(identifier, "proof", snapshotId=snapshot_id))

    def file_pages(
        self,
        identifier: TableIdentifier,
        *,
        snapshot_id: int | None = None,
        page_size: int = 1024,
        max_page_bytes: int = 1 << 20,
    ) -> IcebergFilePages:
        """Open one snapshot-pinned, bounded stream of authorized data and delete file descriptors."""
        _validate_selection(snapshot_id, None, None)
        request = self._inspection_request(
            identifier, "icebergFilePages", snapshotId=snapshot_id, pageSize=page_size, maxPageBytes=max_page_bytes
        )
        return (
            IcebergFilePages(request, env=self._host_env) if self._host_env is not None else IcebergFilePages(request)
        )

    def files(self, identifier: TableIdentifier, *, snapshot_id: int | None = None) -> tuple[IcebergFileInfo, ...]:
        """Collect the inventory in Python. Use file_pages to bound client memory for large tables."""
        with self.file_pages(identifier, snapshot_id=snapshot_id) as pages:
            return tuple(file for page in pages for file in page)

    def snapshots(self, identifier: TableIdentifier) -> tuple[SnapshotInfo, ...]:
        """Return retained snapshots including branch-only commits in timestamp and ID order."""
        return tuple(cast(list[SnapshotInfo], self._inspect(identifier, "snapshots")))

    def inspect_snapshot(
        self,
        identifier: TableIdentifier,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        as_of_ms: int | None = None,
    ) -> SnapshotInspection:
        """Resolve an exact schema and lineage using the same selector rules as a native scan."""
        _validate_selection(snapshot_id, ref, as_of_ms)
        return cast(
            SnapshotInspection,
            self._inspect(identifier, "snapshot", snapshotId=snapshot_id, reference=ref, asOfTimestampMs=as_of_ms),
        )

    def _write_settings(self, namespace: str) -> dict[str, object]:
        if "*" not in self.write_namespaces and namespace not in self.write_namespaces:
            raise PermissionError(f"Iceberg namespace {namespace!r} is read-only")
        if self._remote_json is not None:
            return {**self._read_settings(), "writeNamespaces": [namespace]}
        return {"root": str(self.root), "catalog": self.name, "writeNamespaces": [namespace]}

    def create_namespace(
        self,
        namespace: str | Iterable[str],
        *,
        if_not_exists: bool = False,
        location: str | None = None,
        description: str | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> None:
        """Create a namespace in an explicitly writable local or remote catalog."""
        if self._remote_json is not None:
            parts = tuple(namespace.split(".")) if isinstance(namespace, str) else tuple(namespace)
            try:
                self._remote_catalog_command(
                    "createNamespace",
                    parts,
                    write=True,
                    write_namespace=".".join(parts),
                    location=location,
                    description=description,
                    properties=dict(properties) if properties is not None else None,
                )
            except IcebergConflict:
                if not if_not_exists:
                    raise
            return
        if not isinstance(namespace, str):
            raise TypeError("Local create_namespace expects a namespace string")
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergNamespace",
            "options": {},
            "namespace": namespace,
            "ifNotExists": if_not_exists,
            **self._write_settings(namespace),
        }
        try:
            self._text(request)
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def create_table(
        self,
        identifier: TableIdentifier,
        *,
        schema: pa.Schema,
        commit_id: CommitId | None = None,
        format_version: int = 2,
        initial_partition: tuple[dict[str, str], ...] | None = None,
        table_properties: Mapping[str, str] | None = None,
        location: str | None = None,
    ) -> WriteReceipt:
        """Create an empty table (format_version 2 or 3) without fabricating a first data snapshot."""
        import pyarrow as pa

        from ..session import Session

        if format_version not in (2, 3):
            raise ValueError("format_version must be 2 or 3")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        needs_direct_create = location is not None or any(
            pa.types.is_nested(field.type) or bool(field.metadata) for field in schema
        )
        if needs_direct_create:
            env_map = self._host_env if self._host_env is not None else environ
            if self._remote_json is not None and _env_get("REPARK_ICEBERG_REMOTE_CATALOG_WRITE", env_map) != "1":
                raise PermissionError("Remote writes require a pre-existing table")
            operation = str(uuid4() if commit_id is None else UUID(str(commit_id)))
            request: dict[str, Any] = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "icebergCreateEmpty",
                "options": {},
                "identifier": parts,
                "operationId": operation,
                "formatVersion": format_version,
                "inputSchema": b64encode(schema.serialize()).decode("ascii"),
                **self._write_settings(".".join(parts[:-1])),
            }
            if initial_partition is not None:
                request["initialPartition"] = list(initial_partition)
            if table_properties:
                request["tableProperties"] = dict(table_properties)
            if location is not None:
                request["location"] = location
            return cast(WriteReceipt, self._call_receipt(request, operation))
        with Session() as session:
            empty = session.createDataFrame(pa.Table.from_batches([], schema=schema))
            return self._write(
                empty,
                parts,
                mode="createEmpty",
                commit_id=uuid4() if commit_id is None else commit_id,
                initial_partition=initial_partition,
                format_version=format_version,
                table_properties=table_properties,
            )

    def replace_table(
        self,
        identifier: TableIdentifier,
        *,
        schema: pa.Schema | None = None,
        frame: DataFrame | None = None,
        commit_id: CommitId | None = None,
        format_version: int | None = None,
        initial_partition: tuple[dict[str, str], ...] | None = None,
        table_properties: Mapping[str, str] | None = None,
        expected_table_uuid: CommitId | None = None,
        expected_snapshot_id: int | None = None,
        max_stage_bytes: int = 1 << 30,
        options: Mapping[str, Any] | None = None,
    ) -> WriteReceipt:
        """Atomically replace an existing table's schema, partition spec, properties and data in one commit."""
        if (schema is None) == (frame is None):
            raise ValueError("Supply exactly one of schema (empty replace) or frame (CTAS replace)")
        if format_version is not None and format_version not in (2, 3):
            raise ValueError("format_version must be 2 or 3")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        env_map = self._host_env if self._host_env is not None else environ
        if self._remote_json is not None and _env_get("REPARK_ICEBERG_REMOTE_CATALOG_WRITE", env_map) != "1":
            raise PermissionError("Remote table replacement requires REPARK_ICEBERG_REMOTE_CATALOG_WRITE=1")
        operation = str(uuid4() if commit_id is None else UUID(str(commit_id)))
        settings = self._write_settings(".".join(parts[:-1]))
        if frame is not None:
            with frame._session._lock:
                request = frame._session._request("icebergReplaceTable", frame._plan)
                request.update(settings)
                request.update(
                    identifier=parts,
                    operationId=operation,
                    maxStageBytes=max_stage_bytes,
                )
                if format_version is not None:
                    request["formatVersion"] = format_version
                if initial_partition is not None:
                    request["initialPartition"] = list(initial_partition)
                if table_properties:
                    request["tableProperties"] = dict(table_properties)
                if expected_table_uuid is not None:
                    request["expectedTableUuid"] = str(UUID(str(expected_table_uuid)))
                if expected_snapshot_id is not None:
                    request["expectedSnapshotId"] = expected_snapshot_id
                return cast(WriteReceipt, self._call_receipt(request, operation))
        assert schema is not None
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergReplaceTable",
            "options": dict(options) if options else {},
            "identifier": parts,
            "operationId": operation,
            "inputSchema": b64encode(schema.serialize()).decode("ascii"),
            "maxStageBytes": max_stage_bytes,
            **settings,
        }
        if format_version is not None:
            request["formatVersion"] = format_version
        if initial_partition is not None:
            request["initialPartition"] = list(initial_partition)
        if table_properties:
            request["tableProperties"] = dict(table_properties)
        if expected_table_uuid is not None:
            request["expectedTableUuid"] = str(UUID(str(expected_table_uuid)))
        if expected_snapshot_id is not None:
            request["expectedSnapshotId"] = expected_snapshot_id
        return cast(WriteReceipt, self._call_receipt(request, operation))

    def upgrade_format_version(
        self,
        identifier: TableIdentifier,
        *,
        target_format_version: int = 3,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> FormatUpgradeReceipt:
        """Upgrade an Iceberg v2 table in place to format version 3."""
        if target_format_version != 3:
            raise ValueError("Only upgrades to Iceberg format version 3 are supported")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        expected_uuid = _require_commit_id(expected_table_uuid) if expected_table_uuid is not None else None
        if self._remote_json is not None:
            res = cast(
                dict[str, Any],
                self._remote_catalog_command(
                    "upgradeFormatVersion",
                    parts,
                    write=True,
                    write_namespace=".".join(parts[:-1]),
                    expectedTableUuid=expected_uuid,
                ),
            )
            return FormatUpgradeReceipt(
                table_uuid=str(res["tableUuid"]),
                snapshot_id=None,
                commit_id=operation,
                format_version=int(res["formatVersion"]),
                status="unchanged" if res.get("unchanged") is True else "committed",
            )
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergFormatUpgrade",
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "targetFormatVersion": target_format_version,
            **self._write_settings(".".join(parts[:-1])),
        }
        if expected_uuid is not None:
            request["expectedTableUuid"] = expected_uuid
        return cast(FormatUpgradeReceipt, self._call_receipt(request, operation))

    def _ref_command(
        self,
        identifier: TableIdentifier,
        ref_action: str,
        *,
        commit_id: CommitId | None,
        expected_table_uuid: CommitId | None = None,
        **payload: object,
    ) -> RefReceipt:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergRef",
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "refAction": ref_action,
            **payload,
            **self._write_settings(".".join(parts[:-1])),
        }
        if expected_table_uuid is not None:
            request["expectedTableUuid"] = _require_commit_id(expected_table_uuid)
        return cast(RefReceipt, self._call_receipt(request, operation))

    def create_branch(
        self,
        identifier: TableIdentifier,
        name: str,
        snapshot_id: int,
        *,
        expected_table_uuid: CommitId | None = None,
        options: RefOptions | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        wire_opts = _ref_options_wire(options)
        return self._ref_command(
            identifier,
            "createBranch",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            snapshotId=snapshot_id,
            refOptions=wire_opts,
        )

    def replace_branch(
        self,
        identifier: TableIdentifier,
        name: str,
        snapshot_id: int,
        *,
        expected_table_uuid: CommitId | None = None,
        options: RefOptions | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        wire_opts = _ref_options_wire(options)
        return self._ref_command(
            identifier,
            "replaceBranch",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            snapshotId=snapshot_id,
            refOptions=wire_opts,
        )

    def drop_branch(
        self,
        identifier: TableIdentifier,
        name: str,
        *,
        if_exists: bool = False,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "dropBranch",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            ifExists=if_exists,
        )

    def create_tag(
        self,
        identifier: TableIdentifier,
        name: str,
        snapshot_id: int,
        *,
        max_ref_age_ms: int | None = None,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "createTag",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            snapshotId=snapshot_id,
            maxRefAgeMs=max_ref_age_ms,
        )

    def replace_tag(
        self,
        identifier: TableIdentifier,
        name: str,
        snapshot_id: int,
        *,
        max_ref_age_ms: int | None = None,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "replaceTag",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            snapshotId=snapshot_id,
            maxRefAgeMs=max_ref_age_ms,
        )

    def drop_tag(
        self,
        identifier: TableIdentifier,
        name: str,
        *,
        if_exists: bool = False,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "dropTag",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            name=name,
            ifExists=if_exists,
        )

    def fast_forward(
        self,
        identifier: TableIdentifier,
        from_branch: str,
        to_branch: str,
        *,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "fastForward",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            fromBranch=from_branch,
            toBranch=to_branch,
        )

    def rollback_to_snapshot(
        self,
        identifier: TableIdentifier,
        snapshot_id: int,
        *,
        branch: str = "main",
        require_ancestor: bool = True,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "rollbackToSnapshot",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            snapshotId=snapshot_id,
            branch=branch,
            requireAncestor=require_ancestor,
        )

    def rollback_to_timestamp(
        self,
        identifier: TableIdentifier,
        timestamp_ms: int,
        *,
        branch: str = "main",
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        return self._ref_command(
            identifier,
            "rollbackToTimestamp",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            timestampMs=timestamp_ms,
            branch=branch,
        )

    def cherry_pick(
        self,
        identifier: TableIdentifier,
        snapshot_id: int,
        *,
        expected_table_uuid: CommitId | None = None,
        commit_id: CommitId | None = None,
    ) -> RefReceipt:
        """Fast-forward cherry-pick an append-only staged snapshot onto main."""
        return self._ref_command(
            identifier,
            "cherryPick",
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            snapshotId=snapshot_id,
        )

    def delete_where(
        self,
        identifier: TableIdentifier,
        predicate: Column | str,
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None = None,
        commit_id: CommitId | None = None,
        target_alias: str | None = None,
        branch: str | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> WriteReceipt:
        """Merge-on-read predicate DELETE emitting v3 Puffin DVs or v2 Parquet position deletes."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        if isinstance(predicate, str):
            wire_predicate: object = predicate
        elif hasattr(predicate, "_expr"):
            wire_predicate = predicate._expr
        else:
            raise TypeError("Expected a Column expression or SQL predicate string")
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergDelete",
            "options": dict(options) if options else {},
            "identifier": parts,
            "operationId": operation,
            "deleteKind": "predicate",
            "expectedTableUuid": _require_commit_id(expected_table_uuid),
            "expectedSnapshotId": expected_snapshot_id,
            "predicate": wire_predicate,
            **self._write_settings(".".join(parts[:-1])),
        }
        if target_alias is not None:
            request["targetAlias"] = target_alias
        if branch is not None:
            request["branch"] = branch
        return cast(WriteReceipt, self._call_receipt(request, operation))

    def delete_positions(
        self,
        identifier: TableIdentifier,
        positions: Iterable[tuple[str, int]],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None = None,
        use_deletion_vectors: bool | None = None,
        commit_id: CommitId | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> WriteReceipt:
        """Commit v2 Parquet position deletes or v3 Puffin deletion vectors."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        if use_deletion_vectors is None:
            fmt_ver = int(self.inspect(parts)["format_version"])
            delete_kind = "deletionVector" if fmt_ver >= 3 else "position"
        else:
            delete_kind = "deletionVector" if use_deletion_vectors else "position"
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergDelete",
            "options": dict(options) if options else {},
            "identifier": parts,
            "operationId": operation,
            "deleteKind": delete_kind,
            "expectedTableUuid": _require_commit_id(expected_table_uuid),
            "expectedSnapshotId": expected_snapshot_id,
            "positions": [{"filePath": fp, "pos": pos} for fp, pos in positions],
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(WriteReceipt, self._call_receipt(request, operation))

    def delete_equality(
        self,
        identifier: TableIdentifier,
        keys: DataFrame,
        equality_field_ids: Iterable[int],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None = None,
        commit_id: CommitId | None = None,
    ) -> WriteReceipt:
        """Commit a v2 Parquet equality delete file for the provided key rows."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        ids = [int(fid) for fid in equality_field_ids]
        if not ids:
            raise ValueError("equality_field_ids must be nonempty")
        with keys._session._lock:
            request = keys._session._request("icebergDelete", keys._plan)
            request.update(self._write_settings(".".join(parts[:-1])))
            request.update(
                identifier=parts,
                operationId=operation,
                deleteKind="equality",
                expectedTableUuid=_require_commit_id(expected_table_uuid),
                expectedSnapshotId=expected_snapshot_id,
                equalityFieldIds=ids,
            )
            return cast(WriteReceipt, self._call_receipt(request, operation))

    def metadata_table(
        self,
        identifier: TableIdentifier,
        table_name: str,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
    ) -> pa.Table:
        """Read any Iceberg metadata table (snapshots, history, refs, files, manifests, entries, partitions, metadata_log_entries)."""
        import pyarrow as pa

        _validate_selection(snapshot_id, ref, None)
        request = self._inspection_request(
            identifier,
            "icebergMetadataTable",
            metadataTable=table_name,
            snapshotId=snapshot_id,
            reference=ref,
        )
        with (
            _transport.BatchStream(request, env=self._host_env)
            if self._host_env is not None
            else _transport.BatchStream(request)
        ) as stream:
            return pa.Table.from_batches(stream, schema=stream.schema)

    def plan_expiration(
        self,
        identifier: TableIdentifier,
        *,
        older_than_ms: int,
        retain_last: int = 1,
        pinned_snapshot_ids: Iterable[int] | None = None,
        now_ms: int | None = None,
    ) -> ExpirationInventory:
        """Read-only snapshot expiration dry-run honoring refs, retention rules, and active reader pins."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergMaintenance",
            "options": {},
            **self._read_settings(),
            "identifier": parts,
            "maintenanceKind": "expiration",
            "olderThanMs": older_than_ms,
            "retainLast": retain_last,
        }
        if pinned_snapshot_ids is not None:
            request["pinnedSnapshotIds"] = [int(s) for s in pinned_snapshot_ids]
        if now_ms is not None:
            request["nowMs"] = int(now_ms)
        return cast(
            ExpirationInventory,
            json.loads(self._text(request), object_hook=_immutable_lists),
        )

    def expire_snapshots(
        self,
        identifier: TableIdentifier,
        *,
        older_than_ms: int,
        retain_last: int = 1,
        pinned_snapshot_ids: Iterable[int] | None = None,
        now_ms: int | None = None,
        dry_run: bool = True,
        apply: bool | None = None,
        commit_id: CommitId | None = None,
        control_endpoint: str | None = None,
    ) -> dict[str, Any]:
        """Expire old snapshots (dry_run=True by default; pass dry_run=False or apply=True to execute)."""
        if apply is not None:
            if type(apply) is not bool:
                raise TypeError("apply must be a boolean")
            do_apply = apply
        else:
            if type(dry_run) is not bool:
                raise TypeError("dry_run must be a boolean")
            do_apply = not dry_run
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        settings = self._write_settings(".".join(parts[:-1])) if do_apply else self._read_settings()
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergMaintenance",
            "options": {},
            **settings,
            "identifier": parts,
            "maintenanceKind": "expiration",
            "olderThanMs": older_than_ms,
            "retainLast": retain_last,
            "apply": do_apply,
        }
        if pinned_snapshot_ids is not None:
            request["pinnedSnapshotIds"] = [int(s) for s in pinned_snapshot_ids]
        if now_ms is not None:
            request["nowMs"] = int(now_ms)
        if commit_id is not None:
            request["operationId"] = _require_commit_id(commit_id)
        if control_endpoint is not None:
            request["controlEndpoint"] = control_endpoint
        try:
            return cast(dict[str, Any], json.loads(self._text(request), object_hook=_immutable_lists))
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def plan_orphans(
        self,
        identifier: TableIdentifier,
        *,
        older_than_ms: int,
        max_scanned_files: int = 500_000,
    ) -> OrphanInventory:
        """Read-only orphan file dry-run inventory. Never deletes files or mutates catalog state."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergMaintenance",
            "options": {},
            **self._read_settings(),
            "identifier": parts,
            "maintenanceKind": "orphans",
            "olderThanMs": older_than_ms,
            "maxScannedFiles": max_scanned_files,
        }
        return cast(
            OrphanInventory,
            json.loads(self._text(request), object_hook=_immutable_lists),
        )

    def remove_orphan_files(
        self,
        identifier: TableIdentifier,
        *,
        older_than_ms: int,
        max_scanned_files: int = 500_000,
        dry_run: bool = True,
        apply: bool | None = None,
        control_endpoint: str | None = None,
    ) -> dict[str, Any]:
        """Remove unreferenced orphan files (dry_run=True by default; pass dry_run=False or apply=True to execute)."""
        if apply is not None:
            if type(apply) is not bool:
                raise TypeError("apply must be a boolean")
            do_apply = apply
        else:
            if type(dry_run) is not bool:
                raise TypeError("dry_run must be a boolean")
            do_apply = not dry_run
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        settings = self._write_settings(".".join(parts[:-1])) if do_apply else self._read_settings()
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergMaintenance",
            "options": {},
            **settings,
            "identifier": parts,
            "maintenanceKind": "orphans",
            "olderThanMs": older_than_ms,
            "maxScannedFiles": max_scanned_files,
            "apply": do_apply,
        }
        if control_endpoint is not None:
            request["controlEndpoint"] = control_endpoint
        try:
            return cast(dict[str, Any], json.loads(self._text(request), object_hook=_immutable_lists))
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def list_namespaces(self, parent: TableIdentifier | None = None) -> tuple[tuple[str, ...], ...]:
        """List namespaces in a local SQLite or remote REST, AWS Glue, or AWS S3 Tables catalog."""
        parent_parts: tuple[str, ...] = (
            () if parent is None else tuple(parent.split(".")) if isinstance(parent, str) else tuple(parent)
        )
        raw = cast(list[tuple[str, ...]], self._inspect(parent_parts, "namespaces"))
        return tuple(tuple(item) for item in raw)

    def _remote_catalog_command(
        self,
        catalog_action: str,
        identifier: TableIdentifier = (),
        *,
        write: bool = False,
        write_namespace: str | None = None,
        extra_write_namespaces: Iterable[str] = (),
        **extra: object,
    ) -> object:
        if self._remote_json is None:
            raise NotImplementedError(f"{catalog_action} requires a remote REST, Glue, or S3 Tables catalog")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        if write:
            if write_namespace is not None:
                settings = self._write_settings(write_namespace)
                grants = [write_namespace]
                for ns in extra_write_namespaces:
                    self._write_settings(ns)
                    if ns not in grants:
                        grants.append(ns)
                settings["writeNamespaces"] = grants
            else:
                if not self.write_namespaces:
                    raise PermissionError("Remote Iceberg catalog is read-only")
                settings = {**self._read_settings(), "writeNamespaces": sorted(self.write_namespaces)}
        else:
            settings = self._read_settings()
        request: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergRemoteCatalog",
            "options": {},
            **settings,
            "identifier": parts,
            "catalogAction": catalog_action,
            **extra,
        }
        try:
            return json.loads(self._text(request))
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def drop_namespace(self, namespace: TableIdentifier) -> None:
        parts = tuple(namespace.split(".")) if isinstance(namespace, str) else tuple(namespace)
        if self._remote_json is not None:
            self._remote_catalog_command("dropNamespace", parts, write=True, write_namespace=".".join(parts))
            return
        ns_text = ".".join(parts)
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergDropNamespace",
            "options": {},
            "namespace": ns_text,
            **self._write_settings(ns_text),
        }
        try:
            self._text(request)
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def namespace_exists(self, namespace: TableIdentifier) -> bool:
        parts = tuple(namespace.split(".")) if isinstance(namespace, str) else tuple(namespace)
        if self._remote_json is not None:
            return bool(self._remote_catalog_command("namespaceExists", parts))
        return bool(self._inspect(parts, "namespaceExists"))

    def drop_table(self, identifier: TableIdentifier, *, purge: bool = False) -> None:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        if self._remote_json is not None:
            self._remote_catalog_command(
                "dropTable", parts, write=True, write_namespace=".".join(parts[:-1]), purge=purge
            )
            return
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergDropTable",
            "options": {},
            "identifier": parts,
            "purge": bool(purge),
            **self._write_settings(".".join(parts[:-1])),
        }
        self._text(request)

    def rename_table(self, source: TableIdentifier, destination: TableIdentifier) -> None:
        src = tuple(source.split(".")) if isinstance(source, str) else tuple(source)
        dest = tuple(destination.split(".")) if isinstance(destination, str) else tuple(destination)
        if self._remote_json is not None:
            self._remote_catalog_command(
                "renameTable",
                src,
                write=True,
                write_namespace=".".join(src[:-1]),
                extra_write_namespaces=(".".join(dest[:-1]),),
                destination=dest,
            )
            return
        src_ns = ".".join(src[:-1])
        dest_ns = ".".join(dest[:-1])
        settings = self._write_settings(src_ns)
        self._write_settings(dest_ns)
        grants = [src_ns] if src_ns == dest_ns else [src_ns, dest_ns]
        settings["writeNamespaces"] = grants
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergRenameTable",
            "options": {},
            "identifier": src,
            "destination": dest,
            **settings,
        }
        try:
            self._text(request)
        except _transport.QueryError as error:
            if error.code == "iceberg_conflict":
                raise IcebergConflict(str(error)) from error
            raise

    def create_remote_table(
        self,
        identifier: TableIdentifier,
        schema: Mapping[str, object],
        *,
        format_version: int = 2,
        location: str | None = None,
        properties: Mapping[str, str] | None = None,
        stage_create: bool = False,
    ) -> dict[str, Any]:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        return cast(
            dict[str, Any],
            self._remote_catalog_command(
                "createTable",
                parts,
                write=True,
                write_namespace=".".join(parts[:-1]),
                schema=dict(schema),
                formatVersion=format_version,
                location=location,
                properties=dict(properties) if properties is not None else None,
                stageCreate=stage_create,
            ),
        )

    def s3_tables_list_buckets(
        self, *, prefix: str | None = None, control_endpoint: str | None = None
    ) -> list[dict[str, Any]]:
        return cast(
            list[dict[str, Any]],
            self._remote_catalog_command("s3TablesListBuckets", prefix=prefix, controlEndpoint=control_endpoint),
        )

    def s3_tables_get_bucket(
        self, *, table_bucket_arn: str | None = None, control_endpoint: str | None = None
    ) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            self._remote_catalog_command(
                "s3TablesGetBucket", tableBucketArn=table_bucket_arn, controlEndpoint=control_endpoint
            ),
        )

    def s3_tables_create_bucket(self, name: str, *, control_endpoint: str | None = None) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            self._remote_catalog_command(
                "s3TablesCreateBucket", write=True, name=name, controlEndpoint=control_endpoint
            ),
        )

    def s3_tables_delete_bucket(
        self, *, table_bucket_arn: str | None = None, control_endpoint: str | None = None
    ) -> None:
        self._remote_catalog_command(
            "s3TablesDeleteBucket", write=True, tableBucketArn=table_bucket_arn, controlEndpoint=control_endpoint
        )

    def s3_tables_list_namespaces(
        self, *, prefix: str | None = None, control_endpoint: str | None = None
    ) -> list[dict[str, Any]]:
        return cast(
            list[dict[str, Any]],
            self._remote_catalog_command("s3TablesListNamespaces", prefix=prefix, controlEndpoint=control_endpoint),
        )

    def s3_tables_create_namespace(
        self, namespace: str | Iterable[str], *, control_endpoint: str | None = None
    ) -> list[str]:
        parts = [namespace] if isinstance(namespace, str) else list(namespace)
        return cast(
            list[str],
            self._remote_catalog_command(
                "s3TablesCreateNamespace",
                write=True,
                write_namespace=".".join(parts),
                namespace=parts,
                controlEndpoint=control_endpoint,
            ),
        )

    def s3_tables_delete_namespace(self, namespace_name: str, *, control_endpoint: str | None = None) -> None:
        self._remote_catalog_command(
            "s3TablesDeleteNamespace",
            write=True,
            write_namespace=namespace_name,
            namespaceName=namespace_name,
            controlEndpoint=control_endpoint,
        )

    def s3_tables_list_tables(
        self,
        *,
        namespace_name: str | None = None,
        prefix: str | None = None,
        control_endpoint: str | None = None,
    ) -> list[dict[str, Any]]:
        return cast(
            list[dict[str, Any]],
            self._remote_catalog_command(
                "s3TablesListTables", namespaceName=namespace_name, prefix=prefix, controlEndpoint=control_endpoint
            ),
        )

    def s3_tables_delete_table(
        self,
        namespace_name: str,
        name: str,
        *,
        version_token: str | None = None,
        control_endpoint: str | None = None,
    ) -> None:
        self._remote_catalog_command(
            "s3TablesDeleteTable",
            write=True,
            write_namespace=namespace_name,
            namespaceName=namespace_name,
            name=name,
            versionToken=version_token,
            controlEndpoint=control_endpoint,
        )

    def s3_tables_maintenance_status(
        self, namespace_name: str, name: str, *, control_endpoint: str | None = None
    ) -> list[dict[str, Any]]:
        return cast(
            list[dict[str, Any]],
            self._remote_catalog_command(
                "s3TablesMaintenanceStatus",
                namespaceName=namespace_name,
                name=name,
                controlEndpoint=control_endpoint,
            ),
        )

    def evolve_partition(
        self,
        identifier: TableIdentifier,
        changes: Iterable[PartitionChange],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        expected_schema_id: int,
        expected_spec_id: int,
        commit_id: CommitId,
    ) -> PartitionReceipt:
        """Conditionally evolve the default partition spec without rewriting existing files."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        packet: list[dict[str, str]] = []
        for change in changes:
            fields: dict[str, str] = {}
            for key, value in change.items():
                if key not in {"op", "name", "source_column", "transform", "to"} or not isinstance(value, str):
                    raise ValueError("Expected named partition changes and Iceberg transform strings")
                fields["sourceColumn" if key == "source_column" else key] = value
            packet.append(fields)
        _validate_selection(expected_snapshot_id, None, None)
        if any(type(v) is not int or not 0 <= v < 2**31 for v in (expected_schema_id, expected_spec_id)):
            raise ValueError("Expected nonnegative 32-bit schema and partition spec IDs")
        request = {
            "version": 3,
            "action": "icebergPartition",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "changes": packet,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            "expectedSchemaId": expected_schema_id,
            "expectedSpecId": expected_spec_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(PartitionReceipt, self._call_receipt(request, operation))

    def evolve_sort_order(
        self,
        identifier: TableIdentifier,
        fields: Iterable[SortFieldSpec],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        expected_schema_id: int,
        commit_id: CommitId,
    ) -> SortOrderReceipt:
        """Conditionally evolve the default Iceberg sort order (v2 single-arg and v3 multi-arg)."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        packet: list[dict[str, object]] = []
        for spec in fields:
            wire: dict[str, object] = {}
            for key, value in spec.items():
                if key == "source_column" and isinstance(value, str):
                    wire["sourceColumn"] = value
                elif key == "transform" and isinstance(value, str):
                    wire["transform"] = value
                elif key == "direction" and isinstance(value, str):
                    wire["direction"] = value
                elif key == "null_order" and isinstance(value, str):
                    wire["nullOrder"] = value
                elif key == "source_columns" and isinstance(value, list) and all(isinstance(c, str) for c in value):
                    wire["sourceColumns"] = value
                else:
                    raise ValueError("Invalid Iceberg sort order field specification")
            if "sourceColumn" not in wire and "sourceColumns" not in wire:
                raise ValueError("Sort field requires source_column or source_columns")
            wire.setdefault("sourceColumn", "")
            packet.append(wire)
        _validate_selection(expected_snapshot_id, None, None)
        if type(expected_schema_id) is not int or not 0 <= expected_schema_id < 2**31:
            raise ValueError("Expected a nonnegative 32-bit schema ID")
        request = {
            "version": 3,
            "action": "icebergSortOrder",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "fields": packet,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            "expectedSchemaId": expected_schema_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(SortOrderReceipt, self._call_receipt(request, operation))

    def evolve_schema(
        self,
        identifier: TableIdentifier,
        changes: Iterable[SchemaChange],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        expected_schema_id: int,
        commit_id: CommitId,
    ) -> SchemaReceipt:
        """Commit one conditional, metadata-only schema revision.

        Use exact paths from the expected schema, including ``items.element.qty`` for
        array elements or ``lookup.value.label`` for map values. A rename's ``to``
        is a sibling name. A move's ``relative_to`` is a full sibling path.
        Additions are optional and accept primitive strings or ID-free Iceberg type
        dictionaries for complete struct/list/map subtrees. Nested fields, elements
        and values default to optional; map keys are required primitive types.
        ``make_optional`` relaxes an existing field, element or value's nullability.
        """
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        packet: list[dict[str, object]] = []
        for change in changes:
            fields: dict[str, object] = {}
            for key, value in change.items():
                if key == "type" and change.get("op") == "add" and isinstance(value, dict):
                    try:
                        fields[key] = json.dumps(value, ensure_ascii=False, allow_nan=False)
                    except (TypeError, ValueError, RecursionError) as error:
                        raise ValueError("Expected a JSON-compatible Iceberg addition type") from error
                    continue
                if key == "required" and change.get("op") == "add":
                    if type(value) is not bool:
                        raise ValueError("Expected a boolean 'required' flag on schema add change")
                    fields["required"] = value
                    continue
                if key in {"initial_default", "write_default"} and change.get("op") == "add":
                    try:
                        json.dumps(value, ensure_ascii=False, allow_nan=False)
                    except (TypeError, ValueError, RecursionError) as error:
                        raise ValueError(f"Expected a JSON-compatible Iceberg {key}") from error
                    fields["initialDefault" if key == "initial_default" else "writeDefault"] = value
                    continue
                if key not in {"op", "column", "type", "to", "relative_to"} or not isinstance(value, str):
                    raise ValueError("Expected named schema changes and Iceberg type strings or addition dictionaries")
                fields["relativeTo" if key == "relative_to" else key] = value
            packet.append(fields)
        _validate_selection(expected_snapshot_id, None, None)
        if type(expected_schema_id) is not int or not 0 <= expected_schema_id < 2**31:
            raise ValueError("Expected a nonnegative 32-bit schema ID")
        request = {
            "version": 3,
            "action": "icebergEvolve",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "changes": packet,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            "expectedSchemaId": expected_schema_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(SchemaReceipt, self._call_receipt(request, operation))

    def set_properties(
        self,
        identifier: TableIdentifier,
        properties: Mapping[str, str],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        commit_id: CommitId | None = None,
    ) -> WriteReceipt:
        """Conditionally set Iceberg table properties (including safe format-version=3 upgrades)."""
        if not properties or not all(isinstance(k, str) and isinstance(v, str) for k, v in properties.items()):
            raise ValueError("Provide a nonempty mapping of string table properties")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        _validate_selection(expected_snapshot_id, None, None)
        request = {
            "version": 3,
            "action": "icebergProperties",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "updates": dict(properties),
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(WriteReceipt, self._call_receipt(request, operation))

    def unset_properties(
        self,
        identifier: TableIdentifier,
        keys: Iterable[str],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        commit_id: CommitId | None = None,
    ) -> WriteReceipt:
        """Conditionally remove Iceberg table properties."""
        if isinstance(keys, str):
            raise TypeError("Provide a sequence of property keys")
        key_list = list(keys)
        if not key_list or not all(isinstance(k, str) and k for k in key_list):
            raise ValueError("Provide nonempty string property keys")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = _require_commit_id(commit_id)
        _validate_selection(expected_snapshot_id, None, None)
        request = {
            "version": 3,
            "action": "icebergProperties",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "removals": key_list,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(WriteReceipt, self._call_receipt(request, operation))

    def compact(
        self,
        identifier: TableIdentifier,
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        expected_schema_id: int,
        commit_id: CommitId,
        small_file_bytes: int,
        max_input_bytes: int = 128 << 20,
        max_rows: int = 1_000_000,
        max_decoded_bytes: int = 128 << 20,
        max_output_bytes: int = 128 << 20,
        max_input_files: int = 10_000,
        options: Mapping[str, Any] | None = None,
    ) -> CompactionReceipt:
        """Rewrite eligible small files in one bounded, conditional replace snapshot."""
        limits = {
            "smallFileBytes": small_file_bytes,
            "maxInputBytes": max_input_bytes,
            "maxRows": max_rows,
            "maxDecodedBytes": max_decoded_bytes,
            "maxOutputBytes": max_output_bytes,
            "maxInputFiles": max_input_files,
        }
        if any(type(n) is not int or not 0 < n < 2**63 for n in limits.values()) or max_input_files >= 2**31:
            raise ValueError("Expected positive compaction limits")
        _validate_selection(expected_snapshot_id, None, None)
        if type(expected_schema_id) is not int or not 0 <= expected_schema_id < 2**31:
            raise ValueError("Expected a nonnegative 32-bit schema ID")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        request = {
            "version": 3,
            "action": "icebergCompact",
            "queryId": str(uuid4()),
            "options": dict(options) if options else {},
            "identifier": parts,
            "operationId": operation,
            "limits": limits,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            "expectedSchemaId": expected_schema_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(CompactionReceipt, self._call_receipt(request, operation))

    def reconcile(self, identifier: TableIdentifier, commit_id: CommitId) -> CommitReceipt:
        """Look up durable commit evidence without repeating a write."""
        return self._reconcile(identifier, commit_id, None)

    def inspect_uploads(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> RestUploadInventory:
        """Observe retained REST upload attempts and S3 versions without deleting or publishing anything."""
        if self._remote_json is None:
            raise NotImplementedError("REST upload inspection requires a REST catalog")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = UUID(str(commit_id))
        table = UUID(str(expected_table_uuid))
        if not operation.int or not table.int:
            raise ValueError("Expected nonempty operation and table UUIDs")
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergInspectUploads",
            "options": {},
            "identifier": parts,
            "operationId": str(operation),
            "expectedTableUuid": str(table),
            **self._write_settings(".".join(parts[:-1])),
        }
        if self._host_env is not None:
            return _inspect_uploads(request, str(operation), str(table), env=self._host_env)
        return _inspect_uploads(request, str(operation), str(table))

    def lookup_merge(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> MergeLookupResult:
        """Observe a local reservation, fence or receipt without acquiring any of them."""
        request, operation, table_uuid = self._guarded_merge_request(
            "icebergLookupMerge", identifier, commit_id, expected_table_uuid
        )
        return _merge_lookup(request, operation, table_uuid)

    def reserve_merge(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> MergeReservationResult:
        """Reserve this local MERGE's identity before submitting the SQL statement."""
        request, operation, table_uuid = self._guarded_merge_request(
            "icebergReserveMerge", identifier, commit_id, expected_table_uuid
        )
        return _merge_reservation(request, operation, table_uuid)

    def fence_merge(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> MergeFenceResult:
        """Fence a reserved or registered local SQL MERGE or return its existing receipt after driver loss."""
        request, operation, table_uuid = self._guarded_merge_request(
            "icebergFenceMerge", identifier, commit_id, expected_table_uuid
        )
        return _merge_fence(request, operation, table_uuid)

    def inspect_merge_promotion(
        self, identifier: TableIdentifier, commit_id: CommitId, *, expected_table_uuid: str | UUID
    ) -> MergePromotionInventory:
        """Inspect a local SQL MERGE's promoted output against retained snapshots and references."""
        request, operation, table_uuid = self._guarded_merge_request(
            "icebergInspectMergePromotion", identifier, commit_id, expected_table_uuid
        )
        return decode_inventory(self._text(request), operation, table_uuid)

    def _guarded_merge_request(
        self, action: str, identifier: TableIdentifier, commit_id: CommitId, expected_table_uuid: str | UUID
    ) -> tuple[dict[str, Any], str, str]:
        if self._remote_json is not None or self.logical_prefix is not None:
            raise NotImplementedError("MERGE recovery requires a local catalog with native file locations")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        table_uuid = str(UUID(str(expected_table_uuid)))
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": action,
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "expectedTableUuid": table_uuid,
            **self._write_settings(".".join(parts[:-1])),
        }
        return request, operation, table_uuid

    def recover_merge_staging(
        self, identifier: TableIdentifier, commit_id: CommitId, *, apply: bool = False
    ) -> MergeStagingRecoveryResult:
        """Preview abandoned staging for one local MERGE. Pass apply=True to remove eligible attempts."""
        if self._remote_json is not None or self.logical_prefix is not None:
            raise NotImplementedError("MERGE staging recovery requires a local catalog with native file locations")
        if type(apply) is not bool:
            raise TypeError("apply must be a boolean")
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergRecoverMergeStaging",
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "apply": apply,
            **self._write_settings(".".join(parts[:-1])),
        }
        result = json.loads(self._text(request))
        if result["operationId"] != operation or result["applied"] is not apply:
            raise ValueError("Unexpected MERGE staging recovery response")
        return MergeStagingRecoveryResult(
            operation_id=operation,
            table_uuid=result["tableUuid"],
            applied=apply,
            examined_attempts=result["examinedAttempts"],
            eligible_attempts=result["eligibleAttempts"],
            eligible_files=result["eligibleFiles"],
            eligible_bytes=result["eligibleBytes"],
            deleted_attempts=result["deletedAttempts"],
            deleted_files=result["deletedFiles"],
            deleted_bytes=result["deletedBytes"],
            active_attempts=result["activeAttempts"],
            skipped_attempts=result["skippedAttempts"],
        )

    def _reconcile(
        self,
        identifier: TableIdentifier,
        commit_id: CommitId,
        context: str | None,
        *,
        expected_table_uuid: str | None = None,
        expected_snapshot_id: int | None = None,
    ) -> CommitReceipt:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        operation = str(UUID(str(commit_id)))
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergReconcile",
            "options": {},
            "identifier": parts,
            "operationId": operation,
            **self._write_settings(".".join(parts[:-1])),
        }
        if expected_table_uuid is not None:
            request.update(
                expectedTableUuid=expected_table_uuid,
                expectedReceiptKind="data",
                mode="append",
                expectedSnapshotId=expected_snapshot_id,
                requireExpectedSnapshot=True,
            )
        return self._call_receipt(request, operation, context)

    def _epoch_stage_rejected(
        self, identifier: tuple[str, ...], operation: str, attempt: str, table_uuid: str, context: str
    ) -> bool:
        """Only an exact native rejection can authorize staging another physical attempt."""
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergEpochRejection",
            "options": {},
            "identifier": identifier,
            "operationId": operation,
            "epochAttemptId": attempt,
            "expectedTableUuid": table_uuid,
            "contextSha256": context,
            **self._write_settings(".".join(identifier[:-1])),
        }
        try:
            result = json.loads(self._text(request))
        except (_transport.QueryError, OSError, ValueError, TypeError):
            # A legacy host or a lost response leaves the original outcome unknown.
            return False
        return (
            isinstance(result, dict)
            and result.get("rejected") is True
            and result.get("attemptId") == attempt
            and result.get("operationId") == operation
            and result.get("tableUuid") == table_uuid
            and result.get("contextSha256") == context
        )

    def _write_from_spark(
        self,
        frame: DataFrame,
        identifier: tuple[str, ...],
        *,
        mode: str,
        commit_id: CommitId,
        initial_partition: tuple[dict[str, str], ...] | None = None,
        format_version: int = 2,
        table_properties: Mapping[str, str] | None = None,
        branch: str | None = None,
        max_stage_bytes: int = 1 << 30,
    ) -> WriteReceipt:
        # WriterV2 takes its base at submission. The host always sends an exact CAS to REST.
        expected_uuid = None
        if self._remote_json is not None:
            self._write_settings(".".join(identifier[:-1]))
            if mode == "create":
                if (
                    _env_get(
                        "REPARK_ICEBERG_REMOTE_CATALOG_WRITE",
                        self._host_env if self._host_env is not None else environ,
                    )
                    != "1"
                ):
                    raise PermissionError("Remote writes require a pre-existing table")
            else:
                expected_uuid = self.inspect(identifier)["uuid"]
        return self._write(
            frame,
            identifier,
            mode=mode,
            commit_id=commit_id,
            expected_table_uuid=expected_uuid,
            initial_partition=initial_partition,
            format_version=format_version,
            table_properties=table_properties,
            branch=branch,
            max_stage_bytes=max_stage_bytes,
        )

    def _write(
        self,
        frame: DataFrame,
        identifier: tuple[str, ...],
        *,
        mode: str,
        commit_id: CommitId,
        expected_snapshot_id: int | None = None,
        expected_table_uuid: CommitId | None = None,
        require_expected_snapshot: bool = False,
        expected_schema_id: int | None = None,
        expected_spec_id: int | None = None,
        epoch: dict[str, object] | None = None,
        epoch_attempt_id: str | None = None,
        initial_partition: tuple[dict[str, str], ...] | None = None,
        max_stage_bytes: int = 1 << 30,
        format_version: int = 2,
        branch: str | None = None,
        table_properties: Mapping[str, str] | None = None,
    ) -> WriteReceipt:
        if mode not in ("create", "append", "overwrite", "overwritePartitions", "createEmpty"):
            raise ValueError("Expected create, append, overwrite or overwritePartitions")
        if format_version not in (2, 3):
            raise ValueError("format_version must be 2 or 3")
        for name, value in (("expected_schema_id", expected_schema_id), ("expected_spec_id", expected_spec_id)):
            if value is not None and (type(value) is not int or not 0 <= value < 2**31):
                raise ValueError(f"{name} must be a nonnegative 32-bit integer")
        if type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63:
            raise ValueError("max_stage_bytes must be a positive 64-bit integer")
        operation = str(UUID(str(commit_id)))
        settings = self._write_settings(".".join(identifier[:-1]))
        if self._remote_json is not None:
            if mode in {"create", "createEmpty"}:
                if (
                    _env_get(
                        "REPARK_ICEBERG_REMOTE_CATALOG_WRITE",
                        self._host_env if self._host_env is not None else environ,
                    )
                    != "1"
                ):
                    raise PermissionError("Remote writes require a pre-existing table")
            elif mode not in {"append", "overwrite", "overwritePartitions"}:
                raise PermissionError("Remote writes require a pre-existing table")
            elif expected_table_uuid is None:
                raise ValueError("Remote writes require expected_table_uuid")
        with frame._session._lock:
            # Older hosts ignore unknown fields. A distinct action prevents a guarded write
            # from silently degrading to a snapshot-only check under REPARK_CLI.
            checked = expected_schema_id is not None or expected_spec_id is not None
            request = frame._session._request("icebergWriteChecked" if checked else "icebergWrite", frame._plan)
            request.update(settings)
            request.update(
                identifier=identifier,
                operationId=operation,
                mode=mode,
                expectedSnapshotId=expected_snapshot_id,
                expectedTableUuid=str(UUID(str(expected_table_uuid))) if expected_table_uuid is not None else None,
                requireExpectedSnapshot=require_expected_snapshot,
                expectedSchemaId=expected_schema_id,
                expectedSpecId=expected_spec_id,
                epoch=epoch,
                initialPartition=initial_partition,
                maxStageBytes=max_stage_bytes,
                formatVersion=format_version,
                branch=branch,
            )
            if table_properties:
                request["tableProperties"] = dict(table_properties)
            context = str(epoch["contextSha256"]) if epoch is not None else None
            if epoch_attempt_id is not None:
                request["epochAttemptId"] = epoch_attempt_id
            return cast(WriteReceipt, self._call_receipt(request, operation, context))

    def _merge_write_settings(self, namespace: str) -> dict[str, object]:
        settings = self._write_settings(namespace)
        remote = settings.get("remote")
        if isinstance(remote, dict):
            storage = remote.get("storage")
            has_catalog = (
                bool(remote.get("uri") and remote.get("warehouse"))
                or bool(remote.get("glueCatalogId"))
                or bool(remote.get("s3TableBucketArn"))
            )
            if (
                not has_catalog
                or not isinstance(storage, dict)
                or storage.get("kind") != "s3"
                or storage.get("logicalPrefix") is not None
                or storage.get("storagePrefix") is not None
            ):
                raise NotImplementedError(
                    "Iceberg row mutations require a local target or a writable REST, Glue or S3 Tables target on native S3"
                )
        return settings

    def _row_mutation(
        self,
        frame: DataFrame,
        identifier: tuple[str, ...],
        *,
        mode: str,
        predicate: dict[str, Any] | str | None = None,
        update_clause: str | None = None,
        merge_clause: str | None = None,
        target_alias: str | None = None,
        source_alias: str | None = None,
        commit_id: CommitId,
        expected_snapshot_id: int | None = None,
        expected_table_uuid: CommitId | None = None,
        require_expected_snapshot: bool = False,
        expected_schema_id: int | None = None,
        expected_spec_id: int | None = None,
        max_stage_bytes: int = 1 << 30,
        rebind_target_snapshot: bool = False,
        branch: str | None = None,
    ) -> WriteReceipt:
        if mode not in ("overwriteWhere", "delete", "update", "sqlMerge"):
            raise ValueError("Expected overwriteWhere, delete, update or sqlMerge")
        if mode == "sqlMerge":
            if predicate is not None or update_clause is not None:
                raise ValueError("MERGE accepts a merge clause without a predicate or update clause")
            if not isinstance(merge_clause, str):
                raise TypeError("Expected a SQL MERGE clause")
            if not all(isinstance(alias, str) and alias for alias in (target_alias, source_alias)):
                raise TypeError("Expected nonempty SQL MERGE target and source aliases")
        elif merge_clause is not None or source_alias is not None:
            raise ValueError("A merge clause and source alias require sqlMerge mode")
        elif mode == "overwriteWhere" and target_alias is not None:
            raise ValueError("A target alias is not supported for overwriteWhere")
        elif mode == "update":
            if predicate is not None:
                raise ValueError("UPDATE accepts an update clause without a separate predicate")
            if not isinstance(update_clause, str):
                raise TypeError("Expected a SQL UPDATE clause")
        elif update_clause is not None:
            raise ValueError("An update clause requires UPDATE mode")
        elif not isinstance(predicate, (dict, str)):
            raise TypeError("Expected a native Column expression or SQL predicate")
        if type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63:
            raise ValueError("max_stage_bytes must be a positive 64-bit integer")
        for name, value in (("expected_schema_id", expected_schema_id), ("expected_spec_id", expected_spec_id)):
            if value is not None and (type(value) is not int or not 0 <= value < 2**31):
                raise ValueError(f"{name} must be a nonnegative 32-bit integer")
        operation = str(UUID(str(commit_id)))
        namespace = ".".join(identifier[:-1])
        settings = (
            self._merge_write_settings(namespace)
            if self._remote_json is not None or mode == "sqlMerge"
            else self._write_settings(namespace)
        )
        with frame._session._lock:
            if self._remote_json is not None and mode == "overwriteWhere" and expected_table_uuid is None:
                head = self.inspect(identifier)
                expected_table_uuid = head["uuid"]
                expected_snapshot_id = head["snapshot_id"]
                expected_schema_id = head["schema_id"]
                expected_spec_id = head["spec_id"]
                require_expected_snapshot = True
            # A distinct action keeps older hosts from silently applying an
            # unfiltered overwrite. DELETE/UPDATE inert plans are ignored by the host;
            # sqlMerge carries its actual source plan just like overwriteWhere.
            request = frame._session._request("icebergRowMutation", frame._plan)
            request.update(settings)
            request.update(
                identifier=identifier,
                operationId=operation,
                mode=mode,
                expectedSnapshotId=expected_snapshot_id,
                expectedTableUuid=str(UUID(str(expected_table_uuid))) if expected_table_uuid is not None else None,
                requireExpectedSnapshot=require_expected_snapshot,
                expectedSchemaId=expected_schema_id,
                expectedSpecId=expected_spec_id,
                maxStageBytes=max_stage_bytes,
            )
            if branch is not None:
                request["branch"] = branch
            if mode == "sqlMerge":
                request.update(mergeClause=merge_clause, targetAlias=target_alias, sourceAlias=source_alias)
                if self._remote_json is not None and rebind_target_snapshot:
                    request["mergeRebindTargetSnapshot"] = True
            elif mode == "update":
                request["updateClause"] = update_clause
                if target_alias is not None:
                    request["targetAlias"] = target_alias
            else:
                request["predicate"] = predicate
                if target_alias is not None:
                    request["targetAlias"] = target_alias
            return cast(WriteReceipt, self._call_receipt(request, operation))

    def _merge(
        self,
        frame: DataFrame,
        identifier: tuple[str, ...],
        *,
        keys: Iterable[str],
        expected_snapshot_id: int,
        commit_id: CommitId,
        expected_table_uuid: CommitId | None,
        delete_missing_in: Column | None,
        stamp_columns: Iterable[str],
        max_stage_bytes: int,
    ) -> MergeReceipt:
        if isinstance(keys, str) or isinstance(stamp_columns, str):
            raise TypeError("Provide sequences of key and stamp columns")
        if type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63:
            raise ValueError("Expected a positive 64-bit merge staging limit")
        _validate_selection(expected_snapshot_id, None, None)
        operation = str(UUID(str(commit_id)))
        settings = self._write_settings(".".join(identifier[:-1]))
        if self._remote_json is not None and expected_table_uuid is None:
            raise ValueError("REST merges require expected_table_uuid")
        with frame._session._lock:
            request = frame._session._request("icebergMerge", frame._plan)
            request.update(settings)
            request.update(
                identifier=identifier,
                operationId=operation,
                keys=tuple(keys),
                stampColumns=tuple(stamp_columns),
                expectedSnapshotId=expected_snapshot_id,
                expectedTableUuid=str(UUID(str(expected_table_uuid))) if expected_table_uuid is not None else None,
                deleteMissingIn=delete_missing_in._expr if delete_missing_in is not None else None,
                maxStageBytes=max_stage_bytes,
            )
            try:
                raw_receipt = (
                    _decode_receipt(request, operation, env=self._host_env)
                    if self._host_env is not None
                    else _decode_receipt(request, operation)
                )
                return cast(MergeReceipt, raw_receipt)
            except _transport.QueryError as error:
                if error.code == "invalid_query":
                    raise ValueError(str(error)) from error
                raise

    def _plan(
        self,
        session: Session,
        identifier: tuple[str, ...],
        *,
        snapshot_id: int | None,
        ref: str | None,
        as_of_ms: int | None,
        columns: Iterable[str] | None,
        predicate: Column | None,
    ) -> IcebergScanPlan:
        from ._scan import IcebergScanPlan

        _validate_selection(snapshot_id, ref, as_of_ms)
        if isinstance(columns, str):
            raise TypeError("Provide a sequence of column names")
        expression = predicate._expr if predicate is not None else None
        if expression is not None:
            _validate_membership(expression)
        from ._metadata import ScanTaskCache

        selection = dict(snapshotId=snapshot_id, reference=ref, asOfTimestampMs=as_of_ms)
        projection = tuple(columns) if columns is not None else None
        pin = None
        if self._remote_json is None:
            pin = self._pin(session, identifier, **selection)

        def load() -> list[IcebergScanPlan]:
            result = cast(
                dict[str, Any],
                self._inspect(
                    identifier,
                    "plan",
                    **selection,
                    pinnedRevision=pin,
                    predicate=expression,
                    options=session._options,
                ),
            )
            return [
                IcebergScanPlan(
                    result["tableUuid"],
                    result["snapshotId"],
                    result["schemaId"],
                    "native",
                    result["outputColumns"],
                    result["dataFiles"],
                    result["dataBytes"],
                    result["recordCount"],
                    result["deleteFiles"],
                    result["deleteBytes"],
                    result["partitionSpecIds"],
                )
            ]

        if pin is None:
            # Remote planning requires a fresh authorization decision on every request.
            plans, reused = load(), False
        else:
            if session._iceberg_scan_cache is None:
                session._iceberg_scan_cache = ScanTaskCache(int(session._options["maxMemoryBytes"]))
            cache = session._iceberg_scan_cache
            digest = sha256(
                json.dumps([pin, expression], sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            )
            plans, reused = cache.plan(("native-estimate", cache.identity(self), digest.digest()), load)
        estimate = plans[0]
        if projection is not None and (
            not projection
            or len(set(projection)) != len(projection)
            or not set(projection).issubset(estimate.output_columns)
        ):
            raise ValueError("Expected distinct Iceberg columns present in the selected schema")
        return replace(estimate, output_columns=projection or estimate.output_columns, planning_reused=reused)

    def _pin(self, session: Session, identifier: tuple[str, ...], **selection: object) -> dict[str, Any]:
        request = {
            "version": 3,
            "action": "icebergPin",
            "queryId": str(uuid4()),
            **self._read_settings(),
            "identifier": identifier,
            "options": session._options,
            **selection,
        }
        return cast(dict[str, Any], json.loads(self._text(request, worker=session._worker)))

    def _read(
        self,
        session: Session,
        identifier: tuple[str, ...],
        *,
        snapshot_id: int | None,
        ref: str | None,
        as_of_ms: int | None,
        columns: Iterable[str] | None,
        predicate: Column | None,
        reference_type: str | None = None,
        append_range: dict[str, object] | None = None,
        start_snapshot_id: int | None = None,
        end_snapshot_id: int | None = None,
        max_stage_bytes: int | None = None,
        metadata_table: str | None = None,
    ) -> DataFrame:
        if start_snapshot_id is not None or end_snapshot_id is not None:
            if start_snapshot_id is None:
                raise ValueError("end-snapshot-id requires start-snapshot-id")
            if any(v is not None for v in (snapshot_id, ref, as_of_ms, append_range)):
                raise ValueError("start-snapshot-id cannot be combined with snapshot_id, ref, or as_of_ms")
            head = self.inspect(identifier)
            resolved_end = end_snapshot_id if end_snapshot_id is not None else head["snapshot_id"]
            if resolved_end is None:
                raise ValueError("Cannot run incremental scan on an empty Iceberg table")
            append_range = {
                "tableUuid": head["uuid"],
                "start": start_snapshot_id,
                "end": resolved_end,
                "reference": "main",
            }
        _validate_selection(snapshot_id, ref, as_of_ms)
        if isinstance(columns, str):
            raise TypeError("Provide a sequence of column names")
        if columns is not None:
            columns = tuple(columns)
            if (
                not columns
                or not all(isinstance(c, str) and c and c != "*" for c in columns)
                or len(set(columns)) != len(columns)
            ):
                raise ValueError("Expected unique, nonempty Iceberg column names")
        pin = self._pin(
            session,
            identifier,
            snapshotId=snapshot_id,
            appendRange=append_range,
            reference=ref,
            referenceType=reference_type,
            asOfTimestampMs=as_of_ms,
        )
        source = self.root / "warehouse" if self._remote_json is None else Path(session._temp.name)
        metadata: dict[str, Any] = {"pin": pin, "logicalPrefix": self.logical_prefix}
        if self._remote_json is not None:
            remote = json.loads(self._remote_json)
            storage = remote["storage"]
            if max_stage_bytes is not None and storage["kind"] == "s3":
                storage["maxScratchBytes"] = min(max_stage_bytes, storage.get("maxScratchBytes", 64 << 20))
            metadata["remote"] = remote
            metadata["identifier"] = list(identifier)
        if append_range is not None:
            metadata["appendRange"] = append_range
        if metadata_table is not None:
            metadata["metadataTable"] = metadata_table
        frame = session._scan(source, "iceberg", metadata=metadata)
        if (
            snapshot_id is None
            and as_of_ms is None
            and append_range is None
            and reference_type != "tag"
            and isinstance(frame._plan, dict)
            and isinstance(frame._plan.get("name"), str)
        ):
            session._iceberg_live_refs[frame._plan["name"]] = (
                self,
                tuple(identifier),
                ref,
                reference_type,
                metadata_table,
            )
        if predicate is not None:
            frame = frame.filter(predicate)
        return frame if columns is None else frame.select(*columns)


def _require_commit_id(commit_id: CommitId | None) -> str:
    parsed = uuid4() if commit_id is None else UUID(str(commit_id))
    if parsed.int == 0:
        raise ValueError("Expected a nonempty UUID")
    return str(parsed)


def _ref_options_wire(options: RefOptions | None) -> dict[str, int] | None:
    if options is None:
        return None
    wire: dict[str, int] = {}
    if "min_snapshots_to_keep" in options:
        wire["minSnapshotsToKeep"] = options["min_snapshots_to_keep"]
    if "max_snapshot_age_ms" in options:
        wire["maxSnapshotAgeMs"] = options["max_snapshot_age_ms"]
    if "max_ref_age_ms" in options:
        wire["maxRefAgeMs"] = options["max_ref_age_ms"]
    return wire or None


def _validate_selection(snapshot_id: int | None, ref: str | None, as_of_ms: int | None) -> None:
    if sum(v is not None for v in (snapshot_id, ref, as_of_ms)) > 1:
        raise ValueError("Specify only one Iceberg snapshot selector")
    for value in (snapshot_id, as_of_ms):
        if value is not None and (type(value) is not int or not -(2**63) <= value < 2**63):
            raise ValueError("Iceberg selectors must be signed 64-bit integers")
    if snapshot_id is not None and snapshot_id <= 0:
        raise ValueError("A positive Iceberg snapshot ID is required")
    if ref is not None and (not isinstance(ref, str) or not ref.strip()):
        raise ValueError("A reference name is required")


def _immutable_lists(row: dict[str, Any]) -> dict[str, Any]:
    return {key: tuple(value) if isinstance(value, list) else value for key, value in row.items()}


def _validate_membership(expr: dict[str, Any]) -> None:
    if expr.get("op") in {"and", "or"}:
        _validate_membership(expr["left"])
        _validate_membership(expr["right"])
    elif expr.get("op") == "in":
        args = expr["args"]
        if any("lit" not in value for value in args):
            raise ValueError("Iceberg membership requires literals")
        if len({type(value["lit"]) for value in args if value["lit"] is not None}) > 1:
            raise ValueError("Iceberg membership requires literals of the same type")
