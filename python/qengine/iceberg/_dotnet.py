"""Thin client for the C# catalog and snapshot binder."""

from __future__ import annotations

import json
from base64 import b64encode
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from hashlib import sha256
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

from .. import _transport
from ..dataframe import DataFrame
from ._dotnet_receipts import _decode_receipt, _merge_fence, _merge_lookup, _merge_reservation, _receipt
from ._file_pages import IcebergFilePages
from ._promotion import MergePromotionInventory, decode_inventory
from ._types import (
    CatalogActivity,
    CommitId,
    CommitReceipt,
    CompactionReceipt,
    CreationInventory,
    IcebergConflict,
    IcebergFileInfo,
    MergeFenceResult,
    MergeLookupResult,
    MergeReceipt,
    MergeReservationResult,
    MergeStagingRecoveryResult,
    MetadataInventory,
    PartitionChange,
    PartitionReceipt,
    ReaderRegistration,
    RetentionInventory,
    SchemaChange,
    SchemaReceipt,
    SnapshotInfo,
    SnapshotInspection,
    SnapshotLogEntry,
    SnapshotRef,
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

    @classmethod
    def rest(
        cls,
        uri: str,
        *,
        storage: Mapping[str, object],
        warehouse: str | None = None,
        name: str = "iceberg",
        write_namespaces: Iterable[str] = (),
    ) -> NativeCatalog:
        """Open a REST catalog. Writes require both a namespace grant and a host-authorized existing table."""
        from ._remote import remote_settings

        if not isinstance(name, str) or not name.strip():
            raise ValueError("A catalog name is required")
        settings = remote_settings(uri, storage=dict(storage), warehouse=warehouse)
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
        catalog_id: str,
        storage: Mapping[str, object],
        endpoint: str | None = None,
        name: str = "glue",
    ) -> NativeCatalog:
        """Load Glue tables with host-owned AWS credentials and explicit account and S3 grants."""
        from ._remote import remote_settings

        if (
            not isinstance(catalog_id, str)
            or len(catalog_id) != 12
            or not catalog_id.isascii()
            or not catalog_id.isdigit()
        ):
            raise ValueError("A 12-digit AWS Glue catalog ID is required")
        if not region or storage.get("kind") != "s3" or storage.get("region") != region:
            raise ValueError("Provide S3 storage in the Glue catalog region")
        if not name.strip():
            raise ValueError("A catalog name is required")
        settings = remote_settings(endpoint or f"https://glue.{region}.amazonaws.com/", storage=storage)
        settings["glueCatalogId"] = catalog_id
        return cls(Path("."), name, _remote_json=json.dumps(settings, sort_keys=True, allow_nan=False))

    def _read_settings(self) -> dict[str, object]:
        if self._remote_json is not None:
            return {"remote": json.loads(self._remote_json)}
        return {"root": str(self.root), "catalog": self.name, "logicalPrefix": self.logical_prefix}

    @classmethod
    def local(
        cls,
        root: str | PathLike[str],
        *,
        name: str = "qengine",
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
        return json.loads(_transport.text_result(request), object_hook=_immutable_lists)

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
        result = self._inspect(identifier, "creationInventory")
        if (
            not isinstance(result, dict)
            or set(result) != CreationInventory.__required_keys__
            or type(result["table_exists"]) is not bool
            or type(result["staging_attempts"]) is not int
            or not 0 <= result["staging_attempts"] <= 2**31 - 1
        ):
            raise ValueError("Missing or invalid Iceberg creation inventory")
        return cast(CreationInventory, result)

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
        if not isinstance(result, dict) or set(result) != WriteStagingInventory.__required_keys__:
            raise ValueError("Missing or invalid Iceberg write staging inventory")
        digest = result["metadata_sha256"]
        counts = ("other_revision_attempts", "missing_paths", "empty_directories", "attempts_with_files")
        if (
            result["operation_id"] != str(operation)
            or result["table_uuid"] != str(table)
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
            or any(
                type(result[k]) is not int or not 0 <= result[k] <= 10_000
                for k in (*counts, "registered_attempts", "observed_files")
            )
            or type(result["observed_bytes"]) is not int
            or not 0 <= result["observed_bytes"] < 2**63
            or sum(result[k] for k in counts) != result["registered_attempts"]
            or result["attempts_with_files"] > result["observed_files"]
            or (not result["attempts_with_files"] and (result["observed_files"] or result["observed_bytes"]))
        ):
            raise ValueError("Inconsistent Iceberg write staging inventory")
        return cast(WriteStagingInventory, result)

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
        response = json.loads(_transport.text_result(request))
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
        return IcebergFilePages(request)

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
        if namespace not in self.write_namespaces:
            raise PermissionError(f"Iceberg namespace {namespace!r} is read-only")
        if self._remote_json is not None:
            return {**self._read_settings(), "writeNamespaces": [namespace]}
        return {"root": str(self.root), "catalog": self.name, "writeNamespaces": [namespace]}

    def create_namespace(self, namespace: str, *, if_not_exists: bool = False) -> None:
        """Create a namespace in an explicitly writable local catalog."""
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
            _transport.text_result(request)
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
    ) -> WriteReceipt:
        """Create an empty table without fabricating a first data snapshot."""
        import pyarrow as pa

        from ..session import Session

        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        if any(pa.types.is_nested(field.type) for field in schema):
            # Keep the metadata-only action for empty nested creation, including
            # its existing replay contract, without constructing a row-producing plan.
            if self._remote_json is not None:
                raise PermissionError("REST writes require a pre-existing table")
            operation = str(uuid4() if commit_id is None else UUID(str(commit_id)))
            request = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "icebergCreateEmpty",
                "options": {},
                "identifier": parts,
                "operationId": operation,
                "inputSchema": b64encode(schema.serialize()).decode("ascii"),
                **self._write_settings(".".join(parts[:-1])),
            }
            return cast(WriteReceipt, _receipt(request, operation))
        with Session() as session:
            empty = session.createDataFrame(pa.Table.from_batches([], schema=schema))
            return self._write(empty, parts, mode="createEmpty", commit_id=uuid4() if commit_id is None else commit_id)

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
        return cast(PartitionReceipt, _receipt(request, operation))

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
        packet: list[dict[str, str]] = []
        for change in changes:
            fields: dict[str, str] = {}
            for key, value in change.items():
                if key == "type" and change.get("op") == "add" and isinstance(value, dict):
                    try:
                        fields[key] = json.dumps(value, ensure_ascii=False, allow_nan=False)
                    except (TypeError, ValueError, RecursionError) as error:
                        raise ValueError("Expected a JSON-compatible Iceberg addition type") from error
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
        return cast(SchemaReceipt, _receipt(request, operation))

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
            "options": {},
            "identifier": parts,
            "operationId": operation,
            "limits": limits,
            "expectedTableUuid": str(UUID(str(expected_table_uuid))),
            "expectedSnapshotId": expected_snapshot_id,
            "expectedSchemaId": expected_schema_id,
            **self._write_settings(".".join(parts[:-1])),
        }
        return cast(CompactionReceipt, _receipt(request, operation))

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
        return decode_inventory(_transport.text_result(request), operation, table_uuid)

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
        result = json.loads(_transport.text_result(request))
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
        return _receipt(request, operation, context)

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
            result = json.loads(_transport.text_result(request))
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
    ) -> WriteReceipt:
        # WriterV2 takes its base at submission. The host always sends an exact CAS to REST.
        expected_uuid = None
        if self._remote_json is not None:
            self._write_settings(".".join(identifier[:-1]))
            if mode == "overwritePartitions":
                raise NotImplementedError("Dynamic partition overwrite requires a writable local Iceberg catalog")
            if mode == "create":
                raise PermissionError("REST writes require a pre-existing table")
            expected_uuid = self.inspect(identifier)["uuid"]
        return self._write(
            frame,
            identifier,
            mode=mode,
            commit_id=commit_id,
            expected_table_uuid=expected_uuid,
            initial_partition=initial_partition,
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
    ) -> WriteReceipt:
        if mode not in ("create", "append", "overwrite", "overwritePartitions", "createEmpty"):
            raise ValueError("Expected create, append, overwrite or overwritePartitions")
        for name, value in (("expected_schema_id", expected_schema_id), ("expected_spec_id", expected_spec_id)):
            if value is not None and (type(value) is not int or not 0 <= value < 2**31):
                raise ValueError(f"{name} must be a nonnegative 32-bit integer")
        if type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63:
            raise ValueError("max_stage_bytes must be a positive 64-bit integer")
        operation = str(UUID(str(commit_id)))
        settings = self._write_settings(".".join(identifier[:-1]))
        if self._remote_json is not None:
            if mode == "overwritePartitions":
                raise NotImplementedError("Dynamic partition overwrite requires a writable local Iceberg catalog")
            if mode not in {"append", "overwrite"}:
                raise PermissionError("REST writes require a pre-existing table")
            if expected_table_uuid is None:
                raise ValueError("REST writes require expected_table_uuid")
        with frame._session._lock:
            # Older hosts ignore unknown fields. A distinct action prevents a guarded write
            # from silently degrading to a snapshot-only check under QENGINE_CLI.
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
            )
            context = str(epoch["contextSha256"]) if epoch is not None else None
            if epoch_attempt_id is not None:
                request["epochAttemptId"] = epoch_attempt_id
            return cast(WriteReceipt, _receipt(request, operation, context))

    def _merge_write_settings(self, namespace: str) -> dict[str, object]:
        settings = self._write_settings(namespace)
        remote = settings.get("remote")
        if isinstance(remote, dict):
            storage = remote.get("storage")
            if (
                not remote.get("uri")
                or not remote.get("warehouse")
                or not isinstance(storage, dict)
                or storage.get("kind") != "s3"
                or storage.get("logicalPrefix") is not None
                or storage.get("storagePrefix") is not None
            ):
                raise NotImplementedError("SQL MERGE requires a local target or a writable REST target on native S3")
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
    ) -> WriteReceipt:
        if self._remote_json is not None and mode != "sqlMerge":
            raise NotImplementedError("Iceberg row mutations require a writable local catalog")
        if mode not in ("overwriteWhere", "delete", "update", "sqlMerge"):
            raise ValueError("Expected overwriteWhere, delete, update or sqlMerge")
        if mode == "sqlMerge":
            if predicate is not None or update_clause is not None:
                raise ValueError("MERGE accepts a merge clause without a predicate or update clause")
            if not isinstance(merge_clause, str):
                raise TypeError("Expected a SQL MERGE clause")
            if not all(isinstance(alias, str) and alias for alias in (target_alias, source_alias)):
                raise TypeError("Expected nonempty SQL MERGE target and source aliases")
        elif merge_clause is not None or target_alias is not None or source_alias is not None:
            raise ValueError("A merge clause and aliases require sqlMerge mode")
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
        settings = self._merge_write_settings(namespace) if mode == "sqlMerge" else self._write_settings(namespace)
        with frame._session._lock:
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
            if mode == "sqlMerge":
                request.update(mergeClause=merge_clause, targetAlias=target_alias, sourceAlias=source_alias)
                if self._remote_json is not None and rebind_target_snapshot:
                    request["mergeRebindTargetSnapshot"] = True
            elif mode == "update":
                request["updateClause"] = update_clause
            else:
                request["predicate"] = predicate
            return cast(WriteReceipt, _receipt(request, operation))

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
                return cast(MergeReceipt, _decode_receipt(request, operation))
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
        return cast(dict[str, Any], json.loads(_transport.text_result(request, worker=session._worker)))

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
        max_stage_bytes: int | None = None,
    ) -> DataFrame:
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
        if append_range is not None:
            metadata["appendRange"] = append_range
        frame = session._scan(source, "iceberg", metadata=metadata)
        if predicate is not None:
            frame = frame.filter(predicate)
        return frame if columns is None else frame.select(*columns)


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
