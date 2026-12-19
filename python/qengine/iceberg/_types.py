"""Public Iceberg metadata and commit outcomes."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal, TypeAlias, TypedDict, Union
from uuid import UUID

TableIdentifier = str | Iterable[str]
CommitId = str | UUID
CommitStatus = Literal["committed", "replayed", "unchanged"]


@dataclass(frozen=True)
class SnapshotLogEntry:
    timestamp_ms: int
    snapshot_id: int


@dataclass(frozen=True)
class SnapshotRef:
    snapshot_id: int
    type: str
    min_snapshots_to_keep: int | None = None
    max_snapshot_age_ms: int | None = None
    max_ref_age_ms: int | None = None


class IcebergFileInfo(TypedDict):
    file_path: str
    file_size_in_bytes: int
    record_count: int
    spec_id: int
    content: int
    file_format: str


class RetainedFiles(TypedDict):
    data_files: int
    data_bytes: int
    delete_files: int
    delete_bytes: int


class RetentionInventory(TypedDict):
    table_uuid: str
    metadata_sha256: str
    snapshot_id: int | None
    snapshot_count: int
    file_visits: int
    current: RetainedFiles
    other_heads: RetainedFiles
    history_only: RetainedFiles


class ManifestUsage(TypedDict):
    manifest_lists: int
    manifest_list_bytes: int
    data_manifests: int
    data_manifest_bytes: int
    delete_manifests: int
    delete_manifest_bytes: int


class StatisticsUsage(TypedDict):
    files: int
    bytes: int
    partition_files: int
    partition_bytes: int


@dataclass(frozen=True)
class ReaderRegistration:
    """Persist this identity before registering a local reader. Never reuse a released ID."""

    reader_id: UUID
    snapshot_id: int
    metadata_sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.reader_id, UUID) or self.reader_id.int == 0:
            raise ValueError("A nonempty reader UUID is required")
        if type(self.snapshot_id) is not int or not 0 < self.snapshot_id < 2**63:
            raise ValueError("A positive 64-bit Iceberg snapshot ID is required")
        if (
            not isinstance(self.metadata_sha256, str)
            or len(self.metadata_sha256) != 64
            or any(c not in "0123456789abcdefABCDEF" for c in self.metadata_sha256)
        ):
            raise ValueError("A metadata SHA-256 digest is required")


class CreationInventory(TypedDict):
    table_exists: bool
    staging_attempts: int


class _StagingCounts(TypedDict):
    operation_id: str
    registered_attempts: int
    missing_paths: int
    empty_directories: int
    attempts_with_files: int
    observed_files: int
    observed_bytes: int


class CreationStagingInventory(_StagingCounts):
    """Private data observations for registered creators before or after publication."""

    table_exists: bool


class WriteStagingInventory(_StagingCounts):
    """Local staging observations for one operation, without paths or cleanup authority."""

    table_uuid: str
    metadata_sha256: str
    other_revision_attempts: int


class CatalogActivity(TypedDict):
    registered_readers: int
    registered_snapshots: int
    registered_revisions: int
    schema_staging_attempts: int
    partition_staging_attempts: int
    keyed_merge_staging_attempts: int
    epoch_staging_attempts: int
    data_staging_attempts: int
    compaction_staging_attempts: int
    merge_staging_attempts: int
    unresolved_merge_reservations: int


class MetadataInventory(TypedDict):
    activity: CatalogActivity
    table_uuid: str
    metadata_sha256: str
    snapshot_id: int | None
    current_metadata_bytes: int
    previous_metadata_files: int
    previous_metadata_bytes: int
    snapshot_count: int
    manifest_visits: int
    statistics_visits: int
    current_statistics: StatisticsUsage
    previous_only_statistics: StatisticsUsage
    current: ManifestUsage
    other_heads: ManifestUsage
    pinned: ManifestUsage
    history_only: ManifestUsage
    previous_only: ManifestUsage


class TableInspection(TypedDict):
    uuid: str
    snapshot_id: int | None
    format_version: int
    schema_id: int
    spec_id: int
    history: tuple[SnapshotLogEntry, ...]
    refs: dict[str, SnapshotRef]


SnapshotSelector = Literal["current", "snapshot_id", "ref", "as_of_ms"]
SnapshotSchemaSource = Literal["current", "snapshot", "current_fallback"]
SnapshotValueType: TypeAlias = Union[str, "SnapshotStruct", "SnapshotList", "SnapshotMap"]


class SnapshotField(TypedDict):
    field_id: int
    name: str
    required: bool
    type: SnapshotValueType


class SnapshotStruct(TypedDict):
    kind: Literal["struct"]
    fields: tuple[SnapshotField, ...]


class SnapshotList(TypedDict):
    kind: Literal["list"]
    element_id: int
    element_required: bool
    element_type: SnapshotValueType


class SnapshotMap(TypedDict):
    kind: Literal["map"]
    key_id: int
    key_type: SnapshotValueType
    value_id: int
    value_required: bool
    value_type: SnapshotValueType


class SnapshotSchema(TypedDict):
    schema_id: int
    identifier_field_ids: tuple[int, ...]
    fields: tuple[SnapshotField, ...]


class SnapshotReference(TypedDict):
    name: str
    type: Literal["branch", "tag"]
    min_snapshots_to_keep: int | None
    max_snapshot_age_ms: int | None
    max_ref_age_ms: int | None


class SnapshotInfo(TypedDict):
    snapshot_id: int
    parent_snapshot_id: int | None
    timestamp_ms: int
    sequence_number: int | None
    schema_id: int | None
    schema_available: bool
    is_current: bool
    is_current_ancestor: bool
    parent_retained: bool | None
    lineage_complete: bool
    operation: str | None
    summary: dict[str, int]
    refs: tuple[SnapshotReference, ...]


class SnapshotPin(TypedDict):
    table_uuid: str
    snapshot_id: int | None
    schema_id: int


class SnapshotInspection(TypedDict):
    pin: SnapshotPin
    selector: SnapshotSelector
    explicit: bool
    schema_source: SnapshotSchemaSource
    snapshot: SnapshotInfo | None
    schema: SnapshotSchema
    current_schema: SnapshotSchema
    ancestors: tuple[int, ...]
    lineage_complete: bool


SchemaType: TypeAlias = Union[str, "SchemaStruct", "SchemaList", "SchemaMap"]


class _SchemaFieldRequired(TypedDict):
    name: str
    type: SchemaType


class SchemaField(_SchemaFieldRequired, total=False):
    required: bool


class SchemaStruct(TypedDict):
    type: Literal["struct"]
    fields: list[SchemaField]


class _SchemaListRequired(TypedDict):
    type: Literal["list"]
    element: SchemaType


_SchemaListOptional = TypedDict("_SchemaListOptional", {"element-required": bool}, total=False)


class SchemaList(_SchemaListRequired, _SchemaListOptional):
    pass


class _SchemaMapRequired(TypedDict):
    type: Literal["map"]
    key: str
    value: SchemaType


_SchemaMapOptional = TypedDict("_SchemaMapOptional", {"value-required": bool}, total=False)


class SchemaMap(_SchemaMapRequired, _SchemaMapOptional):
    pass


class _AddColumnChangeRequired(TypedDict):
    op: Literal["add"]
    column: str
    type: SchemaType


class _AddColumnChange(_AddColumnChangeRequired, total=False):
    required: bool
    initial_default: object
    write_default: object


class _PromoteColumnChange(TypedDict):
    op: Literal["promote"]
    column: str
    type: str


class _RenameColumn(TypedDict):
    op: Literal["rename"]
    column: str
    to: str


class _ColumnChange(TypedDict):
    op: Literal["drop", "move_first", "make_optional"]
    column: str


class _MoveColumn(TypedDict):
    op: Literal["move_before", "move_after"]
    column: str
    relative_to: str


SchemaChange = _AddColumnChange | _PromoteColumnChange | _RenameColumn | _ColumnChange | _MoveColumn


class _AddPartition(TypedDict):
    op: Literal["add"]
    name: str
    source_column: str
    transform: str


class _RemovePartition(TypedDict):
    op: Literal["remove"]
    name: str


class _RenamePartition(TypedDict):
    op: Literal["rename"]
    name: str
    to: str


PartitionChange = _AddPartition | _RemovePartition | _RenamePartition


class SortFieldSpec(TypedDict, total=False):
    source_column: str
    transform: str
    direction: Literal["asc", "desc"]
    null_order: Literal["nulls-first", "nulls-last"]
    source_columns: list[str]


class IcebergConflict(RuntimeError):
    """The target or logical operation differs from the supplied base."""


class CommitUnknown(RuntimeError):
    """The caller must reconcile this operation before submitting a new write."""


@dataclass(frozen=True)
class WriteReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    rows: int
    status: CommitStatus


@dataclass(frozen=True)
class MergeLookupResult:
    """Observed durable state for one recorded table and operation identity."""

    operation_id: str
    table_uuid: str
    status: Literal["absent", "reserved", "fenced", "committed", "conflict"]
    receipt: WriteReceipt | None


@dataclass(frozen=True)
class MergeReservationResult:
    """Durable reservation, prior fence or verified data receipt for a local MERGE."""

    operation_id: str
    table_uuid: str
    status: Literal["reserved", "already-reserved", "already-fenced", "already-committed"]
    receipt: WriteReceipt | None


@dataclass(frozen=True)
class MergeFenceResult:
    """Outcome of a restart-time fence for one reserved or registered SQL MERGE."""

    operation_id: str
    table_uuid: str
    status: Literal["fenced", "already-fenced", "already-committed", "unknown"]
    receipt: WriteReceipt | None


@dataclass(frozen=True)
class MergeStagingRecoveryResult:
    """Inventory of unpublished MERGE attempts for one local table and operation."""

    operation_id: str
    table_uuid: str
    applied: bool
    examined_attempts: int
    eligible_attempts: int
    eligible_files: int
    eligible_bytes: int
    deleted_attempts: int
    deleted_files: int
    deleted_bytes: int
    active_attempts: int
    skipped_attempts: int


@dataclass(frozen=True)
class MergeReceipt:
    write: WriteReceipt
    inserted: int
    updated: int
    deleted: int
    unchanged: int


@dataclass(frozen=True)
class SchemaReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    schema_id: int
    status: CommitStatus


@dataclass(frozen=True)
class PartitionReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    spec_id: int
    status: CommitStatus


@dataclass(frozen=True)
class CompactionReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    rows: int
    input_files: int
    output_files: int
    status: CommitStatus


@dataclass(frozen=True)
class FormatUpgradeReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    format_version: int
    status: CommitStatus


@dataclass(frozen=True)
class RefReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    status: CommitStatus


@dataclass(frozen=True)
class SortOrderReceipt:
    table_uuid: str
    snapshot_id: int | None
    commit_id: str
    sort_order_id: int
    status: CommitStatus


class RefOptions(TypedDict, total=False):
    min_snapshots_to_keep: int
    max_snapshot_age_ms: int
    max_ref_age_ms: int


class ExpirationInventory(TypedDict):
    tableUuid: str
    metadataSha256: str
    olderThanMs: int
    retainLast: int
    retainedSnapshotIds: tuple[int, ...]
    expirableSnapshotIds: tuple[int, ...]
    candidateReclaimableDataFiles: int
    candidateReclaimableDataBytes: int
    candidateReclaimableDeleteFiles: int
    candidateReclaimableDeleteBytes: int
    candidateReclaimableManifests: int
    candidateReclaimableManifestBytes: int
    blockedByActivity: bool
    safetyWarnings: tuple[str, ...]


class OrphanCandidate(TypedDict):
    filePath: str
    sizeBytes: int
    lastModifiedMs: int


class OrphanInventory(TypedDict):
    tableUuid: str
    metadataSha256: str
    olderThanMs: int
    reachableFileCount: int
    scannedFileCount: int
    candidateOrphans: tuple[OrphanCandidate, ...]
    candidateOrphanBytes: int
    blockedByActivity: bool
    safetyWarnings: tuple[str, ...]


CommitReceipt = (
    WriteReceipt
    | SchemaReceipt
    | PartitionReceipt
    | SortOrderReceipt
    | CompactionReceipt
    | FormatUpgradeReceipt
    | RefReceipt
)
