namespace QEngine.Iceberg;

/// <summary>Observations only. Absence of an observed reference never establishes deletion eligibility.</summary>
public sealed record IcebergMergePromotionFile(string FilePath, long ExpectedBytes, bool? Exists, long? ActualBytes,
    bool ReferencedByCurrent, IReadOnlyList<long> RetainedSnapshotIds, IReadOnlyList<string> NamedReferences,
    string ReferenceState);

public sealed record IcebergMergePromotionAttempt(Guid AttemptId, string PromotionState, bool? ActiveWriter,
    string? TargetDirectory, IReadOnlyList<IcebergMergePromotionFile> Files, IReadOnlyList<string> Issues);

/// <summary>
/// A bounded observation of registered attempts for one recorded table identity and operation.
/// CatalogStateStable compares the catalog pointer, receipt, fence and attempt registrations before
/// and after inspection. Even a stable observation does not fence a writer or protect a scan pin.
/// Normal writer cleanup removes attempt proof; old writers never produced promotion descriptors.
/// </summary>
public sealed record IcebergMergePromotionInventory(Guid OperationId, string TableUuid, string? CurrentTableUuid,
    string? MetadataLocation, bool TableIdentityMatches, bool CatalogStateStable, string ReceiptState, bool Fenced,
    bool RegistrationAvailable, IReadOnlyList<IcebergMergePromotionAttempt> Attempts, IReadOnlyList<string> Issues);
