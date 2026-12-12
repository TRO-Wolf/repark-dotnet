namespace QEngine.Iceberg;

/// <summary>Conditional publication boundary shared by the local and remote merge coordinators.</summary>
public interface IIcebergMergeCatalog
{
    void ValidateMergeRequest(IcebergMergeRequest request);
    Task<IcebergWriteReceipt> MergeAsync(IcebergMergeRequest request, string inputSha256,
        Func<IcebergTable, string, CancellationToken, IcebergMergeStagedData> stage,
        CancellationToken cancellationToken = default);
}
