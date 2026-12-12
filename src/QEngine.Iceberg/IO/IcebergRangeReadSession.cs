namespace QEngine.Iceberg;

public readonly record struct IcebergByteRange(long Offset, long Length)
{
    public long End => checked(Offset + Length);
}
public sealed record IcebergSparseReadPlan(IReadOnlyList<IcebergByteRange> Ranges, IReadOnlySet<int> OmittedRowGroups);
public sealed record IcebergLocalReadFile(string Path, IReadOnlySet<int>? OmittedRowGroups);
public readonly record struct IcebergReadTransfer(long ObjectBytes, long FetchedBytes, long GetRequests);

public interface IIcebergReadTransferStatistics
{
    IcebergReadTransfer Transfer { get; }
}

/// <summary>The trusted native footer planner supplies exact required intervals; no caller plan is accepted.</summary>
public interface IIcebergRangeReadSession : IIcebergLocalReadSession
{
    IcebergLocalReadFile ResolveProjected(string location, long expectedLength,
        Func<string, CancellationToken, IcebergSparseReadPlan> planFromFooter, CancellationToken cancellationToken = default);
}
