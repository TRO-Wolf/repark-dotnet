using QEngine.Iceberg;

namespace QEngine;

public sealed partial record QueryMetrics
{
    public long S3ObjectBytes { get; init; }
    public long S3FetchedBytes { get; init; }
    public long S3GetRequests { get; init; }
}

internal sealed partial class QueryResources
{
    private long s3ObjectBytes, s3FetchedBytes, s3GetRequests;
    internal void RecordS3Transfer(IcebergReadTransfer transfer)
    {
        s3ObjectBytes = checked(s3ObjectBytes + transfer.ObjectBytes);
        s3FetchedBytes = checked(s3FetchedBytes + transfer.FetchedBytes);
        s3GetRequests = checked(s3GetRequests + transfer.GetRequests);
    }
}

internal sealed class IcebergTransferCapture(IIcebergLocalReadSession source, QueryResources owner) : IDisposable
{
    public void Dispose()
    {
        if (source is IIcebergReadTransferStatistics stats) owner.RecordS3Transfer(stats.Transfer);
    }
}
