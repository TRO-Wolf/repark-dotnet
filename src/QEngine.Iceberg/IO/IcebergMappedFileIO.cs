namespace QEngine.Iceberg;

/// <summary>
/// Explicitly relocates an immutable table's logical URI prefix at the I/O boundary. Metadata and
/// delete path identities retain their original logical values. Inner FileIO still enforces grants.
/// The wrapper does not own the inner FileIO or credentials.
/// </summary>
public sealed class IcebergMappedFileIO : IIcebergLocalReadSource, IIcebergRangeFileIO, IIcebergLocationAccess, IIcebergCacheAwareFileIO
{
    private readonly IIcebergFileIO inner;
    private readonly string logicalPrefix;
    private readonly string storagePrefix;
    IcebergRemoteCache? IIcebergCacheAwareFileIO.RemoteCache => (inner as IIcebergCacheAwareFileIO)?.RemoteCache;
    string IIcebergCacheAwareFileIO.StorageScope =>
        inner is IIcebergCacheAwareFileIO aware ? IcebergRemoteCache.ScopeHash(aware.StorageScope, logicalPrefix, storagePrefix) : "";
    void IIcebergCacheAwareFileIO.AuthorizeLocation(string location)
    {
        string mapped = Map(location);
        if (inner is IIcebergCacheAwareFileIO aware) aware.AuthorizeLocation(mapped);
    }
    public IcebergMappedFileIO(IIcebergFileIO inner, string logicalPrefix, string storagePrefix)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ValidatePrefix(logicalPrefix); ValidatePrefix(storagePrefix);
        this.inner = inner; this.logicalPrefix = logicalPrefix; this.storagePrefix = storagePrefix;
    }
    public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) =>
        inner.OpenReadAsync(Map(location), cancellationToken);
    public async ValueTask<byte[]> ReadByteRangeAsync(string location, long offset, int length, CancellationToken cancellationToken = default)
    {
        string mapped = Map(location);
        if (inner is IIcebergRangeFileIO ranged)
            return await ranged.ReadByteRangeAsync(mapped, offset, length, cancellationToken).ConfigureAwait(false);
        await using var stream = await inner.OpenReadAsync(mapped, cancellationToken).ConfigureAwait(false);
        return await PuffinFile.ReadSliceAsync(stream, offset, length, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
    public IIcebergLocalReadSession CreateReadSession() => new MappedSession(this, IcebergReadSession.Create(inner));
    bool IIcebergLocationAccess.IsRemote => IcebergLocationAccess.Require(inner).IsRemote;
    string IIcebergLocationAccess.ResolveLocation(string location) =>
        IcebergLocationAccess.Require(inner).ResolveLocation(Map(location));

    private string Map(string location)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        if (location == logicalPrefix[..^1]) return storagePrefix[..^1];
        if (!location.StartsWith(logicalPrefix, StringComparison.Ordinal)) throw new UnauthorizedAccessException("Iceberg location is outside the explicit relocation prefix.");
        string relative = location[logicalPrefix.Length..];
        if (relative.IndexOfAny(['?', '#', '\\', '%']) >= 0 || relative.Any(char.IsControl) || relative.StartsWith('/') ||
            relative.Split('/').Any(part => part is "." or "..")) throw new UnauthorizedAccessException("Unsafe Iceberg relocation path.");
        return storagePrefix + relative;
    }
    private static void ValidatePrefix(string prefix)
    {
        if (!Uri.TryCreate(prefix, UriKind.Absolute, out var uri) || !prefix.EndsWith('/') || prefix != uri.AbsoluteUri ||
            uri.UserInfo.Length > 0 || uri.Query.Length > 0 || uri.Fragment.Length > 0 || prefix.IndexOfAny(['%', '\\']) >= 0)
            throw new ArgumentException("Use an absolute canonical relocation URI prefix ending with '/'.");
    }
    private sealed class MappedSession(IcebergMappedFileIO files, IIcebergLocalReadSession inner) : IIcebergRangeReadSession, IIcebergStreamReadSession, IIcebergReadTransferStatistics
    {
        public IcebergReadTransfer Transfer => inner is IIcebergReadTransferStatistics stats ? stats.Transfer : default;
        public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default) =>
            inner.Resolve(files.Map(location), expectedLength, cancellationToken);
        public IcebergLocalReadFile ResolveProjected(string location, long expectedLength,
            Func<string, CancellationToken, IcebergSparseReadPlan> planner, CancellationToken cancellationToken = default) =>
            inner is IIcebergRangeReadSession ranged ? ranged.ResolveProjected(files.Map(location), expectedLength, planner, cancellationToken)
                : new(inner.Resolve(files.Map(location), expectedLength, cancellationToken), null);
        public bool TryOpenCachedStream(string location, long expectedLength, out Func<Stream> streamFactory, CancellationToken cancellationToken = default)
        {
            if (inner is IIcebergStreamReadSession streamed)
                return streamed.TryOpenCachedStream(files.Map(location), expectedLength, out streamFactory, cancellationToken);
            streamFactory = null!;
            return false;
        }
        public void Release(string location) => inner.Release(files.Map(location));
        public void Dispose() => inner.Dispose();
    }
}
