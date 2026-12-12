namespace QEngine.Iceberg;

/// <summary>
/// Explicitly relocates an immutable table's logical URI prefix at the I/O boundary. Metadata and
/// delete path identities retain their original logical values. Inner FileIO still enforces grants.
/// The wrapper does not own the inner FileIO or credentials.
/// </summary>
public sealed class IcebergMappedFileIO : IIcebergLocalReadSource, IIcebergLocationAccess
{
    private readonly IIcebergFileIO inner;
    private readonly string logicalPrefix;
    private readonly string storagePrefix;
    public IcebergMappedFileIO(IIcebergFileIO inner, string logicalPrefix, string storagePrefix)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ValidatePrefix(logicalPrefix); ValidatePrefix(storagePrefix);
        this.inner = inner; this.logicalPrefix = logicalPrefix; this.storagePrefix = storagePrefix;
    }
    public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) =>
        inner.OpenReadAsync(Map(location), cancellationToken);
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
    private sealed class MappedSession(IcebergMappedFileIO files, IIcebergLocalReadSession inner) : IIcebergRangeReadSession, IIcebergReadTransferStatistics
    {
        public IcebergReadTransfer Transfer => inner is IIcebergReadTransferStatistics stats ? stats.Transfer : default;
        public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default) =>
            inner.Resolve(files.Map(location), expectedLength, cancellationToken);
        public IcebergLocalReadFile ResolveProjected(string location, long expectedLength,
            Func<string, CancellationToken, IcebergSparseReadPlan> planner, CancellationToken cancellationToken = default) =>
            inner is IIcebergRangeReadSession ranged ? ranged.ResolveProjected(files.Map(location), expectedLength, planner, cancellationToken)
                : new(inner.Resolve(files.Map(location), expectedLength, cancellationToken), null);
        public void Dispose() => inner.Dispose();
    }
}
