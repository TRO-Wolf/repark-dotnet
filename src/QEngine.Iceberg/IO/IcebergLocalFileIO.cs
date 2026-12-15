namespace QEngine.Iceberg;

/// <summary>Access to immutable table objects. Callers own each returned stream.</summary>
public interface IIcebergFileIO
{
    ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default);
}

/// <summary>A warehouse with an optional explicit logical URI prefix for relocated, immutable exports.</summary>
public sealed class IcebergLocalFileIO : IIcebergFileIO, IIcebergLocationAccess
{
    private readonly string? logicalPrefix;
    internal bool IsRelocated => logicalPrefix is not null;
    public string Warehouse { get; }
    bool IIcebergLocationAccess.IsRemote => false;
    string IIcebergLocationAccess.ResolveLocation(string location) => Resolve(location);

    public IcebergLocalFileIO(string warehouse, string? logicalPrefix = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(warehouse);
        Warehouse = Path.TrimEndingDirectorySeparator(Path.GetFullPath(warehouse));
        if (!Directory.Exists(Warehouse)) throw new DirectoryNotFoundException("Iceberg warehouse does not exist.");
        RejectLinks(Warehouse);
        if (logicalPrefix is not null)
        {
            if (!Uri.TryCreate(logicalPrefix, UriKind.Absolute, out var uri) || uri.Host.Length == 0 ||
                uri.UserInfo.Length > 0 || uri.Query.Length > 0 || uri.Fragment.Length > 0 ||
                !logicalPrefix.EndsWith('/') || logicalPrefix != uri.AbsoluteUri ||
                logicalPrefix.IndexOfAny(['%', '\\']) >= 0)
                throw new ArgumentException("Use an absolute canonical URI prefix ending with '/'.", nameof(logicalPrefix));
            this.logicalPrefix = logicalPrefix;
        }
    }

    internal void ValidateTable(IcebergTableMetadata metadata)
    {
        Resolve(metadata.Location);
        foreach (var (key, value) in metadata.Properties)
        {
            switch (key.ToLowerInvariant())
            {
                case "write.data.path" or "write.metadata.path" or "write.folder-storage.path":
                    Resolve(value);
                    break;
                case "file-io-impl" or "io-impl" or "py-io-impl" or "write.location-provider.impl"
                    or "default_scheme" or "default_netloc" or "client.assume-role.arn":
                    throw new UnauthorizedAccessException("Iceberg table cannot override storage backend settings.");
                default:
                    if (key.StartsWith("s3.", StringComparison.OrdinalIgnoreCase) ||
                        key.StartsWith("gcs.", StringComparison.OrdinalIgnoreCase) ||
                        key.StartsWith("adls.", StringComparison.OrdinalIgnoreCase))
                        throw new UnauthorizedAccessException("Remote storage settings are forbidden in a local Iceberg catalog.");
                    break;
            }
        }
    }

    public string Resolve(string location)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        string path;
        if (logicalPrefix is not null && location == logicalPrefix[..^1]) path = Warehouse;
        else if (logicalPrefix is not null && location.StartsWith(logicalPrefix, StringComparison.Ordinal))
        {
            string suffix = location[logicalPrefix.Length..];
            if (suffix.IndexOfAny(['?', '#', '\\', '%', ':']) >= 0 ||
                suffix.Split('/').Any(part => part is "." or "..") || Path.IsPathRooted(suffix))
                throw new UnauthorizedAccessException("Unsafe path in Iceberg export.");
            path = Path.Combine(Warehouse, suffix);
        }
        else if (Path.IsPathFullyQualified(location)) path = location;
        else
        {
            // Hadoop commonly emits file:/path while Python emits file:///path.
            if (location.StartsWith("file:/", StringComparison.OrdinalIgnoreCase) &&
                !location.StartsWith("file://", StringComparison.OrdinalIgnoreCase))
                location = "file://" + location[5..];
            if (!location.StartsWith("file:///", StringComparison.OrdinalIgnoreCase) ||
                location.StartsWith("file:////", StringComparison.OrdinalIgnoreCase) ||
                !Uri.TryCreate(location, UriKind.Absolute, out var uri) || !uri.IsFile ||
                uri.Host.Length != 0 || uri.UserInfo.Length != 0 || uri.Query.Length != 0 ||
                uri.Fragment.Length != 0 || location.Contains('\\') ||
                location.Contains("%2f", StringComparison.OrdinalIgnoreCase) ||
                location.Contains("%5c", StringComparison.OrdinalIgnoreCase))
                throw new UnauthorizedAccessException("Iceberg object is outside the configured warehouse.");
            path = uri.LocalPath;
        }

        path = Path.GetFullPath(path);
        string relative = Path.GetRelativePath(Warehouse, path);
        if (Path.IsPathRooted(relative) || relative == ".." || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Iceberg object is outside the configured warehouse.");
        RejectLinks(path);
        return path;
    }

    internal static void RejectLinks(string path)
    {
        for (string? current = path; current is not null; current = Path.GetDirectoryName(current))
            if (new FileInfo(current).LinkTarget is not null)
                throw new UnauthorizedAccessException("Links are forbidden in local Iceberg locations.");
    }

    public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var path = Resolve(location);
        return ValueTask.FromResult<Stream>(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read,
            64 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan));
    }
}
