namespace QEngine.Iceberg;

/// <summary>Local transport and admission policy. Server properties never replace this policy or FileIO.</summary>
public sealed record IcebergRestCatalogOptions
{
    public IReadOnlyDictionary<string, string>? Properties { get; init; }
    /// <summary>Called for each catalog request, allowing the application to refresh scoped credentials.</summary>
    public Func<CancellationToken, ValueTask<string?>>? BearerTokenProvider { get; init; }
    public int MaxResponseBytes { get; init; } = IcebergTableMetadata.MaxJsonBytes + 64 * 1024;
    public int MaxItemsPerPage { get; init; } = 10_000;
    public int MaxPages { get; init; } = 10_000;
}

public sealed record IcebergRestTableIdentifier(IReadOnlyList<string> Namespace, string Name);
public sealed record IcebergRestPage<T>(IReadOnlyList<T> Items, string? NextPageToken);
