namespace QEngine.Iceberg;

/// <summary>
/// Closed authorization contract for inventory. Resolving validates confinement and returns an
/// exact physical identity without fetching the object. Public FileIO extensions cannot opt in.
/// </summary>
internal interface IIcebergLocationAccess
{
    string ResolveLocation(string location);
    bool IsRemote { get; }
}

internal static class IcebergLocationAccess
{
    internal static IIcebergLocationAccess Require(IIcebergFileIO files) => files as IIcebergLocationAccess ??
        throw new NotSupportedException("File inventory requires authorized local or S3 storage.");
}
