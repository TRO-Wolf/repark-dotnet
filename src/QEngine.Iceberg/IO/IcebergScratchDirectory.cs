namespace QEngine.Iceberg;

internal static class IcebergScratchDirectory
{
    public static DirectoryInfo CreateSubdirectory(string? baseDirectory, string prefix)
    {
        if (string.IsNullOrWhiteSpace(baseDirectory))
            return Directory.CreateTempSubdirectory(prefix);
        string resolvedBase = Path.GetFullPath(baseDirectory);
        Directory.CreateDirectory(resolvedBase);
        IcebergLocalFileIO.RejectLinks(resolvedBase);
        string path = Path.Combine(resolvedBase, $"{prefix}{Guid.NewGuid():N}");
        if (OperatingSystem.IsWindows())
            return Directory.CreateDirectory(path);
        return Directory.CreateDirectory(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
    }
}
