using System.Runtime.InteropServices;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

namespace QEngine.Iceberg;

// Only the payload crosses into the warehouse. Neither private partial data nor its proof can
// appear in a manifest: local FileIO rejects every location outside the warehouse.
internal sealed class IcebergMergeStaging : IDisposable
{
    internal sealed record Owner(int Version, string Catalog, string Namespace, string Table,
        string TableUuid, Guid OperationId, Guid AttemptId);
    internal sealed record PromotionFile(string FilePath, long ExpectedBytes);
    internal sealed record Promotion(int Version, Owner Owner, string TableLocation,
        string? BaseMetadataLocation, string TargetDirectory, PromotionFile[] Files);

    internal const string DirectoryName = ".qengine-merge-staging-v1";
    internal Owner Proof { get; }
    internal string DirectoryPath { get; }
    internal string Payload => Path.Combine(DirectoryPath, "payload");
    private readonly FileStream lease;

    internal static string AttemptPath(string root, string tableUuid, Guid operation, Guid attempt) =>
        Path.Combine(root, DirectoryName, Guid.Parse(tableUuid).ToString("N"), operation.ToString("N"), attempt.ToString("N"));

    internal IcebergMergeStaging(string root, string catalog, string ns, string table, string tableUuid, Guid operation)
    {
        if (!OperatingSystem.IsLinux()) throw new PlatformNotSupportedException("Local MERGE staging requires Linux leases.");
        Proof = new(1, catalog, ns, table, Guid.Parse(tableUuid).ToString("D"), operation, Guid.NewGuid());
        DirectoryPath = AttemptPath(root, tableUuid, operation, Proof.AttemptId);
        IcebergLocalFileIO.RejectLinks(DirectoryPath);
        Directory.CreateDirectory(DirectoryPath, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        lease = OpenLease(Path.Combine(DirectoryPath, "lease"), create: true);
        if (!TryLock(lease)) { lease.Dispose(); throw new IOException("Cannot acquire the new MERGE staging lease."); }
        try
        {
            using (var output = new FileStream(Path.Combine(DirectoryPath, "owner.json"), FileMode.CreateNew, FileAccess.Write, FileShare.Read))
            {
                JsonSerializer.Serialize(output, Proof);
                output.Flush(true);
            }
            Directory.CreateDirectory(Payload, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }
        catch { lease.Dispose(); throw; }
    }

    internal string ResolveFile(string location)
    {
        string path;
        if (Path.IsPathFullyQualified(location)) path = Path.GetFullPath(location);
        else if (Uri.TryCreate(location, UriKind.Absolute, out var uri) && uri.IsFile && uri.Host.Length == 0 &&
            uri.Query.Length == 0 && uri.Fragment.Length == 0 && !location.Contains('\\')) path = Path.GetFullPath(uri.LocalPath);
        else throw new InvalidDataException("Invalid private MERGE output location.");
        if (Path.GetDirectoryName(path) != Payload) throw new InvalidDataException("Unowned private MERGE output file.");
        IcebergLocalFileIO.RejectLinks(path);
        return path;
    }

    internal IcebergDataFile[] Promote(IcebergDataFile[] files, string target, IcebergLocalFileIO warehouse,
        string? baseMetadataLocation = null)
    {
        IcebergLocalFileIO.RejectLinks(Payload);
        var payloadFiles = Inspect(DirectoryPath, Proof, requirePayload: true);
        if (payloadFiles.Length != files.Length || !payloadFiles.ToHashSet(StringComparer.Ordinal).SetEquals(files.Select(file => ResolveFile(file.FilePath))))
            throw new InvalidDataException("MERGE staging contains files absent from its completed descriptors.");
        var translated = files.Select(file => file with
        {
            FilePath = new Uri(warehouse.Resolve(Path.Combine(target, Path.GetFileName(ResolveFile(file.FilePath))))).AbsoluteUri
        }).ToArray();
        // This is an intent, not a commit receipt. Persist the exact, registered attempt's
        // descriptors before rename so a killed writer leaves a bounded read-only inventory.
        // Normal cleanup removes it; there is no permanent per-success journal.
        string tableRoot = Path.GetDirectoryName(Path.GetDirectoryName(warehouse.Resolve(target))!)!;
        var promotion = new Promotion(1, Proof, new Uri(tableRoot).AbsoluteUri, baseMetadataLocation,
            new Uri(warehouse.Resolve(target)).AbsoluteUri,
            translated.Select(file => new PromotionFile(file.FilePath, file.FileSizeInBytes)).ToArray());
        using (var output = new FileStream(Path.Combine(DirectoryPath, "promotion.json"), FileMode.CreateNew,
            FileAccess.Write, FileShare.Read))
        {
            JsonSerializer.Serialize(output, promotion);
            output.Flush(true);
        }
        IcebergDurability.SyncDirectory(DirectoryPath);
        // There is deliberately no copy fallback across filesystems. Manifests may only be made
        // after one atomic directory rename has made every completed file a warehouse object.
        Directory.CreateDirectory(warehouse.Resolve(Path.GetDirectoryName(target)!));
        Directory.Move(Payload, warehouse.Resolve(target));
        return translated;
    }

    internal static FileStream? TryLease(string directory, bool readOnly = false)
    {
        var path = Path.Combine(directory, "lease");
        IcebergLocalFileIO.RejectLinks(path);
        var stream = OpenLease(path, create: false, readOnly);
        if (TryLock(stream)) return stream;
        stream.Dispose();
        return null;
    }

    private static FileStream OpenLease(string path, bool create, bool readOnly = false)
    {
        // FileStream(path, ...) applies its own flock before we can request the exclusive
        // nonblocking lease. Opening the descriptor directly keeps contention observable.
        const int readWrite = 2, createNew = 0x40 | 0x80, noFollow = 0x20000, closeOnExec = 0x80000;
        int fd = open(path, (readOnly ? 0 : readWrite) | noFollow | closeOnExec | (create ? createNew : 0), 0x180); // 0600
        if (fd < 0) throw new IOException($"Cannot open MERGE staging lease (errno {Marshal.GetLastPInvokeError()}).");
        var handle = new SafeFileHandle(new IntPtr(fd), ownsHandle: true);
        try { return new FileStream(handle, readOnly ? FileAccess.Read : FileAccess.ReadWrite); }
        catch { handle.Dispose(); throw; }
    }

    private static bool TryLock(FileStream stream)
    {
        const int exclusive = 2, nonblocking = 4;
        if (flock(stream.SafeFileHandle.DangerousGetHandle().ToInt32(), exclusive | nonblocking) == 0) return true;
        int error = Marshal.GetLastPInvokeError();
        if (error == 11) return false; // EWOULDBLOCK on Linux.
        throw new IOException($"Cannot lock MERGE staging (errno {error}).");
    }

    internal static string[] Inspect(string directory, Owner expected, bool requirePayload)
    {
        IcebergLocalFileIO.RejectLinks(directory);
        foreach (var entry in Directory.EnumerateFileSystemEntries(directory))
        {
            IcebergLocalFileIO.RejectLinks(entry);
            if (Path.GetFileName(entry) is not ("lease" or "owner.json" or "payload" or "promotion.json"))
                throw new InvalidDataException("Unknown MERGE staging entry.");
        }
        var ownerPath = Path.Combine(directory, "owner.json");
        if (new FileInfo(ownerPath).Length > 64 * 1024 ||
            !File.ReadAllBytes(ownerPath).AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(expected)) ||
            new FileInfo(Path.Combine(directory, "lease")).Length != 0)
            throw new InvalidDataException("MERGE staging ownership proof does not match the catalog.");
        var payload = Path.Combine(directory, "payload");
        if (!Directory.Exists(payload))
        {
            if (requirePayload) throw new InvalidDataException("MERGE staging was promoted or has incomplete proof.");
            return [];
        }
        var files = new List<string>();
        foreach (var path in Directory.EnumerateFileSystemEntries(payload))
        {
            IcebergLocalFileIO.RejectLinks(path);
            if ((File.GetAttributes(path) & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0 || files.Count == 10_000)
                throw new InvalidDataException("MERGE staging has unsupported contents.");
            files.Add(path);
        }
        return files.ToArray();
    }

    internal static void DeleteContents(string directory, IEnumerable<string> files)
    {
        // Keep deletion relative to pinned, no-follow directory descriptors. A swapped payload
        // symlink cannot redirect even the gap between a link check and an individual unlink.
        const int directoryFlag = 0x10000, noFollow = 0x20000, closeOnExec = 0x80000, removeDirectory = 0x200;
        int attemptFd = open(directory, directoryFlag | noFollow | closeOnExec, 0);
        if (attemptFd < 0) throw new IOException("Cannot open the owned MERGE attempt for deletion.");
        try
        {
            int payloadFd = openat(attemptFd, "payload", directoryFlag | noFollow | closeOnExec);
            if (payloadFd >= 0)
            {
                try
                {
                    foreach (var file in files)
                    {
                        if (Path.GetDirectoryName(file) != Path.Combine(directory, "payload"))
                            throw new InvalidDataException("Unowned MERGE cleanup file.");
                        if (unlinkat(payloadFd, Path.GetFileName(file), 0) != 0)
                            throw new IOException("Cannot delete an owned MERGE payload file.");
                    }
                }
                finally { close(payloadFd); }
                if (unlinkat(attemptFd, "payload", removeDirectory) != 0)
                    throw new IOException("Cannot remove the owned MERGE payload directory.");
            }
            else if (Marshal.GetLastPInvokeError() != 2) throw new IOException("Cannot open the owned MERGE payload for deletion.");
            // Payload data is gone before either proof file is removed. A crash in these last
            // unlinks can leave only a tiny, unproven envelope, which recovery leaves untouched.
            // The promotion intent is diagnostic proof only. Its removal never unlinks
            // any of the warehouse locations described by it.
            if (unlinkat(attemptFd, "promotion.json", 0) != 0 && Marshal.GetLastPInvokeError() != 2)
                throw new IOException("Cannot remove MERGE promotion proof.");
            foreach (string name in new[] { "owner.json", "lease" })
                if (unlinkat(attemptFd, name, 0) != 0) throw new IOException("Cannot remove MERGE staging proof.");
        }
        finally { close(attemptFd); }
        Directory.Delete(directory);
    }

    internal static void PruneEmptyParents(string directory, string root)
    {
        string stop = Path.Combine(root, DirectoryName);
        for (string? parent = Path.GetDirectoryName(directory); parent is not null; parent = Path.GetDirectoryName(parent))
        {
            IcebergLocalFileIO.RejectLinks(parent);
            Directory.Delete(parent); // Non-recursive: concurrent or unrelated attempts stop pruning.
            if (parent == stop) return;
        }
    }

    public void Dispose() => lease.Dispose();

    [DllImport("libc", SetLastError = true)]
    private static extern int flock(int fd, int operation);

    [DllImport("libc", SetLastError = true)]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, int mode);

    [DllImport("libc", SetLastError = true)]
    private static extern int openat(int fd, [MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);

    [DllImport("libc", SetLastError = true)]
    private static extern int unlinkat(int fd, [MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);

    [DllImport("libc")]
    private static extern int close(int fd);
}
