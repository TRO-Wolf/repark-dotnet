using System.Runtime.InteropServices;

namespace RePark.Iceberg;

internal static class IcebergDurability
{
    // SQLite's journal protects the pointer and receipt. Flush directory entries for the
    // immutable objects separately, bottom-up, before making that pointer visible.
    internal static void SyncDirectories(string data, string metadata, string warehouse)
    {
        if (!OperatingSystem.IsLinux()) throw new PlatformNotSupportedException("Durable Iceberg publication requires Linux.");
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var path in new[] { data, metadata })
            for (string? dir = path; dir is not null && seen.Add(dir); dir = Path.GetDirectoryName(dir))
            {
                Sync(dir);
                if (dir == warehouse) break;
            }
    }

    internal static int OpenDirectoryFlags(Architecture architecture) => architecture switch
    {
        Architecture.X64 or Architecture.X86 => 0x10000 | 0x20000 | 0x80000,
        Architecture.Arm64 or Architecture.Arm => 0x4000 | 0x8000 | 0x80000,
        _ => throw new PlatformNotSupportedException($"Durable directory sync is unsupported on Linux architecture '{architecture}'.")
    };

    private static void Sync(string path)
    {
        int fd = open(path, OpenDirectoryFlags(RuntimeInformation.ProcessArchitecture));
        if (fd < 0) throw new IOException($"Cannot open Iceberg directory for sync (errno {Marshal.GetLastPInvokeError()}).");
        try
        {
            if (fsync(fd) != 0) throw new IOException($"Cannot sync Iceberg directory (errno {Marshal.GetLastPInvokeError()}).");
        }
        finally { close(fd); }
    }

    internal static void SyncDirectory(string path) => Sync(path);

    [DllImport("libc", SetLastError = true)]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);
    [DllImport("libc", SetLastError = true)]
    private static extern int fsync(int fd);
    [DllImport("libc")]
    private static extern int close(int fd);
}
