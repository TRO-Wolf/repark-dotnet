using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace QEngine.Cli;

// Console.OpenStandardOutput can silently swallow broken-pipe errors. Worker mode
// needs to detect transport failure so a disconnected caller cannot leave it idle.
internal static class WorkerStandardIO
{
    private const int StdInputHandle = -10;
    private const int StdOutputHandle = -11;

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern IntPtr GetStdHandle(int nStdHandle);

    public static FileStream OpenInput() => Open(0, StdInputHandle, FileAccess.Read);
    public static FileStream OpenOutput() => Open(1, StdOutputHandle, FileAccess.Write);

    private static FileStream Open(int fd, int windowsHandle, FileAccess access)
    {
        var handle = new SafeFileHandle(OperatingSystem.IsWindows() ? GetStdHandle(windowsHandle) : new IntPtr(fd),
            ownsHandle: false);
        return new FileStream(handle, access, bufferSize: 0);
    }
}
