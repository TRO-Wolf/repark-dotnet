using System.Runtime.InteropServices;
using System.Text;

namespace QEngine;

internal static class UnicodeCasing
{
    private const int BufferOverflow = 15; // U_BUFFER_OVERFLOW_ERROR
    private const int OldestIcuMajor = 60;
    private const int NewestIcuMajor = 120;

    [UnmanagedFunctionPointer(CallingConvention.Cdecl, CharSet = CharSet.Unicode)]
    private delegate int Transform([Out] char[] destination, int capacity, string source, int length,
        in byte locale, ref int error);

    private static readonly Lazy<(Transform Upper, Transform Lower)?> Icu = new(LoadIcu);

    internal static string Convert(string value, bool upper)
    {
        if (Ascii.IsValid(value) || Icu.Value is not { } casing)
            return upper ? value.ToUpperInvariant() : value.ToLowerInvariant();

        var transform = upper ? casing.Upper : casing.Lower;
        var result = new char[value.Length];
        byte rootLocale = 0;
        int error = 0;
        int length = transform(result, result.Length, value, value.Length, in rootLocale, ref error);
        if (error == BufferOverflow)
        {
            result = new char[length];
            error = 0;
            length = transform(result, result.Length, value, value.Length, in rootLocale, ref error);
        }
        if (error > 0) throw new InvalidOperationException($"ICU case mapping failed with error {error}.");
        return new string(result, 0, length);
    }

    private static (Transform Upper, Transform Lower)? LoadIcu()
    {
        if (!OperatingSystem.IsLinux()) return null;

        // The Linux runtime already depends on system ICU. Distribution runtime
        // packages may only expose the versioned SONAME and entry points.
        if (NativeLibrary.TryLoad("libicuuc.so", out var library))
        {
            if (Resolve(library, "") is { } unversioned) return unversioned;
            for (int version = NewestIcuMajor; version >= OldestIcuMajor; version--)
                if (Resolve(library, $"_{version}") is { } versioned) return versioned;
            NativeLibrary.Free(library);
        }
        for (int version = NewestIcuMajor; version >= OldestIcuMajor; version--)
        {
            if (!NativeLibrary.TryLoad($"libicuuc.so.{version}", out library)) continue;
            if ((Resolve(library, $"_{version}") ?? Resolve(library, "")) is { } versioned) return versioned;
            NativeLibrary.Free(library);
        }
        return null;
    }

    private static (Transform Upper, Transform Lower)? Resolve(nint library, string suffix) =>
        NativeLibrary.TryGetExport(library, "u_strToUpper" + suffix, out var upper) &&
        NativeLibrary.TryGetExport(library, "u_strToLower" + suffix, out var lower)
            ? (Marshal.GetDelegateForFunctionPointer<Transform>(upper),
                Marshal.GetDelegateForFunctionPointer<Transform>(lower))
            : null;
}
