namespace RePark.Iceberg;

internal static class ReParkEnv
{
    internal static string? Get(string name) => Get(name, Environment.GetEnvironmentVariable);

    internal static string? Get(string name, Func<string, string?> getter)
    {
        string? value = getter(name);
        if (!string.IsNullOrEmpty(value)) return value;
        if (name.StartsWith("REPARK_", StringComparison.Ordinal))
        {
            string? legacy = getter("QENGINE_" + name["REPARK_".Length..]);
            return string.IsNullOrEmpty(legacy) ? null : legacy;
        }
        return null;
    }
}
