using System.Text;

namespace QEngine.Iceberg;

internal sealed record AwsProfileData(
    IReadOnlyDictionary<string, string> Values,
    IReadOnlyDictionary<string, string>? SsoSession);

internal static class AwsProfileConfig
{
    private const int MaxConfigBytes = 256 * 1024;

    internal static string ActiveProfile(Func<string, string?> getEnv)
    {
        string? profile = getEnv("AWS_PROFILE") ?? getEnv("AWS_DEFAULT_PROFILE");
        return string.IsNullOrWhiteSpace(profile) ? "default" : profile.Trim();
    }

    internal static string? ResolveRegion(Func<string, string?> getEnv, string? homeDirectory)
    {
        string? envRegion = getEnv("AWS_REGION") ?? getEnv("AWS_DEFAULT_REGION");
        if (!string.IsNullOrWhiteSpace(envRegion))
            return envRegion.Trim();
        var profile = LoadProfile(ActiveProfile(getEnv), getEnv, homeDirectory);
        if (profile is not null && profile.Values.TryGetValue("region", out string? region) && !string.IsNullOrWhiteSpace(region))
            return region.Trim();
        return null;
    }

    internal static AwsProfileData? LoadProfile(string profileName, Func<string, string?> getEnv, string? homeDirectory)
    {
        string? home = string.IsNullOrWhiteSpace(homeDirectory)
            ? Environment.GetFolderPath(Environment.SpecialFolder.UserProfile)
            : homeDirectory;
        string? configPath = getEnv("AWS_CONFIG_FILE");
        if (string.IsNullOrWhiteSpace(configPath) && !string.IsNullOrWhiteSpace(home))
            configPath = Path.Combine(home, ".aws", "config");
        string? credsPath = getEnv("AWS_SHARED_CREDENTIALS_FILE");
        if (string.IsNullOrWhiteSpace(credsPath) && !string.IsNullOrWhiteSpace(home))
            credsPath = Path.Combine(home, ".aws", "credentials");

        var configSections = LoadIni(configPath);
        var credsSections = LoadIni(credsPath);

        var merged = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        bool found = false;

        string configSectionName = profileName == "default" ? "default" : "profile " + profileName;
        if (configSections.TryGetValue(configSectionName, out var cfgValues) ||
            (profileName != "default" && configSections.TryGetValue(profileName, out cfgValues)))
        {
            found = true;
            foreach (var (k, v) in cfgValues) merged[k] = v;
        }
        if (credsSections.TryGetValue(profileName, out var credValues))
        {
            found = true;
            foreach (var (k, v) in credValues) merged[k] = v;
        }
        if (!found) return null;

        IReadOnlyDictionary<string, string>? ssoSession = null;
        if (merged.TryGetValue("sso_session", out string? sessionName) && !string.IsNullOrWhiteSpace(sessionName) &&
            configSections.TryGetValue("sso-session " + sessionName.Trim(), out var sessionValues))
        {
            ssoSession = sessionValues;
        }
        return new AwsProfileData(merged, ssoSession);
    }

    private static Dictionary<string, Dictionary<string, string>> LoadIni(string? path)
    {
        var sections = new Dictionary<string, Dictionary<string, string>>(StringComparer.Ordinal);
        if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
            return sections;
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        using var ms = new MemoryStream();
        byte[] buf = new byte[4096];
        while (true)
        {
            int read = fs.Read(buf, 0, buf.Length);
            if (read == 0) break;
            if (read > MaxConfigBytes - ms.Length)
                throw new InvalidDataException("AWS configuration file exceeds the 256 KiB limit.");
            ms.Write(buf, 0, read);
        }
        byte[] bytes = ms.ToArray();
        int offset = bytes.Length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF ? 3 : 0;
        string content = Encoding.UTF8.GetString(bytes, offset, bytes.Length - offset);

        Dictionary<string, string>? current = null;
        using var reader = new StringReader(content);
        string? rawLine;
        while ((rawLine = reader.ReadLine()) is not null)
        {
            string line = rawLine.Trim();
            if (line.Length == 0 || line[0] is '#' or ';')
                continue;
            if (line[0] == '[' && line[^1] == ']')
            {
                string header = NormalizeSectionHeader(line[1..^1]);
                if (!sections.TryGetValue(header, out current))
                {
                    current = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                    sections[header] = current;
                }
                continue;
            }
            if (current is null)
                continue;
            // Skip indented sub-property entries (e.g. s3 = \n max_concurrent_requests = 10)
            if (char.IsWhiteSpace(rawLine[0]))
                continue;
            int eq = line.IndexOf('=');
            if (eq <= 0)
                continue;
            string key = line[..eq].Trim();
            string value = StripInlineComment(line[(eq + 1)..]).Trim();
            if (key.Length > 0)
                current[key] = value;
        }
        return sections;
    }

    private static string NormalizeSectionHeader(string text)
    {
        string trimmed = text.Trim();
        int space = trimmed.IndexOfAny([' ', '\t']);
        if (space < 0) return trimmed;
        string prefix = trimmed[..space];
        string rest = trimmed[(space + 1)..].Trim();
        return prefix + " " + rest;
    }

    private static string StripInlineComment(string value)
    {
        char quote = '\0';
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (quote != '\0')
            {
                if (c == quote) quote = '\0';
                continue;
            }
            if (c is '\'' or '"')
            {
                quote = c;
                continue;
            }
            if (c is '#' or ';' && i > 0 && char.IsWhiteSpace(value[i - 1]))
                return value[..i];
        }
        return value;
    }
}
