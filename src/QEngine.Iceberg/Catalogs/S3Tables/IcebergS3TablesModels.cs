using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

public sealed record S3TableBucketArn(string Arn, string Partition, string Region, string AccountId, string BucketName)
{
    private static readonly Regex Pattern = new(
        @"^arn:(?<partition>aws|aws-us-gov|aws-cn):s3tables:(?<region>[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+):(?<account>[0-9]{12}):bucket/(?<bucket>[a-z0-9][a-z0-9-]{1,61}[a-z0-9])$",
        RegexOptions.CultureInvariant);

    public static S3TableBucketArn Parse(string arn)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(arn);
        var match = Pattern.Match(arn);
        if (!match.Success)
            throw new ArgumentException("Invalid AWS S3 Tables bucket ARN.", nameof(arn));
        string partition = match.Groups["partition"].Value;
        string region = match.Groups["region"].Value;
        bool validPartitionRegion = partition switch
        {
            "aws-cn" => region.StartsWith("cn-", StringComparison.Ordinal),
            "aws-us-gov" => region.StartsWith("us-gov-", StringComparison.Ordinal),
            "aws" => !region.StartsWith("cn-", StringComparison.Ordinal) && !region.StartsWith("us-gov-", StringComparison.Ordinal),
            _ => false
        };
        if (!validPartitionRegion)
            throw new ArgumentException("AWS S3 Tables bucket ARN partition does not match its region.", nameof(arn));
        return new(arn, partition, region, match.Groups["account"].Value, match.Groups["bucket"].Value);
    }

    public string DomainSuffix => Partition == "aws-cn" ? "amazonaws.com.cn" : "amazonaws.com";
}

public sealed record IcebergS3TablesOptions(string Region, string TableBucketArn)
{
    public Uri? RestEndpoint { get; init; }
    public Uri? ControlPlaneEndpoint { get; init; }
    public bool AllowLoopbackEndpoint { get; init; }
    public bool UseFips { get; init; }
    public bool RequestVendedCredentials { get; init; } = true;
    public bool AllowImplicitWriteEndpoints { get; init; }
    public int MaxResponseBytes { get; init; } = IcebergTableMetadata.MaxJsonBytes + 64 * 1024;
    public int MaxPages { get; init; } = 1000;
    public int MaxRetries { get; init; } = 4;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    internal IcebergRemoteCache? RemoteCache { get; init; }
    internal string? PrincipalScopeHash { get; init; }

    internal S3TableBucketArn ValidateAndParseArn()
    {
        if (string.IsNullOrEmpty(Region) || !Regex.IsMatch(Region, @"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant))
            throw new ArgumentException("S3 Tables requires a valid AWS region.", nameof(Region));
        var parsed = S3TableBucketArn.Parse(TableBucketArn);
        if (parsed.Region != Region)
            throw new ArgumentException("S3 Tables bucket ARN region does not match the configured region.", nameof(TableBucketArn));
        if (MaxResponseBytes <= 0 || MaxResponseBytes > IcebergTableMetadata.MaxJsonBytes + 1024 * 1024 ||
            MaxPages <= 0 || MaxRetries is < 0 or > 10 ||
            RetryDelay < TimeSpan.Zero || RetryDelay > TimeSpan.FromSeconds(5) ||
            RequestTimeout <= TimeSpan.Zero || RequestTimeout > TimeSpan.FromMinutes(10) || Clock is null)
            throw new ArgumentOutOfRangeException(nameof(IcebergS3TablesOptions));
        return parsed;
    }

    internal Uri ResolveEndpoint(Uri? configured, string defaultPath, S3TableBucketArn parsed)
    {
        string hostPrefix = UseFips ? "s3tables-fips" : "s3tables";
        var uri = configured ?? new Uri($"https://{hostPrefix}.{Region}.{parsed.DomainSuffix}{defaultPath}");
        if (!uri.IsAbsoluteUri || uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0)
            throw new ArgumentException("S3 Tables requires an absolute URI without credentials, query or fragment.");
        bool local = AllowLoopbackEndpoint && uri.IsLoopback && uri.Scheme is "http" or "https";
        string suffix = parsed.DomainSuffix;
        var allowedHosts = new[]
        {
            $"s3tables.{Region}.{suffix}",
            $"s3tables-fips.{Region}.{suffix}",
            $"s3tables.{Region}.api.aws",
            $"s3tables-fips.{Region}.api.aws"
        };
        if (!local && (uri.Scheme != "https" || !uri.IsDefaultPort || !allowedHosts.Contains(uri.DnsSafeHost, StringComparer.Ordinal)))
            throw new ArgumentException("S3 Tables endpoint must match the configured AWS region; loopback requires explicit test admission.");
        return new Uri(uri.AbsoluteUri.TrimEnd('/') + "/");
    }
}

public sealed record S3TableBucketSummary(
    string Arn,
    string Name,
    string OwnerAccountId,
    DateTimeOffset? CreatedAt);

public sealed record S3TablesNamespaceSummary(
    IReadOnlyList<string> Namespace,
    string? OwnerAccountId,
    DateTimeOffset? CreatedAt);

public sealed record S3TablesTableSummary(
    IReadOnlyList<string> Namespace,
    string Name,
    string TableArn,
    string? Type,
    DateTimeOffset? CreatedAt,
    DateTimeOffset? ModifiedAt);

public sealed record S3TablesTableMetadataLocation(
    string VersionToken,
    string? MetadataLocation,
    string? WarehouseLocation);

public sealed record S3TablesMaintenanceJobStatus(
    string JobType,
    string Status,
    DateTimeOffset? LastRunTimestamp,
    string? FailureMessage);

public sealed record S3TablesTableDetails(
    string Name,
    IReadOnlyList<string> Namespace,
    string TableArn,
    string? VersionToken,
    string? MetadataLocation,
    string? WarehouseLocation,
    string? Format,
    DateTimeOffset? CreatedAt,
    DateTimeOffset? ModifiedAt);

public sealed record S3TablesMaintenanceConfiguration(
    string ResourceArn,
    string ConfigurationJson);

public sealed record S3TablesBucketEncryption(
    string SseAlgorithm,
    string? KmsKeyArn);
