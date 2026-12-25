using System.Security.Cryptography;
using System.Text;

namespace QEngine.Iceberg;

public enum IcebergCacheValidationMode
{
    Immutable = 0,
    ETag = 1
}

public sealed record IcebergRemoteCacheOptions(
    bool Enabled = false,
    long MaxMemoryBytes = 256L << 20,
    string? DiskDirectory = null,
    long MaxDiskBytes = 4L << 30,
    int BlockSizeBytes = 2 << 20,
    IcebergCacheValidationMode ValidationMode = IcebergCacheValidationMode.Immutable,
    int CatalogHeadTtlSeconds = 0)
{
    public void Validate()
    {
        if (MaxMemoryBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxMemoryBytes));
        if (MaxDiskBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxDiskBytes));
        if (BlockSizeBytes < (64 << 10) || BlockSizeBytes > (16 << 20))
            throw new ArgumentOutOfRangeException(nameof(BlockSizeBytes));
        if (CatalogHeadTtlSeconds < 0) throw new ArgumentOutOfRangeException(nameof(CatalogHeadTtlSeconds));
    }
}

public sealed record IcebergCacheStats(
    bool Enabled,
    int RamEntries,
    long RamBytes,
    long MaxRamBytes,
    int DiskEntries,
    long DiskBytes,
    long MaxDiskBytes,
    long RamHits,
    long DiskHits,
    long Misses,
    long Evictions,
    long BytesFromRam,
    long BytesFromDisk,
    long BytesFromS3,
    long S3HeadRequests,
    long S3GetRequests,
    long CatalogRequests);

public sealed record IcebergCachedHeadPointer(
    string MetadataLocation,
    string MetadataSha256,
    string TableUuid,
    long? SnapshotId,
    int SchemaId,
    DateTimeOffset ExpiresAt);

public sealed record IcebergCachedMetadata(
    IcebergTableMetadata Metadata,
    int RawLength);

public sealed record IcebergCachedParquetTail(
    long TailStart,
    byte[] Bytes);

internal sealed record IcebergCachedVendedAccess(
    string TableUuid,
    string TableLocation,
    IcebergVendedCredentials? VendedCredentials,
    IReadOnlyDictionary<string, string> Config,
    DateTimeOffset ExpiresAt);

internal interface IIcebergCacheAwareFileIO
{
    IcebergRemoteCache? RemoteCache { get; }
    string StorageScope { get; }
    void AuthorizeLocation(string location);
}

internal interface IIcebergDiskCacheBackend : IDisposable
{
    bool TryRead(string key, out byte[] data);
    void Write(string key, ReadOnlySpan<byte> data);
    void Remove(string key);
    void Clear();
    (int Entries, long Bytes, long MaxBytes) GetDiskStats();
}

/// <summary>
/// Thread-safe, bounded RAM LRU (+ optional persistent disk backend) cache for remote Iceberg metadata,
/// manifests, Parquet footers/blocks, Puffin DVs, REST config, vended access, and opt-in head pointers.
/// Zero credentials or secret values are ever persisted to disk or logged.
/// </summary>
public sealed class IcebergRemoteCache : IDisposable
{
    private sealed record CacheEntry(string Key, object Value, long Bytes, DateTimeOffset? ExpiresAt);

    private readonly Lock gate = new();
    private readonly Dictionary<string, LinkedListNode<CacheEntry>> entries = new(StringComparer.Ordinal);
    private readonly LinkedList<CacheEntry> lru = new();
    private IcebergRemoteCacheOptions options;
    private IIcebergDiskCacheBackend? disk;
    private long ramBytes;
    private long ramHits, diskHits, misses, evictions;
    private long bytesFromRam, bytesFromDisk, bytesFromS3;
    private long s3HeadRequests, s3GetRequests, catalogRequests;
    private bool disposed;

    public IcebergRemoteCache(IcebergRemoteCacheOptions? options = null)
    {
        this.options = options ?? new();
        this.options.Validate();
        if (this.options.Enabled && !string.IsNullOrWhiteSpace(this.options.DiskDirectory))
            disk = new IcebergDiskCache(this.options.DiskDirectory, this.options.MaxDiskBytes);
    }

    public static IcebergRemoteCache CreateFromEnvironment()
    {
        string? enabledEnv = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_CACHE_ENABLED");
        bool enabled = string.Equals(enabledEnv, "1", StringComparison.Ordinal) ||
            string.Equals(enabledEnv, "true", StringComparison.OrdinalIgnoreCase);
        if (!enabled)
            return new IcebergRemoteCache();

        string? diskDir = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_CACHE_ROOT");
        if (!string.IsNullOrWhiteSpace(diskDir))
            IcebergRemoteReadFactory.RequireCacheDirectory(diskDir);

        long maxDisk = IcebergRemoteReadFactory.ReadCacheMaxDiskBytesPolicy();
        long maxMem = ParsePositiveLongEnv("QENGINE_ICEBERG_CACHE_MEMORY_BYTES", 256L << 20);
        int blockSize = (int)Math.Clamp(ParsePositiveLongEnv("QENGINE_ICEBERG_CACHE_BLOCK_BYTES", 2L << 20), 64L << 10, 16L << 20);
        int headTtl = (int)Math.Clamp(ParseNonNegativeLongEnv("QENGINE_ICEBERG_CACHE_HEAD_TTL_SECONDS", 0), 0, 86400);
        var mode = string.Equals(Environment.GetEnvironmentVariable("QENGINE_ICEBERG_CACHE_VALIDATION"), "etag", StringComparison.OrdinalIgnoreCase)
            ? IcebergCacheValidationMode.ETag
            : IcebergCacheValidationMode.Immutable;

        return new IcebergRemoteCache(new IcebergRemoteCacheOptions(
            Enabled: true,
            MaxMemoryBytes: maxMem,
            DiskDirectory: string.IsNullOrWhiteSpace(diskDir) ? null : Path.GetFullPath(diskDir),
            MaxDiskBytes: maxDisk,
            BlockSizeBytes: blockSize,
            ValidationMode: mode,
            CatalogHeadTtlSeconds: headTtl));
    }

    private static long ParsePositiveLongEnv(string name, long fallback)
    {
        string? raw = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrWhiteSpace(raw)) return fallback;
        if (!long.TryParse(raw, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long val) || val <= 0)
            throw new UnauthorizedAccessException($"Invalid process cache setting {name}.");
        return val;
    }

    private static long ParseNonNegativeLongEnv(string name, long fallback)
    {
        string? raw = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrWhiteSpace(raw)) return fallback;
        if (!long.TryParse(raw, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long val) || val < 0)
            throw new UnauthorizedAccessException($"Invalid process cache setting {name}.");
        return val;
    }

    public IcebergRemoteCacheOptions Options
    {
        get { lock (gate) return options; }
    }

    public bool IsEnabled
    {
        get { lock (gate) return options.Enabled && !disposed; }
    }

    internal void Configure(IcebergRemoteCacheOptions next, IIcebergDiskCacheBackend? diskBackend = null)
    {
        ArgumentNullException.ThrowIfNull(next);
        next.Validate();
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            bool dirChanged = !string.Equals(options.DiskDirectory, next.DiskDirectory, StringComparison.Ordinal) ||
                options.MaxDiskBytes != next.MaxDiskBytes || options.Enabled != next.Enabled;
            options = next;
            if (!next.Enabled)
            {
                ClearRamLocked();
                disk?.Dispose();
                disk = null;
                return;
            }
            if (diskBackend is not null)
            {
                disk?.Dispose();
                disk = diskBackend;
            }
            else if (dirChanged)
            {
                disk?.Dispose();
                disk = string.IsNullOrWhiteSpace(next.DiskDirectory)
                    ? null
                    : new IcebergDiskCache(next.DiskDirectory, next.MaxDiskBytes);
            }
            EvictToBudgetLocked();
        }
    }

    internal void AttachDiskBackend(IIcebergDiskCacheBackend backend)
    {
        ArgumentNullException.ThrowIfNull(backend);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            disk?.Dispose();
            disk = backend;
        }
    }

    public static string ScopeHash(params string?[] parts)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var part in parts)
        {
            byte[] utf8 = Encoding.UTF8.GetBytes(part ?? "");
            hash.AppendData(utf8);
            hash.AppendData("\0"u8);
        }
        return Convert.ToHexStringLower(hash.GetHashAndReset().AsSpan(0, 12));
    }

    public void RecordS3Head() => Interlocked.Increment(ref s3HeadRequests);
    public void RecordS3GetRequest() => Interlocked.Increment(ref s3GetRequests);
    public void RecordS3Bytes(long bytes)
    {
        if (bytes > 0) Interlocked.Add(ref bytesFromS3, bytes);
    }
    public void RecordCatalogRequest() => Interlocked.Increment(ref catalogRequests);

    // --- REST /v1/config (5-minute TTL) ---
    internal bool TryGetRestConfig(string endpoint, string? warehouse, string principalScope, out byte[] jsonBytes) =>
        TryGetRam($"cfg:{endpoint}|{warehouse ?? ""}|{principalScope}", out jsonBytes!, countMiss: true);

    internal void SetRestConfig(string endpoint, string? warehouse, string principalScope, byte[] jsonBytes, TimeSpan? ttl = null) =>
        SetRam($"cfg:{endpoint}|{warehouse ?? ""}|{principalScope}", jsonBytes, jsonBytes.Length + 64L,
            DateTimeOffset.UtcNow + (ttl ?? TimeSpan.FromMinutes(5)));

    internal void InvalidateRestConfig(string endpoint, string? warehouse, string principalScope) =>
        RemoveRam($"cfg:{endpoint}|{warehouse ?? ""}|{principalScope}");

    // --- RAM-only Vended Table Credentials (never written to disk) ---
    internal bool TryGetVendedAccess(string catalogScope, IReadOnlyList<string> identifier, string principalScope, out IcebergCachedVendedAccess access) =>
        TryGetRam(VendedKey(catalogScope, identifier, principalScope), out access!, countMiss: false);

    internal void SetVendedAccess(string catalogScope, IReadOnlyList<string> identifier, string principalScope, IcebergCachedVendedAccess access)
    {
        if (access.ExpiresAt <= DateTimeOffset.UtcNow) return;
        SetRam(VendedKey(catalogScope, identifier, principalScope), access, 1024L, access.ExpiresAt);
    }

    internal void InvalidateVendedAccess(string catalogScope, IReadOnlyList<string> identifier, string? principalScope = null)
    {
        string prefix = principalScope is not null
            ? VendedKey(catalogScope, identifier, principalScope)
            : $"vend:{catalogScope}|{string.Join('.', identifier)}|";
        lock (gate)
        {
            if (disposed) return;
            if (principalScope is not null)
            {
                RemoveRamLocked(prefix);
                return;
            }
            var toRemove = new List<string>();
            foreach (var k in entries.Keys)
                if (k.StartsWith(prefix, StringComparison.Ordinal)) toRemove.Add(k);
            foreach (var k in toRemove) RemoveRamLocked(k);
        }
    }

    private static string VendedKey(string catalogScope, IReadOnlyList<string> id, string principalScope) =>
        $"vend:{catalogScope}|{string.Join('.', id)}|{principalScope}";

    // --- Immutable S3 Object Identity (Immutable validation mode only) ---
    public bool TryGetObjectIdentity(string storageScope, string location, out IcebergS3ObjectIdentity identity)
    {
        if (Options.ValidationMode != IcebergCacheValidationMode.Immutable)
        {
            identity = default!;
            return false;
        }
        return TryGetRam($"oid:{storageScope}|{location}", out identity!, countMiss: false);
    }

    public void SetObjectIdentity(string storageScope, string location, IcebergS3ObjectIdentity identity) =>
        SetRam($"oid:{storageScope}|{location}", identity, 128L + location.Length * 2L);

    public void EvictObjectIdentity(string storageScope, string location) =>
        RemoveRam($"oid:{storageScope}|{location}");

    // --- Immutable IcebergTableMetadata (SHA-256 keyed) ---
    public bool TryGetMetadata(string storageScope, string metadataLocation, string metadataSha256, out IcebergCachedMetadata metadata) =>
        TryGetRam($"meta:{storageScope}|{metadataLocation}|{metadataSha256.ToLowerInvariant()}", out metadata!, countMiss: true);

    public void SetMetadata(string storageScope, string metadataLocation, string metadataSha256, IcebergTableMetadata metadata, int rawLength) =>
        SetRam($"meta:{storageScope}|{metadataLocation}|{metadataSha256.ToLowerInvariant()}",
            new IcebergCachedMetadata(metadata, rawLength), Math.Max(1024L, rawLength * 2L));

    // --- Immutable Manifest List (snap-*.avro) ---
    public bool TryGetManifestList(string storageScope, string manifestListPath, out IReadOnlyList<IcebergManifest> manifests) =>
        TryGetRam($"mlist:{storageScope}|{manifestListPath}", out manifests!, countMiss: true);

    public void SetManifestList(string storageScope, string manifestListPath, IReadOnlyList<IcebergManifest> manifests)
    {
        long size = 256L + manifests.Count * 512L;
        SetRam($"mlist:{storageScope}|{manifestListPath}", manifests, size);
    }

    // --- Immutable Manifest Entries (manifest-*.avro) ---
    public bool TryGetManifestEntries(string storageScope, string manifestPath, long manifestLength, out IReadOnlyList<IcebergManifestEntry> items) =>
        TryGetRam($"mentry:{storageScope}|{manifestPath}|{manifestLength}", out items!, countMiss: true);

    public void SetManifestEntries(string storageScope, string manifestPath, long manifestLength, IReadOnlyList<IcebergManifestEntry> items)
    {
        long size = 256L + items.Count * 512L;
        SetRam($"mentry:{storageScope}|{manifestPath}|{manifestLength}", items, size);
    }

    // --- Immutable Parquet Tail / Footer bytes ---
    public bool TryGetParquetTail(string storageScope, IcebergS3ObjectIdentity identity, out IcebergCachedParquetTail tail) =>
        TryGetRam(ParquetTailKey(storageScope, identity), out tail!, countMiss: true);

    public void SetParquetTail(string storageScope, IcebergS3ObjectIdentity identity, IcebergCachedParquetTail tail) =>
        SetRam(ParquetTailKey(storageScope, identity), tail, tail.Bytes.Length + 128L);

    private static string ParquetTailKey(string scope, IcebergS3ObjectIdentity id) =>
        $"pqtail:{scope}|{id.Location}|{id.Length}|{id.ETag}|{id.VersionId ?? ""}";

    // --- Immutable Puffin DV Roaring64Bitmap ---
    public bool TryGetDeletionVector(string storageScope, string puffinPath, long offset, long length, out Roaring64Bitmap bitmap) =>
        TryGetRam($"dv:{storageScope}|{puffinPath}|{offset}|{length}", out bitmap!, countMiss: true);

    public void SetDeletionVector(string storageScope, string puffinPath, long offset, long length, Roaring64Bitmap bitmap) =>
        SetRam($"dv:{storageScope}|{puffinPath}|{offset}|{length}", bitmap, bitmap.EstimatedMemoryBytes + 128L);

    // --- Opt-in Table Head Pointer TTL ---
    public bool TryGetTableHead(string catalogScope, IReadOnlyList<string> identifier, string principalScope, out IcebergCachedHeadPointer head)
    {
        if (Options.CatalogHeadTtlSeconds <= 0)
        {
            head = default!;
            return false;
        }
        return TryGetRam(HeadKey(catalogScope, identifier, principalScope), out head!, countMiss: true);
    }

    public void SetTableHead(string catalogScope, IReadOnlyList<string> identifier, string principalScope, IcebergCachedHeadPointer head)
    {
        int ttl = Options.CatalogHeadTtlSeconds;
        if (ttl <= 0) return;
        SetRam(HeadKey(catalogScope, identifier, principalScope), head, 256L, DateTimeOffset.UtcNow.AddSeconds(ttl));
    }

    public void InvalidateTable(string? catalogScope, IReadOnlyList<string> identifier)
    {
        string tableKey = string.Join('.', identifier);
        lock (gate)
        {
            if (disposed) return;
            var toRemove = new List<string>();
            foreach (var k in entries.Keys)
            {
                if (catalogScope is not null)
                {
                    if (k.StartsWith($"head:{catalogScope}|{tableKey}|", StringComparison.Ordinal) ||
                        k.StartsWith($"vend:{catalogScope}|{tableKey}|", StringComparison.Ordinal))
                        toRemove.Add(k);
                }
                else
                {
                    if ((k.StartsWith("head:", StringComparison.Ordinal) || k.StartsWith("vend:", StringComparison.Ordinal)) &&
                        k.Contains($"|{tableKey}|", StringComparison.Ordinal))
                        toRemove.Add(k);
                }
            }
            foreach (var k in toRemove) RemoveRamLocked(k);
        }
    }

    private static string HeadKey(string catalogScope, IReadOnlyList<string> id, string principalScope) =>
        $"head:{catalogScope}|{string.Join('.', id)}|{principalScope}";

    // --- Unified Byte Blob / Aligned Block (RAM + Persistent Disk Backend) ---
    public bool TryGetBytes(string cacheKey, out byte[] data)
    {
        if (TryGetRam(cacheKey, out data!, countMiss: false))
            return true;

        IIcebergDiskCacheBackend? backend;
        bool enabled;
        lock (gate)
        {
            enabled = options.Enabled && !disposed;
            backend = disk;
        }
        if (enabled && backend is not null && backend.TryRead(cacheKey, out var diskBytes))
        {
            Interlocked.Increment(ref diskHits);
            Interlocked.Add(ref bytesFromDisk, diskBytes.Length);
            SetRam(cacheKey, diskBytes, diskBytes.Length + 64L);
            data = diskBytes;
            return true;
        }

        if (enabled)
            Interlocked.Increment(ref misses);
        data = default!;
        return false;
    }

    public void SetBytes(string cacheKey, byte[] data, bool persistToDisk = true)
    {
        SetRam(cacheKey, data, data.Length + 64L);
        if (!persistToDisk) return;
        IIcebergDiskCacheBackend? backend;
        bool enabled;
        lock (gate)
        {
            enabled = options.Enabled && !disposed;
            backend = disk;
        }
        if (enabled && backend is not null)
            backend.Write(cacheKey, data);
    }

    public void EvictCorruptBytes(string cacheKey)
    {
        RemoveRam(cacheKey);
        IIcebergDiskCacheBackend? backend;
        lock (gate) backend = disk;
        backend?.Remove(cacheKey);
    }

    // --- Core RAM LRU Operations ---
    private bool TryGetRam<T>(string key, out T value, bool countMiss)
    {
        lock (gate)
        {
            if (disposed || !options.Enabled)
            {
                value = default!;
                return false;
            }
            if (!entries.TryGetValue(key, out var node))
            {
                if (countMiss) Interlocked.Increment(ref misses);
                value = default!;
                return false;
            }
            if (node.Value.ExpiresAt is { } exp && DateTimeOffset.UtcNow >= exp)
            {
                RemoveRamLocked(key);
                if (countMiss) Interlocked.Increment(ref misses);
                value = default!;
                return false;
            }
            lru.Remove(node);
            lru.AddFirst(node);
            if (node.Value.Value is T typed)
            {
                Interlocked.Increment(ref ramHits);
                Interlocked.Add(ref bytesFromRam, node.Value.Bytes);
                value = typed;
                return true;
            }
            if (countMiss) Interlocked.Increment(ref misses);
            value = default!;
            return false;
        }
    }

    private void SetRam(string key, object value, long bytes, DateTimeOffset? expiresAt = null)
    {
        lock (gate)
        {
            if (disposed || !options.Enabled) return;
            long maxEntry = Math.Max(4096L, options.MaxMemoryBytes / 2);
            if (bytes > maxEntry) return;
            if (entries.TryGetValue(key, out var existing))
            {
                ramBytes -= existing.Value.Bytes;
                lru.Remove(existing);
                entries.Remove(key);
            }
            var node = new LinkedListNode<CacheEntry>(new CacheEntry(key, value, bytes, expiresAt));
            lru.AddFirst(node);
            entries[key] = node;
            ramBytes += bytes;
            EvictToBudgetLocked();
        }
    }

    private void RemoveRam(string key)
    {
        lock (gate)
        {
            if (!disposed) RemoveRamLocked(key);
        }
    }

    private void RemoveRamLocked(string key)
    {
        if (!entries.Remove(key, out var node)) return;
        ramBytes -= node.Value.Bytes;
        lru.Remove(node);
    }

    private void EvictToBudgetLocked()
    {
        while (ramBytes > options.MaxMemoryBytes && lru.Last is { } victim)
        {
            lru.RemoveLast();
            entries.Remove(victim.Value.Key);
            ramBytes -= victim.Value.Bytes;
            Interlocked.Increment(ref evictions);
        }
    }

    public void Clear()
    {
        lock (gate)
        {
            if (disposed) return;
            ClearRamLocked();
            disk?.Clear();
        }
    }

    private void ClearRamLocked()
    {
        entries.Clear();
        lru.Clear();
        ramBytes = 0;
    }

    public IcebergCacheStats GetStats()
    {
        lock (gate)
        {
            var (dEntries, dBytes, dMax) = disk?.GetDiskStats() ?? (0, 0L, options.MaxDiskBytes);
            return new IcebergCacheStats(
                Enabled: options.Enabled && !disposed,
                RamEntries: entries.Count,
                RamBytes: ramBytes,
                MaxRamBytes: options.MaxMemoryBytes,
                DiskEntries: dEntries,
                DiskBytes: dBytes,
                MaxDiskBytes: dMax,
                RamHits: Interlocked.Read(ref ramHits),
                DiskHits: Interlocked.Read(ref diskHits),
                Misses: Interlocked.Read(ref misses),
                Evictions: Interlocked.Read(ref evictions),
                BytesFromRam: Interlocked.Read(ref bytesFromRam),
                BytesFromDisk: Interlocked.Read(ref bytesFromDisk),
                BytesFromS3: Interlocked.Read(ref bytesFromS3),
                S3HeadRequests: Interlocked.Read(ref s3HeadRequests),
                S3GetRequests: Interlocked.Read(ref s3GetRequests),
                CatalogRequests: Interlocked.Read(ref catalogRequests));
        }
    }

    public void Dispose()
    {
        lock (gate)
        {
            if (disposed) return;
            disposed = true;
            ClearRamLocked();
            disk?.Dispose();
            disk = null;
        }
    }
}
