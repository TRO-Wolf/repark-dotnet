using System.Collections.Concurrent;

namespace QEngine.Iceberg;

/// <summary>FileIO capable of reading an exact byte slice without downloading the entire object.</summary>
public interface IIcebergRangeFileIO : IIcebergFileIO
{
    ValueTask<byte[]> ReadByteRangeAsync(string location, long offset, int length, CancellationToken cancellationToken = default);
}

/// <summary>One execution's local Parquet leases. Dispose after every reader using these paths closes.</summary>
public interface IIcebergLocalReadSession : IDisposable
{
    string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default);
    void Release(string location) { }
}

/// <summary>Optional extension for authorized FileIO implementations that can lease local Parquet paths.</summary>
public interface IIcebergLocalReadSource : IIcebergFileIO
{
    IIcebergLocalReadSession CreateReadSession();
}

/// <summary>Creates an execution-scoped resolver without fetching data at schema binding time.</summary>
public static class IcebergReadSession
{
    public static IIcebergLocalReadSession Create(IIcebergFileIO files)
    {
        ArgumentNullException.ThrowIfNull(files);
        return files switch
        {
            IIcebergLocalReadSource source => source.CreateReadSession(),
            IcebergLocalFileIO local => new Local(local),
            IcebergS3FileIO remote => new Remote(remote),
            _ => throw new NotSupportedException("This FileIO does not supply authorized local Parquet read leases.")
        };
    }

    private sealed class Local(IcebergLocalFileIO files) : IIcebergLocalReadSession
    {
        private bool disposed;
        public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentOutOfRangeException.ThrowIfNegative(expectedLength);
            string path = files.Resolve(location);
            if (new FileInfo(path).Length != expectedLength) throw new InvalidDataException("Iceberg file length differs from the manifest.");
            return path;
        }
        public void Dispose() => disposed = true;
    }

    /// <summary>Single-consumer execution cache; the owning S3 FileIO admits aggregate staging bytes/files.</summary>
    private sealed class Remote(IcebergS3FileIO files) : IIcebergRangeReadSession, IIcebergStreamReadSession, IIcebergReadTransferStatistics
    {
        private readonly Dictionary<string, IcebergS3FileIO.ProjectedStage> leases = new(StringComparer.Ordinal);
        private readonly Dictionary<string, (IcebergS3ObjectIdentity Identity, ConcurrentDictionary<string, Lazy<Task<byte[]>>> Inflight)> streamed = new(StringComparer.Ordinal);
        private readonly IcebergReadTransfer initialTransfer = files.Transfer;
        private bool disposed;
        private long objectBytes, fetchedBytes, getRequests;
        private bool usedStreaming;
        public IcebergReadTransfer Transfer
        {
            get
            {
                if (!usedStreaming) return new(objectBytes, fetchedBytes, getRequests);
                var now = files.Transfer;
                return new(objectBytes, Math.Max(fetchedBytes, now.FetchedBytes - initialTransfer.FetchedBytes),
                    Math.Max(getRequests, now.GetRequests - initialTransfer.GetRequests));
            }
        }
        public bool TryOpenCachedStream(string location, long expectedLength, out Func<Stream> streamFactory, CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentOutOfRangeException.ThrowIfNegative(expectedLength);
            if (files.RemoteCache is not { IsEnabled: true } cache)
            {
                streamFactory = null!;
                return false;
            }
            if (!streamed.TryGetValue(location, out var entry))
            {
                var identity = files.InspectAsync(location, cancellationToken).AsTask().GetAwaiter().GetResult();
                if (identity.Length != expectedLength) throw new InvalidDataException("S3 object length differs from the Iceberg manifest.");
                entry = (identity, new ConcurrentDictionary<string, Lazy<Task<byte[]>>>(StringComparer.Ordinal));
                streamed.Add(location, entry);
                objectBytes += identity.Length;
                usedStreaming = true;
            }
            else if (entry.Identity.Length != expectedLength)
            {
                throw new InvalidDataException("Conflicting Iceberg manifest lengths for a streamed object.");
            }
            int blockSize = cache.Options.BlockSizeBytes;
            var capturedId = entry.Identity;
            var capturedInflight = entry.Inflight;
            string scope = files.StorageScope;
            streamFactory = () => new IcebergCachedS3Stream(files, capturedId, cache, scope, blockSize, capturedInflight, cancellationToken);
            return true;
        }
        public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentOutOfRangeException.ThrowIfNegative(expectedLength);
            if (leases.TryGetValue(location, out var found))
            {
                if (found.File.Identity.Length != expectedLength || new FileInfo(found.File.Path).Length != expectedLength)
                    throw new InvalidDataException("Conflicting Iceberg manifest lengths for a staged object.");
                if (found.Plan is not null) throw new InvalidDataException("A full read cannot use omitted Iceberg Parquet pages.");
                return found.File.Path;
            }
            var identity = files.InspectAsync(location, cancellationToken).AsTask().GetAwaiter().GetResult();
            if (identity.Length != expectedLength) throw new InvalidDataException("S3 object length differs from the Iceberg manifest.");
            var before = files.Transfer;
            IcebergS3StagedFile staged;
            try { staged = files.StageAsync(identity, cancellationToken).AsTask().GetAwaiter().GetResult(); }
            finally { Record(identity.Length, before); }
            try { leases.Add(location, new(staged, null, [new(0, identity.Length)])); }
            catch { staged.Dispose(); throw; }
            return staged.Path;
        }
        public IcebergLocalReadFile ResolveProjected(string location, long expectedLength,
            Func<string, CancellationToken, IcebergSparseReadPlan> planner, CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            cancellationToken.ThrowIfCancellationRequested();
            if (leases.TryGetValue(location, out var found))
            {
                if (found.File.Identity.Length != expectedLength) throw new InvalidDataException("Conflicting Iceberg manifest lengths.");
                if (found.Plan is null) return new(found.File.Path, null);
                var desired = planner(found.File.Path, cancellationToken);
                if (desired.Ranges.Any(range => !found.Available.Any(available => available.Offset <= range.Offset && available.End >= range.End)))
                    throw new InvalidDataException("A changed scan cannot read omitted Iceberg Parquet ranges.");
                return new(found.File.Path, desired.OmittedRowGroups);
            }
            var identity = files.InspectAsync(location, cancellationToken).AsTask().GetAwaiter().GetResult();
            if (identity.Length != expectedLength) throw new InvalidDataException("S3 object length differs from the Iceberg manifest.");
            var before = files.Transfer;
            IcebergS3FileIO.ProjectedStage staged;
            try { staged = files.StageProjectedAsync(identity, planner, cancellationToken).AsTask().GetAwaiter().GetResult(); }
            finally { Record(identity.Length, before); }
            try { leases.Add(location, staged); } catch { staged.File.Dispose(); throw; }
            return new(staged.File.Path, staged.Plan?.OmittedRowGroups);
        }
        public void Release(string location)
        {
            if (disposed) return;
            streamed.Remove(location);
            if (!leases.Remove(location, out var lease)) return;
            lease.File.Dispose();
        }
        private void Record(long size, IcebergReadTransfer before)
        {
            var after = files.Transfer;
            objectBytes += size; fetchedBytes += after.FetchedBytes - before.FetchedBytes; getRequests += after.GetRequests - before.GetRequests;
        }
        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            List<Exception>? errors = null;
            foreach (var lease in leases.Values)
            {
                try { lease.File.Dispose(); }
                catch (Exception error) { (errors ??= []).Add(error); }
            }
            leases.Clear();
            if (errors is not null) throw new AggregateException("One or more Iceberg staged files could not be released.", errors);
        }
    }
}
