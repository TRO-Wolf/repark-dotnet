using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace QEngine;

/// <summary>A complete Arrow IPC stream for one hash bucket.</summary>
public sealed record ShufflePartition(int Bucket, long Rows, long Bytes, string File);

/// <summary>Route a relation, in input order, into schema-bearing local Arrow streams.</summary>
public static class HashShuffle
{
    public const int HashVersion = 1;
    public const int MaxBuckets = 256;
    private const int MaxChunkRows = 8192;
    private const int TargetChunkBytes = 4 * 1024 * 1024;

    public static IReadOnlyList<ShufflePartition> Write(Relation input, IReadOnlyList<string> keys,
        int buckets, string directory, long maxOutputBytes, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxOutputBytes);
        if (buckets is < 1 or > MaxBuckets)
            throw new ArgumentOutOfRangeException(nameof(buckets), $"Shuffle fanout must be between 1 and {MaxBuckets}.");
        if (!Path.IsPathFullyQualified(directory) || !Directory.Exists(directory))
            throw new ArgumentException("Shuffle requires an existing absolute output directory.");
        if (Directory.EnumerateFileSystemEntries(directory).Any())
            throw new ArgumentException("Shuffle requires an empty output directory.");

        var hash = new ShuffleHash(input.Schema, keys);
        var outputs = new List<BucketWriter>(buckets);
        var result = new List<ShufflePartition>(buckets);
        using var quota = new ResourceAccount(new ResourceBudget(maxOutputBytes, "maxOutputBytes"), "Shuffle output");
        bool completed = false;
        try
        {
            for (int i = 0; i < buckets; i++)
            {
                token.ThrowIfCancellationRequested();
                outputs.Add(new BucketWriter(directory, i, input.Schema, quota, token));
            }
            var hashes = new ulong[MaxChunkRows];
            var rows = new int[MaxChunkRows];
            var counts = new int[buckets];
            var ends = new int[buckets];
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    if (!ReferenceEquals(input.Schema, batch.Schema) && !QueryEngine.SchemaMatches(input.Schema, batch.Schema))
                        throw new InvalidDataException("Shuffle input batch schema changed after binding.");
                    var strings = batch.Arrays.OfType<StringArray>().ToArray();
                    for (int start = 0; start < batch.Length;)
                    {
                        token.ThrowIfCancellationRequested();
                        int length = ChunkLength(batch, start, strings);
                        hash.Compute(batch, start, hashes.AsSpan(0, length), token);
                        System.Array.Clear(counts);
                        for (int i = 0; i < length; i++)
                        {
                            int bucket = ShuffleHash.Bucket(hashes[i], buckets);
                            counts[bucket]++;
                            hashes[i] = (ulong)bucket;
                        }
                        int position = 0;
                        for (int i = 0; i < buckets; i++)
                        {
                            ends[i] = position;
                            position += counts[i];
                        }
                        // Stable counting sort groups source indices; gather only one bucket at a time.
                        for (int i = 0; i < length; i++) rows[ends[(int)hashes[i]]++] = start + i;
                        for (int i = 0; i < buckets; i++)
                        {
                            int n = counts[i];
                            if (n == 0) continue;
                            token.ThrowIfCancellationRequested();
                            int first = ends[i] - n;
                            if (n == batch.Length) outputs[i].Append(batch);
                            else
                            {
                                bool contiguous = rows[ends[i] - 1] - rows[first] == n - 1;
                                using var part = BatchViews.Build(input.Schema, n,
                                    c => contiguous ? ArrowArrayFactory.SliceShared(batch.Column(c), rows[first], n) :
                                        ArrowValues.Gather(batch.Column(c), rows.AsSpan(first, n), token));
                                outputs[i].Append(part);
                            }
                        }
                        start += length;
                    }
                }
            }
            for (int i = 0; i < outputs.Count; i++)
            {
                token.ThrowIfCancellationRequested();
                result.Add(outputs[i].Finish(i));
            }
            token.ThrowIfCancellationRequested();
            completed = true;
            return result;
        }
        finally
        {
            IOException? closeError = null;
            foreach (var output in outputs)
            {
                try { output.Dispose(); }
                catch (IOException e) { closeError ??= e; }
            }
            if (!completed || closeError is not null)
            {
                foreach (var output in outputs)
                {
                    try { File.Delete(output.Path); }
                    catch (IOException e) { closeError ??= e; }
                }
            }
            if (closeError is not null) throw closeError;
        }
    }

    private static int ChunkLength(RecordBatch batch, int start, StringArray[] strings)
    {
        int remaining = Math.Min(MaxChunkRows, batch.Length - start);
        // The fixed-width estimate includes validity and offsets. One indivisible wide row is a view.
        long fixedBytes = 17L * batch.ColumnCount;
        if (strings.Length == 0) return (int)Math.Min(remaining, Math.Max(1, TargetChunkBytes / Math.Max(1L, fixedBytes)));
        long bytes = 0;
        int count = 0;
        while (count < remaining)
        {
            long size = fixedBytes;
            foreach (var text in strings) size += text.GetBytes(start + count).Length;
            if (count > 0 && bytes + size > TargetChunkBytes) break;
            count++;
            bytes += size;
        }
        return count;
    }

    private sealed class BucketWriter : IDisposable
    {
        internal string Path { get; }
        private readonly FileStream file;
        private readonly ArrowStreamWriter writer;
        private long rows;

        internal BucketWriter(string directory, int bucket, Schema schema, ResourceAccount quota, CancellationToken token)
        {
            Path = System.IO.Path.Combine(directory, FormattableString.Invariant($"bucket-{bucket:D5}.arrows"));
            file = new FileStream(Path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            try
            {
                writer = new ArrowStreamWriter(new QuotaWriteStream(file, quota, token), schema, leaveOpen: false);
                try { writer.WriteStart(); }
                catch { writer.Dispose(); throw; }
            }
            catch
            {
                try { file.Dispose(); }
                finally { File.Delete(Path); }
                throw;
            }
        }

        internal void Append(RecordBatch batch)
        {
            writer.WriteRecordBatch(batch);
            rows = checked(rows + batch.Length);
        }

        internal ShufflePartition Finish(int bucket)
        {
            writer.WriteEnd();
            file.Flush(flushToDisk: true);
            return new ShufflePartition(bucket, rows, file.Length, System.IO.Path.GetFileName(Path));
        }

        public void Dispose()
        {
            try { writer.Dispose(); }
            finally { file.Dispose(); }
        }
    }
}
