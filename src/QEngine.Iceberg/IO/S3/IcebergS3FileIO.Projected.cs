using System.Buffers.Binary;

namespace QEngine.Iceberg;

public sealed partial class IcebergS3FileIO
{
    internal sealed record ProjectedStage(IcebergS3StagedFile File, IcebergSparseReadPlan? Plan, IReadOnlyList<IcebergByteRange> Available);

    internal async ValueTask<ProjectedStage> StageProjectedAsync(IcebergS3ObjectIdentity identity,
        Func<string, CancellationToken, IcebergSparseReadPlan> planFromFooter, CancellationToken token)
    {
        ValidateIdentity(identity);
        token.ThrowIfCancellationRequested();
        EnterOperation();
        try
        {
            // Full staging remains quota-bound. On Windows a sparse-allocation API is not yet qualified.
            if (identity.Length <= 64 * 1024 || OperatingSystem.IsWindows())
                return new(await StageAsync(identity, token).ConfigureAwait(false), null, [new(0, identity.Length)]);
            const int maxFooter = 16 << 20;
            long tailStart = identity.Length - 64 * 1024;
            long reserved = identity.Length - tailStart;
            if (reserved > options.MaxStagedObjectBytes) throw new InvalidDataException("Projected S3 object exceeds its staged object byte limit.");
            ReserveScratch(reserved);
            string path = Path.Combine(scratch, "iceberg-s3-" + Guid.NewGuid().ToString("N") + ".parquet");
            try
            {
                EnsureScratchDirectory();
                await using (var output = new FileStream(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Read, 64 * 1024, FileOptions.Asynchronous | FileOptions.RandomAccess))
                {
                    output.SetLength(identity.Length);
                    // Header is verified from S3 before exposing any path. The literal lets footer-only native readers open the planning file.
                    await RandomAccess.WriteAsync(output.SafeFileHandle, "PAR1"u8.ToArray(), 0, token).ConfigureAwait(false);
                    var cache = options.RemoteCache is { IsEnabled: true } enabledCache ? enabledCache : null;
                    if (cache is not null && cache.TryGetParquetTail(storageScope, identity, out var cachedTail) &&
                        cachedTail.TailStart >= 0 && cachedTail.TailStart + cachedTail.Bytes.Length == identity.Length &&
                        cachedTail.Bytes.Length >= 8)
                    {
                        if (cachedTail.TailStart < tailStart)
                            ReserveExtra(tailStart - cachedTail.TailStart);
                        tailStart = cachedTail.TailStart;
                        await RandomAccess.WriteAsync(output.SafeFileHandle, cachedTail.Bytes, tailStart, token).ConfigureAwait(false);
                    }
                    else
                    {
                        await Copy(tailStart, identity.Length - tailStart).ConfigureAwait(false);
                        output.Position = identity.Length - 8;
                        byte[] end = new byte[8];
                        await output.ReadExactlyAsync(end, token).ConfigureAwait(false);
                        int length = BinaryPrimitives.ReadInt32LittleEndian(end);
                        if (!end.AsSpan(4).SequenceEqual("PAR1"u8) || length <= 0 || length > maxFooter || length > identity.Length - 12)
                            throw new InvalidDataException("Invalid or oversized Parquet footer in pinned S3 object.");
                        long footerStart = identity.Length - 8 - length;
                        if (footerStart < tailStart)
                        {
                            ReserveExtra(tailStart - footerStart);
                            await Copy(footerStart, tailStart - footerStart).ConfigureAwait(false);
                            tailStart = footerStart;
                        }
                        if (cache is not null && identity.Length - tailStart <= int.MaxValue)
                        {
                            byte[] tailCopy = new byte[identity.Length - tailStart];
                            await RandomAccess.ReadAsync(output.SafeFileHandle, tailCopy, tailStart, token).ConfigureAwait(false);
                            cache.SetParquetTail(storageScope, identity, new(tailStart, tailCopy));
                        }
                    }
                    await output.FlushAsync(token).ConfigureAwait(false);
                    var plan = planFromFooter(path, token);
                    var spans = Merge(plan.Ranges.Select(range =>
                    {
                        if (range.Offset < 0 || range.Length <= 0 || range.End > identity.Length)
                            throw new InvalidDataException("Native Parquet planner produced an invalid S3 interval.");
                        return new IcebergByteRange(range.Offset, Math.Max(0, Math.Min(range.End, tailStart) - range.Offset));
                    }).Where(range => range.Length > 0));
                    if (!spans.Any(span => span.Offset == 0 && span.Length >= 4)) throw new InvalidDataException("Sparse Parquet plan omitted its required header.");
                    long spansBytes = spans.Sum(span => span.Length);
                    if (reserved + spansBytes > options.MaxStagedObjectBytes)
                        throw new InvalidDataException("Projected S3 object exceeds its staged object byte limit.");
                    ReserveExtra(spansBytes); // Preflight every data interval before the first page/header GET.
                    using (var pending = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token))
                    {
                        // A fixed worker count bounds both active reads and buffered ranges. Positional writes
                        // allow out-of-order completion without sharing FileStream.Position. The loop cancels
                        // and drains every worker on failure before the staging file and quota are released.
                        await Parallel.ForEachAsync(Chunks(spans), new ParallelOptions
                        {
                            MaxDegreeOfParallelism = options.MaxConcurrentRequests,
                            CancellationToken = pending.Token
                        }, async (range, ct) => await CopyRange(range, ct).ConfigureAwait(false)).ConfigureAwait(false);
                    }
                    output.Position = 0;
                    byte[] magic = new byte[4];
                    await output.ReadExactlyAsync(magic, token).ConfigureAwait(false);
                    if (!magic.AsSpan().SequenceEqual("PAR1"u8)) throw new InvalidDataException("Invalid pinned S3 Parquet header.");
                    token.ThrowIfCancellationRequested(); lifetime.Token.ThrowIfCancellationRequested();
                    var available = Merge(spans.Append(new(tailStart, identity.Length - tailStart)));
                    var file = new IcebergS3StagedFile(path, identity, () => { File.Delete(path); ReleaseScratch(reserved); });
                    return new(file, plan, available);

                    async ValueTask Copy(long start, long count)
                    {
                        foreach (var range in Chunks([new(start, count)]))
                            await CopyRange(range, token).ConfigureAwait(false);
                    }

                    async ValueTask CopyRange(IcebergByteRange range, CancellationToken ct)
                    {
                        byte[] data = await ReadRangeAsync(identity, range.Offset, (int)range.Length, ct).ConfigureAwait(false);
                        await RandomAccess.WriteAsync(output.SafeFileHandle, data, range.Offset, ct).ConfigureAwait(false);
                    }
                }
            }
            catch { File.Delete(path); ReleaseScratch(reserved); throw; }

            void ReserveExtra(long count)
            {
                while (true)
                {
                    long current = Interlocked.Read(ref scratchBytes);
                    if (count > options.MaxScratchBytes - current) throw new InvalidDataException("Projected S3 staging exceeded max_stage_bytes scratch quota.");
                    if (Interlocked.CompareExchange(ref scratchBytes, current + count, current) == current) break;
                }
                reserved = checked(reserved + count);
            }
        }
        finally { ExitOperation(); }
    }

    private IEnumerable<IcebergByteRange> Chunks(IEnumerable<IcebergByteRange> spans)
    {
        foreach (var span in spans)
            for (long offset = span.Offset; offset < span.End;)
            {
                int length = (int)Math.Min(span.End - offset, options.MaxRangeBytes);
                yield return new(offset, length);
                offset += length;
            }
    }

    internal static IReadOnlyList<IcebergByteRange> Merge(IEnumerable<IcebergByteRange> source)
    {
        var result = new List<IcebergByteRange>();
        foreach (var span in source.OrderBy(span => span.Offset))
        {
            if (result.Count > 0 && span.Offset <= result[^1].End)
                result[^1] = new(result[^1].Offset, Math.Max(result[^1].End, span.End) - result[^1].Offset);
            else result.Add(span);
        }
        return result;
    }
}
