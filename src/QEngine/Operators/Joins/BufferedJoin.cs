using System.Text.Unicode;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // The planner has chosen a right build. Keep the Arrow prefix within
    // the staging allowance while checking hash admission or proving spill.
    // On fallback partitioning consumes the prefix and the live iterator.
    private static Relation BufferedJoin<TKey>(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] rightColumns, Schema schema, JoinMode mode, EngineOptions options,
        JoinBuildObserver? onBuild = null, long? exactBuildRows = null, bool allowDirectSpill = false)
        where TKey : struct, IEquatable<TKey>
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Join build prefix");
            var prefix = new LinkedList<(RecordBatch Batch, long Charge)>();
            IEnumerator<RecordBatch>? source = right.Read(ct).GetEnumerator();
            RecordBatch? pending = null;
            long rows = 0, spillPrefixRows = 0;
            bool stageBuild = false;
            bool canProveSpill = allowDirectSpill;
            BufferedJoinKeyRange? range = null;
            try
            {
                while (source.MoveNext())
                {
                    pending = source.Current;
                    ct.ThrowIfCancellationRequested();
                    if (pending.Length == 0)
                    {
                        pending.Dispose();
                        pending = null;
                        continue;
                    }
                    // Spill planning counts only matching-capable rows. Let
                    // staging handle null keys and preserve its row counts.
                    if (mode == JoinMode.Inner && rightKeys.Any(i => pending.Column(i).NullCount != 0)) break;
                    long total = rows + pending.Length;
                    // Direct writes can produce several IPC pages per batch.
                    // Keep small pages on the existing scalar packing path.
                    if (pending.Length < 512) canProveSpill = false;
                    if (total > options.MaxStateRows)
                    {
                        if (canProveSpill) spillPrefixRows = total;
                        break;
                    }
                    // Count a shared owner again per batch so its reservation
                    // can move to the next operator independently on replay.
                    long charge = checked(new RetainedSize.BatchTracker().Add(pending) + 96);
                    // A narrow projection can keep a much wider parent alive.
                    // Do not pin more bytes than ordinary staging would own.
                    var key = pending.Column(rightKeys[0]);
                    // Use the existing narrow-row bound even for wider payloads.
                    // The full owner charge still has to fit beside the index.
                    int width = rightColumns.Length == 0 ? 1 : 2;
                    long minimumRow = RetainedSize.ReferenceArray(width) + (long)width * RetainedSize.BoxedPrimitiveBytes + 96;
                    // A selective filter may finish with a one-row slice. For a
                    // resident inner build, check all charged owners together.
                    // Direct writers and outer joins keep their per-batch bound.
                    long allowance = mode == JoinMode.Inner && !allowDirectSpill
                        ? minimumRow * total - memory.HeldBytes
                        : minimumRow * (pending.Length - key.NullCount);
                    if (charge > allowance) break;
                    long budget = (memory.AvailableBytes + memory.HeldBytes) / 5;
                    if (32L * options.BatchSize + 48 > budget) break;
                    long room = budget - memory.HeldBytes - charge;
                    long index = checked(total * (HashKeyBytes<TKey>() + JoinPlanner.RowBytes));
                    if (mode == JoinMode.Left && rightKeys.Length == 1 && (range is not null || index > room))
                    {
                        range ??= new BufferedJoinKeyRange(rightKeys[0], memory, ct);
                        if (!range.Fits(total, room, prefix, key)) break;
                    }
                    else if (stageBuild || index > room)
                    {
                        if (!canProveSpill) break;
                        // The resident index no longer fits. Keep the Arrow
                        // prefix within the same allowance until even ordinary
                        // staging has to spill, or fall back on any uncertainty.
                        stageBuild = true;
                        if (spillPrefixRows != 0 || ExceedsStagingLimit(pending, total))
                        {
                            spillPrefixRows = total;
                            // Large builds that already need partitions may fit
                            // the replay index directly. Charge the entire index
                            // and all retained owners at the same time.
                            if (rightColumns.Length == 0 || !options.BatchJoinProbe || total is <= 32_768 or > 1_048_576 ||
                                IndexedPayloadBytes(total) > room) break;
                        }
                        if (room < 0) break;
                    }
                    if (mode == JoinMode.Inner && !ValidBuildStrings(pending, rightColumns, ct)) break;
                    if (!memory.TryReserve(charge)) break;
                    prefix.AddLast((pending, charge));
                    rows += pending.Length;
                    pending = null;
                }
                range?.Release();
                var input = new Relation(right.Schema, Replay);
                if (pending is null && onBuild is not null && TryReservePayloadIndex(out int payloadWidth))
                {
                    resources.RecordBufferedInnerJoin(rows);
                    foreach (var output in ProbePayloadBatches(input.Read(ct), () => left.Read(ct),
                        leftKeys, rightKeys, rightColumns, right.Schema, schema, (int)rows, payloadWidth,
                        options, ct, onBuild, left.ChainFilter)) yield return output;
                }
                else if (!stageBuild && pending is null && rows != 0)
                {
                    if (mode == JoinMode.Left) resources.RecordBufferedLeftJoin(rows);
                    else resources.RecordBufferedInnerJoin(rows);
                    var resident = HashJoin<TKey>(left, input, leftKeys, rightKeys, rightColumns,
                        schema, mode, options, null, static _ => 0, onBuild);
                    foreach (var output in resident.Read(ct)) yield return output;
                }
                else
                {
                    var layout = spillPrefixRows > 0 && pending is not null && exactBuildRows is long buildRows &&
                        buildRows >= spillPrefixRows && rightKeys.Length is 1 or 2 && rightColumns.Length == 1
                        ? JoinPartitionLayout.Choose(pending, rightKeys, rightColumns[0], buildRows, options, memory, ct)
                        : default;
                    foreach (var output in PartitionedJoin(left, input, leftKeys, rightKeys,
                        rightColumns, schema, mode, options, ct, onBuild, spillPrefixRows: spillPrefixRows, layout: layout))
                        yield return output;
                }
            }
            finally
            {
                try { CloseSource(); }
                finally
                {
                    pending?.Dispose();
                    foreach (var entry in prefix) entry.Batch.Dispose();
                }
            }

            bool TryReservePayloadIndex(out int width)
            {
                width = 0;
                // Prefer the compact flat payload index for eligible large single-column
                // builds (avoiding Dictionary<TKey, MatchBucket> overhead) as well as
                // complete prefixes that proved scalar staging overflow.
                bool eligibleResident = allowDirectSpill && options.BatchJoinProbe &&
                    rightColumns.Length == 1 && rows is > 32_768 and <= 1_048_576;
                if (rightColumns.Length != 1 || (!eligibleResident && (spillPrefixRows == 0 || spillPrefixRows != rows)))
                    return false;
                width = IndexedPayloadWidth(right.Schema, rightColumns[0]);
                long bytes = IndexedPayloadBytes(rows);
                long budget = (memory.AvailableBytes + memory.HeldBytes) / 5;
                return width != 0 && bytes <= budget - memory.HeldBytes && memory.TryReserve(bytes);
            }

            bool ExceedsStagingLimit(RecordBatch batch, long total)
            {
                // Every key so far is an integer with no nulls. Count the
                // key twice, once in the row and once in the GroupKey. The
                // payload could be null. Use the largest possible allowance,
                // independent of any other active operator. Staging always
                // accepts a first row before deciding whether to spill.
                long row = RetainedSize.ReferenceArray(batch.ColumnCount) +
                    (batch.ColumnCount - rightColumns.Length) * RetainedSize.BoxedPrimitiveBytes;
                long minimum = row + GroupKey.Read(batch, 0, rightKeys).PayloadBytes + 96;
                return total > 1 && total > options.MaxMemoryBytes / 5 / minimum;
            }

            void CloseSource()
            {
                var reader = source;
                source = null;
                reader?.Dispose();
            }

            IEnumerable<RecordBatch> Replay(CancellationToken token)
            {
                while (prefix.First is { } node)
                {
                    token.ThrowIfCancellationRequested();
                    var (batch, charge) = node.Value;
                    prefix.RemoveFirst();
                    memory.Release(charge);
                    yield return batch;
                }
                if (pending is { } next)
                {
                    token.ThrowIfCancellationRequested();
                    pending = null;
                    yield return next;
                    while (source!.MoveNext()) yield return source.Current;
                }
                CloseSource();
            }
        }
    }

    // Scalar staging decodes UTF-8, while Arrow gathering copies bytes.
    // Decline malformed values before the switch becomes observable. Check
    // each value separately so a sequence cannot span adjacent strings.
    private static bool ValidBuildStrings(RecordBatch batch, int[] columns, CancellationToken ct)
    {
        foreach (int column in columns)
        {
            if (batch.Column(column) is not StringArray text) continue;
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (text.IsValid(row) && !Utf8.IsValid(text.GetBytes(row))) return false;
            }
        }
        return true;
    }
}
