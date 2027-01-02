using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class JoinPartitions
    {
        // A small probe batch can produce a tiny IPC page per partition.
        // A second spilling join can split every one of those pages again.
        internal bool CanPackProbe() => options.ArrowJoinSpill && options.BatchSize >= 512 &&
            options.MaxStateRows >= 4096 && memory.AvailableBytes >= 4L << 20 &&
            schema.FieldsList.All(f => ArrowValues.IsSupported(f.DataType) && f.DataType is not NullType);

        // Return true only when direct text staging handled every nonempty batch.
        internal bool StagePackedProbe(Relation input, int[] keys, JoinRuntimeFilter? filter, CancellationToken ct,
            bool dateLookup)
        {
            using var retained = QueryResources.Current.MemoryAccount("Join probe packing");
            int limit = Math.Min(4096, Math.Min(options.BatchSize, options.MaxStateRows / 8));
            var pending = new List<RecordBatch>();
            var tracker = new RetainedSize.BatchTracker();
            int rows = 0;
            // Stage date lookup probes across input boundaries while a
            // bounded short-string buffer is available. Avoid concatenating
            // batches only to split them by partition again.
            bool direct = dateLookup && schema.FieldsList.Any(f => f.DataType is StringType);
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    RecordBatch? owned = batch;
                    try
                    {
                        ct.ThrowIfCancellationRequested();
                        if (batch.Length == 0) continue;
                        if (direct)
                        {
                            if (!fixedChecked)
                            {
                                fixedChecked = true;
                                fixedBuffers = FixedPartitionBuffers.TryCreate(schema, keys, Count, options,
                                    memory.HeldBytes + memory.AvailableBytes, allowText: true);
                            }
                            if (fixedBuffers is { } buffers)
                            {
                                if (buffers.CanStage(batch, ct))
                                {
                                    StageArrow(batch, 0, keys, false, filter, ct);
                                    continue;
                                }

                                // Finish all prior rows before the oversized
                                // batch enters the general packing path.
                                buffers.FlushAll(writers, files, ct);
                                buffers.Dispose();
                                fixedBuffers = null;
                            }
                            direct = false;
                        }
                        if (batch.Length > limit - rows) Drain();
                        if (batch.Length <= limit / 2 && TryRetain(batch))
                        {
                            pending.Add(batch);
                            owned = null;
                            rows += batch.Length;
                            if (rows == limit || pending.Count == 64) Drain();
                        }
                        else
                        {
                            Drain();
                            StageArrow(batch, 0, keys, false, filter, ct);
                        }
                    }
                    finally { owned?.Dispose(); }
                }
                Drain();
                CompleteRuns(ct);
                return direct && fixedChecked;
            }
            finally { Release(); }

            bool TryRetain(RecordBatch batch)
            {
                // A slice can pin a much larger parent. Charge that backing
                // store once and separately allow for the contiguous copy of
                // every output column, including duplicate projections.
                long bytes = tracker.Add(batch) + 256;
                foreach (var column in batch.Arrays)
                {
                    bytes += 256;
                    foreach (var buffer in column.Data.Buffers) bytes += 64L + buffer.Length;
                }
                long budget = Math.Min(2L << 20, (retained.HeldBytes + retained.AvailableBytes) / 32);
                return bytes <= budget - retained.HeldBytes && retained.TryReserve(bytes);
            }

            void Drain()
            {
                ct.ThrowIfCancellationRequested();
                if (pending.Count == 1)
                    StageArrow(pending[0], 0, keys, false, filter, ct);
                else if (pending.Count > 1)
                {
                    using var combined = BatchViews.Build(schema, rows, column =>
                        ArrowArrayConcatenator.Concatenate(pending.Select(b => b.Column(column)).ToArray()));
                    StageArrow(combined, 0, keys, false, filter, ct);
                    QueryResources.Current.RecordPackedJoinProbe(rows, pending.Count);
                }
                Release();
                tracker = new();
            }

            void Release()
            {
                foreach (var batch in pending) batch.Dispose();
                pending.Clear();
                rows = 0;
                retained.Release(retained.HeldBytes);
            }
        }
    }
}
