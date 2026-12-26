using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private enum Ranking { RowNumber, Rank, DenseRank }
    private sealed record WindowGroup(int[] Partition, SortKey[] Order, Dictionary<Ranking, string> Outputs,
        List<OffsetWindowSpec> Offsets, List<FrameSpec> Frames, List<DistributionSpec> Distributions,
        List<IndicatorSpec> Indicators)
    {
        // Row numbers and offsets depend on position alone. Only rank and
        // dense_rank need to compare and retain ORDER BY values across batches.
        internal int[]? PeerColumns() => Outputs.ContainsKey(Ranking.Rank) || Outputs.ContainsKey(Ranking.DenseRank)
            ? Order.Select(key => key.Column).ToArray() : null;
    }

    internal sealed class WindowPlanner(Schema original, HashSet<string> reserved)
    {
        private readonly List<WindowGroup> groups = [];
        private int nextName;

        internal string Add(JsonElement spec)
        {
            string function = RequiredText(spec.GetProperty("fn"));
            bool aggregate = function is "sum" or "avg" or "min" or "max" or "count";
            bool indicator = function == "ta";
            if (!aggregate && !indicator && spec.TryGetProperty("frame", out var frame) &&
                (frame.ValueKind != JsonValueKind.String || frame.GetString() != "rowsUnboundedPrecedingToCurrent"))
                throw new NotSupportedException("Ranking supports only ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.");
            if ((indicator || function is "lag" or "lead" or "ntile" or "percent_rank" or "cume_dist") && spec.TryGetProperty("frame", out _))
                throw new NotSupportedException($"Window function '{function}' does not accept an explicit frame.");
            if (!aggregate && !indicator && function is not ("row_number" or "rank" or "dense_rank" or "lag" or "lead" or "ntile" or "percent_rank" or "cume_dist"))
                throw new NotSupportedException($"Unsupported window function '{function}'.");
            var partition = KeyColumns(original, spec.GetProperty("partition"));
            var order = spec.GetProperty("order").EnumerateArray().Select(key => ReadSortKey(original, key)).ToArray();
            if (!aggregate && !indicator && order.Length == 0) throw new ArgumentException("Windows require ORDER BY.");
            var group = groups.Find(g => g.Partition.AsSpan().SequenceEqual(partition) && g.Order.AsSpan().SequenceEqual(order));
            if (group is null)
            {
                group = new(partition, order, [], [], [], [], []);
                groups.Add(group);
            }
            string name;
            if (indicator)
            {
                var bound = BindIndicator(spec, original, "");
                var existingInd = group.Indicators.Find(c =>
                    ReferenceEquals(c.Def, bound.Def) &&
                    c.InputColumns.AsSpan().SequenceEqual(bound.InputColumns) &&
                    c.Parameters.AsSpan().SequenceEqual(bound.Parameters));
                if (existingInd is not null) return existingInd.Name;
                do { name = $"__repark_window_{nextName++}"; } while (!reserved.Add(name));
                group.Indicators.Add(bound with { OutputField = BuildIndicatorOutputField(bound.Def, name), Name = name });
                return name;
            }
            if (aggregate)
            {
                do { name = $"__repark_window_{nextName++}"; } while (!reserved.Add(name));
                group.Frames.Add(BindFrame(spec, original, order, name));
                return name;
            }
            if (function is "ntile" or "percent_rank" or "cume_dist")
            {
                int buckets = 0;
                if (function == "ntile")
                {
                    if (!spec.TryGetProperty("buckets", out var bEl) || !bEl.TryGetInt32(out buckets) || buckets <= 0)
                        throw new ArgumentOutOfRangeException(nameof(spec), "NTILE requires a positive 32-bit integer bucket count.");
                }
                var distKind = function switch
                {
                    "ntile" => DistributionKind.Ntile,
                    "percent_rank" => DistributionKind.PercentRank,
                    _ => DistributionKind.CumeDist
                };
                var existingDist = group.Distributions.Find(c => c.Kind == distKind && c.Buckets == buckets);
                if (existingDist is not null) return existingDist.Name;
                do { name = $"__repark_window_{nextName++}"; } while (!reserved.Add(name));
                group.Distributions.Add(new(distKind, buckets, name));
                return name;
            }
            if (function is "lag" or "lead")
            {
                int column = Resolve(original, RequiredText(spec.GetProperty("column")));
                int offset = spec.TryGetProperty("offset", out var number) ? number.GetInt32() : 1;
                if (offset == int.MinValue) throw new ArgumentOutOfRangeException(nameof(spec), "Window offset must be in -2147483647..2147483647.");
                long delta = function == "lag" ? -(long)offset : offset;
                object? fallback = OffsetWindowDefault(spec, original[column]);
                var existing = group.Offsets.Find(candidate => candidate.Column == column &&
                    candidate.Delta == delta && ArrowValues.ValueEquals(candidate.Default, fallback));
                if (existing is not null) return existing.Name;
                do { name = $"__repark_window_{nextName++}"; } while (!reserved.Add(name));
                group.Offsets.Add(new(column, delta, fallback, name));
                return name;
            }
            var kind = function switch
            {
                "row_number" => Ranking.RowNumber, "rank" => Ranking.Rank, _ => Ranking.DenseRank
            };
            if (group.Outputs.TryGetValue(kind, out name!)) return name;
            do { name = $"__repark_window_{nextName++}"; } while (!reserved.Add(name));
            group.Outputs.Add(kind, name);
            return name;
        }

        internal Relation Apply(Relation input, EngineOptions options)
        {
            foreach (var group in groups)
            {
                bool sorted = group.Offsets.Count != 0 || group.Outputs.Count != 0;
                if (sorted) input = group.Offsets.Count == 0
                    ? RankWindow(input, group, options) : OffsetWindow(input, group, options);
                if (group.Distributions.Count > 0)
                {
                    input = DistributionWindow(input, group, options, sorted);
                    sorted = true;
                }
                if (group.Indicators.Count > 0)
                {
                    input = IndicatorWindow(input, group, options, sorted);
                    sorted = true;
                }
                if (group.Frames.Count > 0) input = FrameWindow(input, group, options, sorted);
            }
            return input;
        }
    }

    private static Relation RankWindow(Relation input, WindowGroup group, EngineOptions options)
    {
        var partitionOrder = group.Partition.Select(i => new SortKey(i, false)).ToArray();
        var peerColumns = group.PeerColumns();
        var sorted = Sort(input, [..partitionOrder, ..group.Order], options);
        var metrics = group.Outputs.ToArray();
        var schema = new Schema(input.Schema.FieldsList.Concat(metrics.Select(m =>
            new Field(m.Value, Int32Type.Default, false))), input.Schema.Metadata);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Ranking window boundary keys");
            GroupKey previousPartition = default, previousPeer = default;
            long position = 0, rank = 0, dense = 0;
            foreach (var batch in sorted.Read(token))
            {
                using var owner = new BatchOwner(batch);
                if (batch.Length == 0) continue;
                var builders = metrics.Select(_ => new Int32Array.Builder().Reserve(batch.Length)).ToArray();
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    bool newPartition, newPeer;
                    if (row == 0)
                    {
                        newPartition = position == 0 || group.Partition.Length > 0 &&
                            !GroupKey.Read(batch, 0, group.Partition).Equals(previousPartition);
                        newPeer = newPartition || peerColumns is not null &&
                            !GroupKey.Read(batch, 0, peerColumns).Equals(previousPeer);
                    }
                    else
                    {
                        var previous = new RowRef(batch, row - 1);
                        var current = new RowRef(batch, row);
                        newPartition = CompareRows(previous, current, partitionOrder) != 0;
                        newPeer = newPartition || peerColumns is not null && CompareRows(previous, current, group.Order) != 0;
                    }
                    position = newPartition ? 1 : checked(position + 1);
                    if (newPeer)
                    {
                        rank = position;
                        dense = newPartition ? 1 : checked(dense + 1);
                    }
                    for (int i = 0; i < metrics.Length; i++)
                    {
                        long value = metrics[i].Key switch { Ranking.RowNumber => position, Ranking.Rank => rank, _ => dense };
                        builders[i].Append(checked((int)value));
                    }
                }
                // Save only the last partition and peer keys across a batch boundary.
                previousPartition = group.Partition.Length == 0 ? default : GroupKey.Read(batch, batch.Length - 1, group.Partition);
                previousPeer = peerColumns is null ? default : GroupKey.Read(batch, batch.Length - 1, peerColumns);
                memory.Replace(memory.HeldBytes, previousPartition.PayloadBytes + previousPeer.PayloadBytes);
                yield return BatchViews.Build(schema, batch.Length, index => index < batch.ColumnCount
                    ? ArrowArrayFactory.SliceShared(batch.Column(index), 0, batch.Length)
                    : builders[index - batch.ColumnCount].Build(), owner);
            }
        }
    }
}
