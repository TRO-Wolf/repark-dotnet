using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private delegate void JoinBuildObserver(long rows, int spillPartitions);

    private static Relation SpillInnerJoin(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        int[] rightColumns, Schema schema, EngineOptions options)
    {
        var keys = leftKeys.Select(i => left.Schema[i].Name).ToArray();
        bool compact = options.CompactKeyJoin && options.ArrowJoinSpill && rightColumns.Length == 0 &&
            rightKeys.Length == 1 && right.UniqueKey == rightKeys[0] &&
            right.Schema[0].DataType is Int32Type or Int64Type;
        return new Relation(schema, Read) { PredictJoin = Decide };

        JoinDecision Decide(CancellationToken ct)
        {
            var choice = JoinPlanner.ChooseSpill(left, right, options, ct) with { Keys = keys };
            return compact && !choice.BuildLeft && options.JoinStrategy == JoinStrategy.Auto
                ? choice with { Reason = "unique-key" } : choice;
        }

        Relation? Buffered(Relation probe, Relation build, int[] probeKeys, int[] buildKeys,
            int[] payload, Schema output, JoinCost? estimate, JoinBuildObserver built)
        {
            if (!options.ArrowJoinSpill) return null;

            // A known large build can still avoid staging boxed rows. The
            // buffer must prove spill from the actual null-free batches.
            if (options.BatchSize < 512 && estimate is { ExactRows: true } cost &&
                cost.Rows > options.MaxStateRows) return null;

            // Key-only builds without a uniqueness proof must preserve
            // duplicates. A typed hash table avoids boxing each decimal
            // while still replaying the prefix on an admission failure.
            if (options.BatchJoinProbe && buildKeys.Length == 2 && payload.Length == 0 &&
                IsIntegerDecimalPair(build.Schema, buildKeys))
                return BufferedJoin<IntegerDecimalJoinPair>(probe, build, probeKeys, buildKeys,
                    payload, output, JoinMode.Inner, options, built);
            bool keyOnly = options.CompactKeyJoin && payload.Length == 0 && buildKeys is [0];
            bool directSpill = keyOnly || (payload.Length == 1 &&
                build.Schema[payload[0]].DataType is Date32Type or Decimal128Type);
            // Additional payloads use the resident hash table only. On refusal
            // ordinary staging decides whether and how to partition the input.
            if (!directSpill && (buildKeys.Length != 1 || payload.Length == 0 ||
                payload.Any(i => build.Schema[i].DataType is not
                    (Int32Type or Int64Type or Date32Type or Decimal128Type or StringType))))
                return null;

            if (buildKeys.Length == 1)
            {
                if (build.Schema[buildKeys[0]].DataType is Int32Type) return Buffer<int>();
                if (build.Schema[buildKeys[0]].DataType is Int64Type) return Buffer<long>();
            }
            if (options.BatchJoinProbe && buildKeys.Length == 2 &&
                buildKeys.All(key => build.Schema[key].DataType is Int32Type or Int64Type))
                return Buffer<IntegerJoinPair>();
            return null;

            Relation Buffer<TKey>() where TKey : struct, IEquatable<TKey> =>
                BufferedJoin<TKey>(probe, build, probeKeys, buildKeys, payload, output,
                    JoinMode.Inner, options, built, estimate is { ExactRows: true } costed ? costed.Rows : null,
                    allowDirectSpill: directSpill);
        }

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var choice = Decide(ct);
            void Built(long rows, int partitions) => QueryResources.Current.RecordSpillJoin(
                choice with { BuildRows = rows, BuildSpilled = partitions > 0, SpillPartitions = partitions });

            if (!choice.BuildLeft)
            {
                if (!compact && options.RuntimeJoinFilters && options.BatchJoinProbe && options.ArrowJoinSpill &&
                    options.JoinStrategy == JoinStrategy.Auto && options.MaxStateRows >= 1024 &&
                    choice.Left is { Source: "inner-join" } &&
                    choice.Right is { Source: "parquet-footer" } cost &&
                    rightKeys.Length == 1 && right.Schema[rightKeys[0]].DataType is Int32Type or Int64Type &&
                    // A build-first join can lend a sparse filter to the Parquet reader.
                    // Preserve that opportunity instead of decoding the entire probe.
                    left.ChainFilter?.PayloadLimit is null &&
                    ShouldFilterDimension(right.Schema, rightColumns, cost, options) &&
                    QueryResources.Current.AvailableMemoryBytes >= 32L << 20)
                {
                    foreach (var batch in FilterDimensionBuild(left, right, leftKeys, rightKeys, rightColumns,
                        schema, options, Built, ct)) yield return batch;
                    yield break;
                }
                var buffered = compact ? null : Buffered(left, right, leftKeys, rightKeys,
                    rightColumns, schema, choice.Right, Built);
                var batches = buffered?.Read(ct) ??
                    PartitionedJoin(left, right, leftKeys, rightKeys, rightColumns,
                        schema, JoinMode.Inner, options, ct, Built, compact);
                foreach (var batch in batches) yield return batch;
                yield break;
            }

            // Keep the original left key, including its exact floating-point
            // representation. The right key is only needed to probe the index.
            int rightWidth = right.Schema.FieldsList.Count;
            var buildColumns = Enumerable.Range(0, left.Schema.FieldsList.Count).ToArray();
            var physical = OutputSchema(right.Schema.FieldsList.Concat(left.Schema.FieldsList)
                .Select((f, i) => new Field($"column{i}", f.DataType, f.IsNullable, f.Metadata)));
            int[] columns = [.. buildColumns.Select(i => rightWidth + i), .. rightColumns];
            // The physical build includes the USING key as payload. The ordinary
            // projection below restores logical column order for both readers.
            var swapped = Buffered(right, left, rightKeys, leftKeys, buildColumns, physical, choice.Left, Built);
            var results = swapped?.Read(ct) ?? PartitionedJoin(right, left, rightKeys, leftKeys,
                buildColumns, physical, JoinMode.Inner, options, ct, Built);
            foreach (var batch in results)
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length, i =>
                    ArrowArrayFactory.SliceShared(batch.Column(columns[i]), 0, batch.Length), owner);
            }
        }
    }
}
