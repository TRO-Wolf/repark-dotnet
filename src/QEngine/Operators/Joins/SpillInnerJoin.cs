using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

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

        Relation? Buffered(JoinDecision choice, JoinBuildObserver built)
        {
            if (!options.ArrowJoinSpill || compact) return null;

            // A known large build can still avoid staging boxed rows. The
            // buffer must prove spill from the actual null-free batches.
            if (options.BatchSize < 512 && choice.Right is { ExactRows: true } cost &&
                cost.Rows > options.MaxStateRows) return null;

            // A key-only build without a uniqueness proof must retain every
            // match. Only the proven case above may use a membership set.
            bool keyOnly = options.CompactKeyJoin && rightColumns.Length == 0 && rightKeys is [0];
            bool directSpill = keyOnly || (rightColumns.Length == 1 &&
                right.Schema[rightColumns[0]].DataType is Date32Type or Decimal128Type);
            // Additional payloads use the resident hash table only. On refusal
            // ordinary staging decides whether and how to partition the input.
            if (!directSpill && (rightKeys.Length != 1 || rightColumns.Length == 0 ||
                rightColumns.Any(i => right.Schema[i].DataType is not
                    (Int32Type or Int64Type or Date32Type or Decimal128Type or StringType))))
                return null;

            if (rightKeys.Length == 1)
            {
                if (right.Schema[rightKeys[0]].DataType is Int32Type) return Buffer<int>();
                if (right.Schema[rightKeys[0]].DataType is Int64Type) return Buffer<long>();
            }
            if (options.BatchJoinProbe && rightKeys.Length == 2 &&
                rightKeys.All(key => right.Schema[key].DataType is Int32Type or Int64Type))
                return Buffer<IntegerJoinPair>();
            return null;

            Relation Buffer<TKey>() where TKey : struct, IEquatable<TKey> =>
                BufferedJoin<TKey>(left, right, leftKeys, rightKeys, rightColumns, schema,
                    JoinMode.Inner, options, built, choice.Right is { ExactRows: true } costed ? costed.Rows : null,
                    allowDirectSpill: directSpill);
        }

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var choice = Decide(ct);
            void Built(long rows, int partitions) => QueryResources.Current.RecordSpillJoin(
                choice with { BuildRows = rows, BuildSpilled = partitions > 0, SpillPartitions = partitions });

            if (!choice.BuildLeft)
            {
                var batches = Buffered(choice, Built)?.Read(ct) ??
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
            foreach (var batch in PartitionedJoin(right, left, rightKeys, leftKeys, buildColumns,
                         physical, JoinMode.Inner, options, ct, Built))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length, i =>
                    ArrowArrayFactory.SliceShared(batch.Column(columns[i]), 0, batch.Length), owner);
            }
        }
    }
}
