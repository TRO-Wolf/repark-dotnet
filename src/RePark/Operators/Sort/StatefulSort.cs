using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly record struct SortKey(int Column, bool Descending, bool? NullsFirst = null)
    {
        // Preserve the existing two-argument constructor used by internal
        // reflection-based sort fixtures and default ordering callers.
        public SortKey(int column, bool descending) : this(column, descending, null) { }
    }

    private static SortKey ReadSortKey(Schema schema, JsonElement key)
    {
        bool? nullsFirst = null;
        if (key.TryGetProperty("nullsFirst", out var placement))
        {
            if (placement.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                throw new ArgumentException("Sort nullsFirst must be a boolean.");
            nullsFirst = placement.GetBoolean();
        }
        int column = Resolve(schema, RequiredText(key.GetProperty("column")));
        if (!ArrowValues.IsKeySupported(schema[column].DataType))
            throw new NotSupportedException("List/map sort keys are not supported.");
        return new(column,
            key.TryGetProperty("descending", out var descending) && descending.GetBoolean(), nullsFirst);
    }

    private static SortKey[] SortKeys(JsonElement node, Schema schema)
    {
        var keys = node.GetProperty("keys").EnumerateArray().Select(key => ReadSortKey(schema, key)).ToArray();
        if (keys.Length == 0)
            throw new ArgumentException("A sort requires at least one key.");
        return keys;
    }

    internal static Relation Sort(JsonElement node, Relation input, EngineOptions options)
        => SortOrdered(input, SortKeys(node, input.Schema), options);

    private static Relation Sort(Relation input, SortKey[] keys, EngineOptions options)
    {
        if (keys.Any(key => !ArrowValues.IsKeySupported(input.Schema[key.Column].DataType)))
            throw new NotSupportedException("List/map sort keys are not supported.");
        return SortOrdered(input, keys, options);
    }

    private static Relation SortOrdered(Relation input, SortKey[] keys, EngineOptions options)
    {
        // Tied keys need no ordinal only when both keys cover the entire row.
        // Make the budget decision inside enumeration, under the query account.
        if (CoversIntegerPair(input.Schema, keys))
            return new Relation(input.Schema, ct =>
            {
                if (!HasPairSortBudget(options))
                    return options.SpillDirectory is null ? Read(ct) : ExternalSort(input, keys, options, ct);
                var sort = new IntegerPairSort(input, keys[0].Column, options, ct)
                {
                    Order = NaturalOrder(keys) ? IntegerPairSort.PairOrder.Natural
                        : new IntegerPairSort.PairOrder(keys[0], keys[1])
                };
                return sort.Read();
            });
        if (options.SpillDirectory is not null)
            return new Relation(input.Schema, ct => ExternalSort(input, keys, options, ct));
        if (CanSortIntegerDecimal(input.Schema, keys))
            return new Relation(input.Schema, ct => SortIntegerDecimal(input, keys, options, ct));
        return new Relation(input.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Sort");
            var ownership = new RetainedSize.BatchTracker();
            var batches = new List<RecordBatch>();
            var rows = new List<RowRef>();
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    if (batch.Length == 0)
                    {
                        batch.Dispose();
                        continue;
                    }
                    batches.Add(batch);
                    GuardState("Sort", (long)rows.Count + batch.Length, options);
                    memory.Reserve(checked(ownership.Add(batch) + 32L * batch.Length));
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        rows.Add(new RowRef(batch, i, rows.Count));
                    }
                }

                int comparisons = 0;
                try
                {
                    rows.Sort((a, b) =>
                    {
                        if ((++comparisons & 2047) == 0)
                            ct.ThrowIfCancellationRequested();
                        int order = CompareRows(a, b, keys);
                        // Preserve stream order on ties, including across Arrow batch boundaries.
                        return order != 0 ? order : a.Ordinal.CompareTo(b.Ordinal);
                    });
                }
                catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
                {
                    // List.Sort wraps comparer exceptions.
                    throw new OperationCanceledException(ct);
                }

                int start = 0;
                while (start < rows.Count)
                {
                    ct.ThrowIfCancellationRequested();
                    int count = Math.Min(options.BatchSize, rows.Count - start);
                    yield return BuildBatch(input.Schema, count, (col, row) => rows[start + row].Get(col));
                    start += count;
                }
            }
            finally
            {
                foreach (var batch in batches)
                    batch.Dispose();
            }
        }
    }

    private static int CompareRows(RowRef a, RowRef b, SortKey[] keys)
    {
        foreach (var key in keys)
        {
            int order = CompareColumn(a, b, key);
            if (order != 0)
                return order;
        }
        return 0;
    }

    private static int CompareSortNulls(bool leftNull, bool rightNull, SortKey key) =>
        leftNull == rightNull ? 0 : leftNull == (key.NullsFirst ?? !key.Descending) ? -1 : 1;

    private static int CompareSortValues(object? left, object? right, SortKey key)
    {
        if (left is null || right is null) return CompareSortNulls(left is null, right is null, key);
        int order = left is long a && right is long b ? a.CompareTo(b)
            : left is string x && right is string y ? ArrowValues.CompareUtf8(x, y)
            : left is int i && right is int j ? i.CompareTo(j)
            : ArrowValues.Compare(left, right);
        return key.Descending ? -Math.Sign(order) : order;
    }

    // Compare Arrow buffers directly on the hot sort path. Null placement is
    // independent of direction; ascending nonnull values place NaN after infinity.
    private static int CompareColumn(RowRef a, RowRef b, SortKey key)
    {
        int column = key.Column;
        var left = a.Batch.Column(column);
        var right = b.Batch.Column(column);
        bool leftNull = left.IsNull(a.Index), rightNull = right.IsNull(b.Index);
        if (leftNull || rightNull)
            return CompareSortNulls(leftNull, rightNull, key);
        int order = left switch
        {
            Int32Array ints => ints.Values[a.Index].CompareTo(((Int32Array)right).Values[b.Index]),
            Int64Array longs => longs.Values[a.Index].CompareTo(((Int64Array)right).Values[b.Index]),
            StringArray strings => strings.GetBytes(a.Index).SequenceCompareTo(((StringArray)right).GetBytes(b.Index)),
            BinaryArray bytes => bytes.GetBytes(a.Index).SequenceCompareTo(((BinaryArray)right).GetBytes(b.Index)),
            FloatArray floats => ArrowValues.CompareDouble(floats.Values[a.Index], ((FloatArray)right).Values[b.Index]),
            DoubleArray doubles => ArrowValues.CompareDouble(doubles.Values[a.Index], ((DoubleArray)right).Values[b.Index]),
            Decimal128Array decimals => DecimalMath.Read(decimals, a.Index)!.Value.CompareTo(
                DecimalMath.Read((Decimal128Array)right, b.Index)!.Value),
            StructArray structure => CompareStructArrays(structure, a.Index, (StructArray)right, b.Index),
            _ => ArrowValues.Compare(a.Get(column)!, b.Get(column)!)
        };
        return key.Descending ? -Math.Sign(order) : order;
    }

    private static int CompareStructArrays(StructArray left, int leftRow, StructArray right, int rightRow)
    {
        int count = left.Fields.Count;
        for (int i = 0; i < count; i++)
        {
            var lf = left.Fields[i];
            var rf = right.Fields[i];
            bool ln = lf.IsNull(leftRow), rn = rf.IsNull(rightRow);
            if (ln && rn) continue;
            if (ln) return -1;
            if (rn) return 1;
            int order = lf switch
            {
                Int32Array ints => ints.Values[leftRow].CompareTo(((Int32Array)rf).Values[rightRow]),
                Int64Array longs => longs.Values[leftRow].CompareTo(((Int64Array)rf).Values[rightRow]),
                StringArray strings => strings.GetBytes(leftRow).SequenceCompareTo(((StringArray)rf).GetBytes(rightRow)),
                BinaryArray bytes => bytes.GetBytes(leftRow).SequenceCompareTo(((BinaryArray)rf).GetBytes(rightRow)),
                Decimal128Array decimals => DecimalMath.Read(decimals, leftRow)!.Value.CompareTo(
                    DecimalMath.Read((Decimal128Array)rf, rightRow)!.Value),
                FixedSizeBinaryArray fx => fx.GetBytes(leftRow).SequenceCompareTo(((FixedSizeBinaryArray)rf).GetBytes(rightRow)),
                DoubleArray doubles => ArrowValues.CompareDouble(doubles.Values[leftRow], ((DoubleArray)rf).Values[rightRow]),
                FloatArray floats => ArrowValues.CompareDouble(floats.Values[leftRow], ((FloatArray)rf).Values[rightRow]),
                StructArray nested => CompareStructArrays(nested, leftRow, (StructArray)rf, rightRow),
                _ => ArrowValues.Compare(ArrowValues.Get(lf, leftRow)!, ArrowValues.Get(rf, rightRow)!)
            };
            if (order != 0) return order;
        }
        return 0;
    }

}
