using System.Buffers.Binary;
using System.Collections.ObjectModel;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    /// <summary>
    /// Route input into independently owned, bounded Arrow row groups. Partition files survive batch
    /// boundaries until their size/group limit or open-file pressure closes them. Input batches are
    /// released before reading the next batch; fanout, keys, reserved buffers and open files are capped.
    /// </summary>
    public static IReadOnlyList<IcebergDataFile> Write(Relation input, IcebergSchema schema, IcebergPartitionSpec spec,
        string directory, CancellationToken cancellationToken = default, IcebergDataWriteOptions? options = null) =>
        WriteWithDigest(input, schema, spec, directory, cancellationToken, options).Files;

    public static IcebergDataWriteResult WriteWithDigest(Relation input, IcebergSchema schema, IcebergPartitionSpec spec,
        string directory, CancellationToken cancellationToken = default, IcebergDataWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(spec);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        options ??= new(); options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        if (spec.Fields.Count == 0) return WriteWithDigest(input, schema, directory, cancellationToken, options);
        var (arrow, bindings) = Bind(input.Schema, schema);
        var routes = spec.Fields.Select(field => Route(schema, field)).ToArray();
        var names = spec.Fields.ToDictionary(field => field.FieldId, field => field.Name).AsReadOnly();
        var known = new Dictionary<PartitionKey, PartitionBuffer>();
        // The schema and single top-level route are constant for this write. Their primitive values can
        // therefore identify a partition without constructing its encoded key on every row.
        var primitive = routes.Length == 1 && routes[0].Field.Transform == "identity" && routes[0].FieldPath.Length == 1 &&
            routes[0].SourceType is { Name: "boolean" or "int" or "long" or "float" or "double" or "date" or "timestamp" or "timestamptz" }
            ? new Dictionary<PrimitivePartitionKey, PartitionBuffer>() : null;
        bool nested = arrow.FieldsList.Any(field =>
            ArrowValues.IsNested(field.DataType) ||
            (field.DataType is FixedSizeBinaryType and not Decimal128Type) ||
            field.DataType is NullType);
        var widths = nested ? [] : CompactPartitionBuffer.Widths(arrow);
        var fixedWidth = !nested && widths.All(width => width >= 0);
        var addedBytes = new int[bindings.Length];
        var pending = new LinkedList<PartitionBuffer>();
        using var nestedPending = nested ? new NestedPartitionQueue() : null;
        var open = new LinkedList<PartitionBuffer>();
        long keyBytes = 0, bufferedBytes = 0, rows = 0;
        using var digest = StartDigest(schema);
        using var output = new PhysicalWriteSession(arrow, bindings, directory, options, cancellationToken);
        foreach (var batch in input.Read(cancellationToken))
        {
            using var owner = new BatchOwner(batch);
            cancellationToken.ThrowIfCancellationRequested();
            ValidateBatch(batch, input.Schema);
            var rowSizes = nested ? new long[Math.Min(options.RowGroupRows, batch.Length)] : null;
            for (var offset = 0; offset < batch.Length;)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = GroupLength(batch, bindings, offset, options, cancellationToken, rowSizes);
                using var normalized = Normalize(owner, arrow, bindings, offset, count, cancellationToken);
                FileMetrics.HashRows(normalized, bindings, digest, cancellationToken);
                var fixedRowBytes = fixedWidth && normalized.Arrays.All(column => column.NullCount == 0)
                    ? widths.Sum(width => width == 16 ? 24L : 16L) : 0;
                var groups = new Dictionary<PartitionBuffer, List<int>>();
                for (var row = 0; row < count; row++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var primitiveKey = primitive is null ? default : PrimitivePartitionKey.Read(normalized.Column(routes[0].FieldPath[0]), row);
                    var key = primitive is null ? Key(normalized, row, routes) : null;
                    if (!(primitive is null ? known.TryGetValue(key!, out var retained) : primitive.TryGetValue(primitiveKey, out retained)))
                    {
                        key ??= Key(normalized, row, routes);
                        var retainedKeyBytes = checked(key.BytesRetained + (primitive is null ? 0 : 64));
                        if (known.Count >= options.MaxPartitions || retainedKeyBytes > options.MaxPartitionKeyBytes - keyBytes)
                            throw new InvalidDataException("Iceberg partition fanout or retained key bytes exceed the writer limit.");
                        retained = new PartitionBuffer(key);
                        known.Add(key, retained); keyBytes += retainedKeyBytes;
                        primitive?.Add(primitiveKey, retained);
                    }
                    if (!groups.TryGetValue(retained, out var indices)) groups.Add(retained, indices = new());
                    indices.Add(row);
                }
                foreach (var group in groups)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var indices = group.Value.ToArray();
                    var state = group.Key;
                    if (nested)
                    {
                        // Large groups can go straight to Parquet. Small groups own gathered
                        // buffers so even a one-row input batch can be released immediately.
                        if (indices.Length >= Math.Min(8192, options.RowGroupRows))
                        {
                            Flush(state);
                            if (indices.Length == count) WriteGroup(state, normalized);
                            else
                            {
                                using var direct = Gather(0, indices.Length);
                                WriteGroup(state, direct);
                            }
                        }
                        else
                        {
                            long bytes = 0;
                            foreach (var index in indices) bytes += rowSizes![index];
                            AppendNested(state, Gather(0, indices.Length), bytes);
                        }
                        continue;
                    }
                    for (var first = 0; first < indices.Length;)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        long bytes = 0;
                        var length = 0;
                        var maximum = Math.Min(indices.Length - first, options.RowGroupRows - state.Rows);
                        while (length < maximum)
                        {
                            if ((length & 1023) == 0) cancellationToken.ThrowIfCancellationRequested();
                            var rowBytes = fixedRowBytes == 0 ? NormalizedRowBytes(normalized, indices[first + length]) : fixedRowBytes;
                            if (rowBytes > options.RowGroupBytes - state.LogicalBytes - bytes) break;
                            bytes += rowBytes;
                            length++;
                        }
                        if (length == 0)
                        {
                            if (state.Rows == 0) throw new InvalidDataException("Iceberg input row exceeds the writer's row-group byte limit.");
                            Flush(state); continue;
                        }
                        if (!fixedWidth)
                            CompactPartitionBuffer.Measure(normalized, widths, indices.AsSpan(first, length), addedBytes, cancellationToken);
                        // Charge the entire replacement while growing, so the old and new
                        // buffers can coexist during the copy without exceeding the quota.
                        var allocation = CompactAllocation();
                        while (pending.First is { } oldest && allocation > options.MaxBufferedBytes - bufferedBytes)
                        {
                            Flush(oldest.Value);
                            allocation = CompactAllocation();
                        }
                        if (allocation > options.MaxBufferedBytes)
                        {
                            // An oversized owner is gathered and written synchronously,
                            // retaining no input or pending Arrow buffers.
                            Flush(state);
                            using var direct = Gather(first, length);
                            WriteGroup(state, direct);
                        }
                        else
                        {
                            if (allocation != 0)
                            {
                                var compact = new CompactPartitionBuffer(widths, state.Rows + length, options.RowGroupRows, addedBytes, state.Compact);
                                bufferedBytes -= state.RetainedBytes;
                                state.RetainedBytes = allocation;
                                bufferedBytes += state.RetainedBytes;
                                state.Compact = compact;
                            }
                            state.Compact!.Append(normalized, indices.AsSpan(first, length), cancellationToken);
                            state.Rows += length;
                            state.LogicalBytes += bytes;
                            state.PendingNode ??= pending.AddLast(state);
                            if (state.Rows >= options.RowGroupRows || state.LogicalBytes >= options.RowGroupBytes)
                                Flush(state);
                        }
                        first += length;

                        long CompactAllocation() => CompactPartitionBuffer.Allocation(widths, state.Rows + length,
                            options.RowGroupRows, addedBytes, state.Compact);
                    }
                    RecordBatch Gather(int first, int length) => BatchViews.Build(arrow, length,
                        column => ArrowValues.Gather(normalized.Column(column), indices.AsSpan(first, length), cancellationToken));
                }
                rows = checked(rows + count);
                offset += count;
            }
        }
        // Finish open nested files before a cold key can evict a file that still has
        // buffered rows. Closing a partition here never changes its logical row order.
        if (nested)
            while (open.First is { } current)
            {
                Flush(current.Value);
                Close(current.Value);
            }
        // Drain remaining partitions in first-seen order.
        foreach (var state in known.Values) { Flush(state); Close(state); }
        cancellationToken.ThrowIfCancellationRequested();
        var result = new IcebergDataWriteResult(output.Files.AsReadOnly(), FinishDigest(digest, rows), rows);
        output.Succeeded = true;
        return result;

        void AppendNested(PartitionBuffer state, RecordBatch chunk, long bytes)
        {
            bool retained = false;
            try
            {
                if (chunk.Length > options.RowGroupRows - state.Rows || bytes > options.RowGroupBytes - state.LogicalBytes)
                    Flush(state);
                var charge = NestedBufferBytes(chunk);
                if (charge > options.MaxBufferedBytes)
                {
                    Flush(state);
                    WriteGroup(state, chunk);
                    return;
                }
                while (charge > options.MaxBufferedBytes - bufferedBytes)
                    Flush(nestedPending!.Largest);
                nestedPending!.Track(state, state.RetainedBytes + charge);
                (state.Chunks ??= []).Add(chunk);
                retained = true;
                bufferedBytes += charge;
                state.RetainedBytes += charge;
                state.Rows += chunk.Length;
                state.LogicalBytes += bytes;
                if (state.Rows == options.RowGroupRows || state.LogicalBytes == options.RowGroupBytes)
                    Flush(state);
            }
            finally { if (!retained) chunk.Dispose(); }
        }

        void Flush(PartitionBuffer state)
        {
            if (state.Rows == 0) return;
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                if (state.Chunks is { } chunks)
                {
                    WriteGroup(state, chunks[0]);
                    return;
                }
                using var batch = state.Compact!.Batch(arrow);
                WriteGroup(state, batch);
            }
            finally
            {
                state.DisposeChunks();
                state.Compact = null;
                bufferedBytes -= state.RetainedBytes;
                state.Rows = 0; state.LogicalBytes = state.RetainedBytes = 0;
                if (nestedPending is not null) nestedPending.Remove(state);
                else if (state.PendingNode is { } node) pending.Remove(node);
                state.PendingNode = null;
            }
        }

        void WriteGroup(PartitionBuffer state, RecordBatch batch)
        {
            if (state.File is null)
            {
                if (open.Count >= options.MaxOpenFiles) Close(open.First!.Value);
                state.File = output.Open();
            }
            if (state.OpenNode is { } node) open.Remove(node);
            state.OpenNode = open.AddLast(state);
            if (state.Chunks is { Count: > 1 } chunks) output.AppendChunks(state.File, chunks, state.Rows);
            else output.Append(state.File, batch);
            if (state.File.ShouldRoll(options)) Close(state);
        }

        void Close(PartitionBuffer state)
        {
            if (state.File is null) return;
            output.Finish(state.File, state.Key.Values, names);
            state.File = null;
            open.Remove(state.OpenNode!);
            state.OpenNode = null;
        }
    }

    private static long NormalizedRowBytes(RecordBatch batch, int row)
    {
        long bytes = 0;
        foreach (var column in batch.Arrays)
            bytes = checked(bytes + 8L + (column.IsNull(row) ? 0 : column is BinaryArray data ? data.GetBytes(row).Length :
                column is FixedSizeBinaryArray fb ? ((FixedSizeBinaryType)fb.Data.DataType).ByteWidth :
                column.Data.DataType is Decimal128Type ? 16 : 8));
        return bytes;
    }

    // Charge gathered Arrow buffers recursively plus conservative per-array framing
    // for wrappers, alignment, offsets, and references retained by the chunk list.
    private static long NestedBufferBytes(RecordBatch chunk)
    {
        long bytes = 512;
        foreach (var column in chunk.Arrays) Add(column.Data);
        return bytes;

        void Add(ArrayData data)
        {
            bytes = checked(bytes + 1024);
            foreach (var buffer in data.Buffers) bytes = checked(bytes + buffer.Length);
            if (data.Children is { } children) foreach (var child in children) Add(child);
        }
    }

    private sealed class PartitionBuffer(PartitionKey key)
    {
        internal PartitionKey Key { get; } = key;
        internal CompactPartitionBuffer? Compact { get; set; }
        internal List<RecordBatch>? Chunks { get; set; }
        internal void DisposeChunks()
        {
            if (Chunks is null) return;
            foreach (var chunk in Chunks) chunk.Dispose();
            Chunks = null;
        }
        internal int Rows { get; set; }
        internal long LogicalBytes { get; set; }
        internal long RetainedBytes { get; set; }
        internal PhysicalFile? File { get; set; }
        internal int PendingBucket { get; set; }
        internal LinkedListNode<PartitionBuffer>? PendingNode { get; set; }
        internal LinkedListNode<PartitionBuffer>? OpenNode { get; set; }
    }

    private sealed record PartitionRoute(IcebergPartitionField Field, int[] FieldPath, IcebergPrimitiveType? SourceType, string ResultType);

    private static PartitionRoute Route(IcebergSchema schema, IcebergPartitionField field)
    {
        if (field.Name.Length == 0 || !(char.IsAsciiLetter(field.Name[0]) || field.Name[0] == '_') ||
            field.Name.Any(character => !(char.IsAsciiLetterOrDigit(character) || character == '_')))
            throw new NotSupportedException("Partition field names must be Avro-compatible identifiers.");
        if (field.Transform == "void")
            return new(field, [], null, "int");
        if (!TryFindFieldPath(schema.Fields, field.SourceId, out int[] path, out IcebergPrimitiveType? type))
            throw new NotSupportedException("Partitioned writes require existing primitive source fields (top-level or nested struct).");
        _ = IcebergTransforms.Apply(field.Transform, type!.Name, null);
        var result = field.Transform is "year" or "month" or "hour" || field.Transform.StartsWith("bucket[", StringComparison.Ordinal)
            ? "int" : field.Transform == "day" ? "date" : type.Name;
        return new(field, path, type, result);
    }

    private static bool TryFindFieldPath(IReadOnlyList<IcebergNestedField> fields, int targetId, out int[] path, out IcebergPrimitiveType? primitive)
    {
        for (int i = 0; i < fields.Count; i++)
        {
            var f = fields[i];
            if (f.Id == targetId)
            {
                if (f.Type is IcebergPrimitiveType pt)
                {
                    path = [i];
                    primitive = pt;
                    return true;
                }
                path = [];
                primitive = null;
                return false;
            }
            if (f.Type is IcebergStructType st && TryFindFieldPath(st.Fields, targetId, out int[] childPath, out primitive))
            {
                path = new int[childPath.Length + 1];
                path[0] = i;
                System.Array.Copy(childPath, 0, path, 1, childPath.Length);
                return true;
            }
        }
        path = [];
        primitive = null;
        return false;
    }

    private static object? ReadPartitionSourceValue(RecordBatch batch, int row, int[] fieldPath, IcebergPrimitiveType sourceType)
    {
        IArrowArray current = batch.Column(fieldPath[0]);
        for (int depth = 1; depth < fieldPath.Length; depth++)
        {
            if (current.IsNull(row)) return null;
            current = ((StructArray)current).Fields[fieldPath[depth]];
        }
        if (current.IsNull(row)) return null;
        if (current is StringArray text) return IcebergSingleValue.Decode("string", text.GetBytes(row));
        if (current is BinaryArray bin) return bin.GetBytes(row).ToArray();
        if (current is FixedSizeBinaryArray fb and not Decimal128Array)
            return sourceType.Name == "uuid" ? new Guid(fb.GetBytes(row), bigEndian: true) : fb.GetBytes(row).ToArray();
        object? value = ArrowValues.Get(current, row);
        if (value is Int128 coefficient && current.Data.DataType is Decimal128Type number)
            return new IcebergDecimal((BigInteger)coefficient, number.Scale);
        return value;
    }

    private static PartitionKey Key(RecordBatch batch, int row, PartitionRoute[] routes)
    {
        using var encoded = new MemoryStream();
        var values = new Dictionary<int, object?>();
        long retained = 128;
        Span<byte> frame = stackalloc byte[4];
        foreach (var route in routes)
        {
            object? transformed;
            if (route.Field.Transform == "void")
            {
                transformed = null;
            }
            else
            {
                object? value = ReadPartitionSourceValue(batch, row, route.FieldPath, route.SourceType!);
                transformed = IcebergTransforms.Apply(route.Field.Transform, route.SourceType!.Name, value);
            }
            BinaryPrimitives.WriteInt32LittleEndian(frame, route.Field.FieldId); encoded.Write(frame);
            encoded.WriteByte(transformed is null ? (byte)0 : (byte)1);
            if (transformed is not null)
            {
                var bytes = IcebergSingleValue.Encode(route.ResultType, transformed);
                BinaryPrimitives.WriteInt32LittleEndian(frame, bytes.Length); encoded.Write(frame); encoded.Write(bytes);
                // Avro represents decimal partition values by their unscaled big-endian bytes.
                if (transformed is IcebergDecimal) transformed = bytes;
                else if (transformed is float single && float.IsNaN(single)) transformed = BitConverter.Int32BitsToSingle(0x7fc00000);
                else if (transformed is double floating && double.IsNaN(floating)) transformed = BitConverter.Int64BitsToDouble(0x7ff8000000000000);
            }
            values.Add(route.Field.FieldId, transformed);
            retained = checked(retained + 96 + (transformed switch { string retainedText => 24L + retainedText.Length * 2L, byte[] retainedBytes => 24L + retainedBytes.Length, _ => 24L }));
        }
        var identity = encoded.ToArray();
        return new(identity, new ReadOnlyDictionary<int, object?>(values), checked(retained + identity.Length));
    }

    private sealed class PartitionKey(byte[] bytes, IReadOnlyDictionary<int, object?> values, long bytesRetained) : IEquatable<PartitionKey>
    {
        internal IReadOnlyDictionary<int, object?> Values { get; } = values;
        internal long BytesRetained { get; } = bytesRetained;
        public bool Equals(PartitionKey? other) => other is not null && bytes.AsSpan().SequenceEqual(other.Bytes);
        private byte[] Bytes => bytes;
        public override bool Equals(object? obj) => obj is PartitionKey other && Equals(other);
        public override int GetHashCode()
        {
            var hash = new HashCode();
            foreach (var value in bytes) hash.Add(value);
            return hash.ToHashCode();
        }
    }
}
