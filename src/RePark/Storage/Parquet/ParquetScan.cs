using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Win32.SafeHandles;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace RePark;

internal static partial class ParquetScan
{
    private enum GroupRead { None, Sliced, Native }

    // A plan may bind the same source first for scope validation or implicit
    // generator names, then for selected leaves. Retain only managed metadata;
    // every execution still opens and validates its own reader.
    internal sealed record PreparedSource(string Path, Schema Schema, SnapshotManifest? Snapshot = null, int StartFragment = 0);

    internal static PreparedSource Prepare(string path)
    {
        path = Path.GetFullPath(path);
        using var reader = new FileReader(path);
        return new(path, reader.Schema);
    }

    internal static PreparedSource PrepareSnapshot(string path, int startFragment, string? expectedDigest)
    {
        var snapshot = SnapshotManifest.Open(path, expectedDigest);
        if (startFragment < 0 || startFragment > snapshot.Fragments.Length)
            throw new ArgumentException("Invalid starting fragment for the snapshot.");
        return new(Path.GetFullPath(path), snapshot.Schema, snapshot, startFragment);
    }

    internal static Relation Bind(PreparedSource source, HashSet<string>? required, JsonElement? predicate, int batchSize,
        int parallelism = 1, bool coalesce = false, bool grouped = false, IcebergFieldSelection? selection = null) =>
        source.Snapshot is { } snapshot
            ? BindSnapshot(snapshot, required, predicate, batchSize, source.StartFragment, parallelism, coalesce, selection)
            : Bind(source.Path, source.Schema, required, predicate, batchSize, null, parallelism, coalesce, grouped, selection);

    internal static Relation Bind(string path, HashSet<string>? required, JsonElement? predicate, int batchSize,
        IcebergParquetFile? iceberg = null, int parallelism = 1, bool coalesce = false, bool grouped = false, IcebergFieldSelection? selection = null)
    {
        path = Path.GetFullPath(path);
        using var metadataReader = new FileReader(path);
        iceberg?.Validate(metadataReader);
        return Bind(path, metadataReader.Schema, required, predicate, batchSize, iceberg, parallelism, coalesce, grouped, selection);
    }

    internal static Relation Bind(Func<Stream> streamFactory, string displayPath, HashSet<string>? required, JsonElement? predicate,
        int batchSize, IcebergParquetFile? iceberg = null, int parallelism = 1, IcebergFieldSelection? selection = null)
    {
        using var metadataReader = new FileReader(streamFactory());
        iceberg?.Validate(metadataReader);
        var fullSchema = metadataReader.Schema;
        var schema = SelectFields(fullSchema, required, iceberg, selection);
        if (iceberg is not null) iceberg.BoundSchema = schema;
        return new(schema, token => ReadStreamedFile(streamFactory, displayPath, schema, required, predicate, batchSize, token,
            expectedFullSchema: selection is null ? null : fullSchema, iceberg: iceberg, selection: selection, parallelism: parallelism));
    }

    private static Relation Bind(string path, Schema fullSchema, HashSet<string>? required, JsonElement? predicate, int batchSize,
        IcebergParquetFile? iceberg, int parallelism, bool coalesce, bool grouped, IcebergFieldSelection? selection)
    {
        var schema = SelectFields(fullSchema, required, iceberg, selection);
        // These scalar shortcuts reopen scans from only root names. Keep nested
        // scans on the ordinary reader, which carries the physical leaf set.
        if (selection is not null) grouped = false;
        if (iceberg is not null) iceberg.BoundSchema = schema;
        return new(schema, token => ReadFile(path, schema, required, predicate, batchSize, token,
            expectedFullSchema: selection is null ? null : fullSchema, iceberg: iceberg, selection: selection,
            parallelism: parallelism, coalesce: coalesce, grouped: grouped ? GroupRead.Sliced : GroupRead.None))
        {
            ReadPayload = predicate is null && iceberg is null && selection is null && !grouped &&
                !coalesce && parallelism > 1 && schema.FieldsList.Count >= 3 &&
                fullSchema.FieldsList.All(field => !ArrowValues.IsNested(field.DataType))
                ? (probe, token) => ReadFile(path, schema, required, null, batchSize, token,
                    parallelism: parallelism, payload: probe) : null,
            ReadGrouped = grouped && iceberg is null && parallelism > 1
                ? token => ReadFile(path, schema, required, predicate, batchSize, token, parallelism: parallelism,
                    coalesce: coalesce, grouped: GroupRead.Native)
                : null,
            Estimate = iceberg is null && selection is null ? Estimate : null,
            KeyRanges = iceberg is null && selection is null ? (ordinal, token) => ReadKeyRanges(path, schema, required, predicate,
                batchSize, parallelism, coalesce, ordinal, token) : null
        };

        RelationEstimate? Estimate(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            try
            {
                using var properties = ReaderProperties.GetDefaultReaderProperties();
                // The final eight bytes locate the footer without prefetching data pages.
                properties.SetFooterReadSize(8);
                using var reader = new FileReader(path, properties);
                token.ThrowIfCancellationRequested();
                var current = reader.Schema;
                if (!QueryEngine.SchemaMatches(schema, SelectFields(current, required))) return null;
                return ParquetEstimates.Read(reader, schema, PhysicalColumns(reader, current, schema), predicate,
                    batchSize, token);
            }
            catch (Exception error) when (error is ParquetException or IOException or UnauthorizedAccessException
                or ArgumentException or NotSupportedException)
            {
                token.ThrowIfCancellationRequested();
                return null;
            }
        }
    }

    internal static Relation ProjectJoinSide(string path, Relation original, HashSet<string> required,
        JsonElement? predicate, EngineOptions options)
    {
        path = Path.GetFullPath(path);
        var schema = SelectFields(original.Schema, required);
        // Preserve the existing build decision and check the complete schema
        // again when opening the file, even for columns that are not decoded.
        return new(schema, token => ReadFile(path, schema, required, predicate, options.BatchSize, token,
            original.Schema, parallelism: options.ParquetParallelism)) { Estimate = original.Estimate };
    }

    internal static Relation BindSnapshot(string path, HashSet<string>? required, JsonElement? predicate, int batchSize,
        int startFragment, string? expectedDigest, int parallelism = 1, bool coalesce = false, IcebergFieldSelection? selection = null) =>
        Bind(PrepareSnapshot(path, startFragment, expectedDigest), required, predicate, batchSize, parallelism, coalesce, selection: selection);

    private static Relation BindSnapshot(SnapshotManifest snapshot, HashSet<string>? required, JsonElement? predicate, int batchSize,
        int startFragment, int parallelism, bool coalesce, IcebergFieldSelection? selection)
    {
        var schema = SelectFields(snapshot.Schema, required, selection: selection);
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            for (int i = startFragment; i < snapshot.Fragments.Length; i++)
                foreach (var batch in ReadFile(snapshot.Fragments[i], schema, required, predicate, batchSize, token,
                    snapshot.Schema, parallelism: parallelism, coalesce: coalesce, selection: selection))
                    yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> ReadFile(string path, Schema schema, HashSet<string>? required,
        JsonElement? predicate, int batchSize, CancellationToken token, Schema? expectedFullSchema = null,
        IcebergParquetFile? iceberg = null, int parallelism = 1, bool coalesce = false, GroupRead grouped = GroupRead.None,
        IcebergFieldSelection? selection = null, PayloadProbe? payload = null)
    {
        token.ThrowIfCancellationRequested();
        using var options = ArrowReaderProperties.GetDefault();
        options.BatchSize = batchSize;
        options.PreBuffer = false; // Defer I/O until the next row group is pulled.
        // Parallel readers share an opened handle, not a path that could be
        // replaced between opening the footer reader and opening the workers.
        using var handle = parallelism > 1 && schema.FieldsList.Count > 0
            ? File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.RandomAccess) : null;
        using var snapshot = grouped == GroupRead.Native && handle is not null
            ? QueryResources.Current.WorkerPages?.TryOpen(handle, schema, batchSize, parallelism, token) : null;
        using var reader = handle is null
            ? new FileReader(path, arrowProperties: options)
            : new FileReader(snapshot?.Open() ?? new ParquetInput(handle), arrowProperties: options);
        iceberg?.Validate(reader);
        var current = reader.Schema;
        if (expectedFullSchema is not null && !QueryEngine.SchemaMatches(expectedFullSchema, current))
            throw new InvalidDataException($"Parquet schema disagrees with the bound input '{path}'.");
        var selected = SelectFields(current, required, iceberg, selection);
        if (!QueryEngine.SchemaMatches(schema, selected))
            throw new InvalidDataException($"Parquet schema changed after binding '{path}'.");

        foreach (var batch in ReadOpened(reader, handle, schema, predicate, batchSize, token, iceberg,
            parallelism, coalesce, grouped: grouped, snapshot: snapshot, payload: payload)) yield return batch;
    }

    private static IEnumerable<RecordBatch> ReadStreamedFile(Func<Stream> streamFactory, string displayPath, Schema schema,
        HashSet<string>? required, JsonElement? predicate, int batchSize, CancellationToken token, Schema? expectedFullSchema = null,
        IcebergParquetFile? iceberg = null, int parallelism = 1, IcebergFieldSelection? selection = null)
    {
        token.ThrowIfCancellationRequested();
        using var options = ArrowReaderProperties.GetDefault();
        options.BatchSize = batchSize;
        options.PreBuffer = false;
        using var reader = new FileReader(streamFactory(), arrowProperties: options);
        iceberg?.Validate(reader);
        var current = reader.Schema;
        if (expectedFullSchema is not null && !QueryEngine.SchemaMatches(expectedFullSchema, current))
            throw new InvalidDataException($"Parquet schema disagrees with the bound input '{displayPath}'.");
        var selected = SelectFields(current, required, iceberg, selection);
        if (!QueryEngine.SchemaMatches(schema, selected))
            throw new InvalidDataException($"Parquet schema changed after binding '{displayPath}'.");

        foreach (var batch in ReadOpened(reader, null, schema, predicate, batchSize, token, iceberg,
            parallelism, coalesce: false, streamFactory: streamFactory)) yield return batch;
    }

    // A short filtered scan can use the already-open reader without
    // handing large batches between workers. This estimate only controls
    // scheduling. The serial path still checks every row group for pruning.
    internal static bool PreferSingleReader(Schema schema, int batchSize, long rows)
    {
        if (rows <= 0 || batchSize is < 4096 or > 16384) return false;
        long width = FixedWidth(schema);
        return width * batchSize >= (256 << 10) && rows <= (64L << 20) / width;
    }

    // On a wide scan one extra batch per reader can overlap the next decode
    // with consumption of the current batch. Share the same 1/32 allowance
    // as filtered scans. Actual buffers are checked before reading ahead.
    internal static (int Readers, int SlotBytes) WideReaders(Schema schema, int batchSize, int requested,
        int groups, long available)
    {
        if (requested < 2 || groups < 2L * requested || batchSize is < 4096 or > 16384) return (1, 0);
        long bytes = FixedWidth(schema) * batchSize;
        if (bytes is < (256 << 10) or > (1 << 20)) return (1, 0);

        // Reader parallelism is an upper bound. A shortfall for one
        // lane need not force every other lane back onto the driver.
        long budget = available / 32;
        int readers = (int)Math.Min(requested, budget / bytes);
        return readers < 2 ? (1, 0) : (readers, (int)Math.Min(1 << 20, budget / readers));
    }

    private static long FixedWidth(Schema schema)
    {
        long width = 0;
        foreach (var field in schema.FieldsList)
        {
            // Include a byte per value for validity and padding.
            int bytes = field.DataType switch
            {
                Int32Type or Date32Type => 5,
                Int64Type => 9,
                Decimal128Type => 17,
                _ => 0
            };
            if (bytes == 0) return 0;
            width += bytes;
        }
        return width;
    }

    private static IEnumerable<RecordBatch> ReadOpened(FileReader reader, SafeFileHandle? handle, Schema schema,
        JsonElement? predicate, int batchSize, CancellationToken token, IcebergParquetFile? iceberg = null,
        int parallelism = 1, bool coalesce = false, int firstGroup = 0, int? groupCount = null,
        ParquetParallelScan? sharedReaders = null, GroupRead grouped = GroupRead.None, WorkerParquetPages.Scan? snapshot = null,
        Func<Stream>? streamFactory = null, bool verifyRows = false, int? physicalBatchSize = null,
        PayloadProbe? payload = null)
    {
        int endGroup = checked(firstGroup + (groupCount ?? reader.NumRowGroups));
        var current = reader.Schema;

        var physical = PhysicalColumns(reader, current, schema);
        // A nested Arrow root spans multiple physical leaves. Only scalar roots
        // have a single column suitable for statistics-based pruning.
        int[] columns = iceberg is not null ? iceberg.SelectedColumns(schema)
            : physical.Count == schema.FieldsList.Count
                ? schema.FieldsList.Select(field => physical[field.Name]).ToArray()
                : schema.FieldsList.SelectMany(field => SelectedLeafColumns(reader.SchemaManifest.SchemaField(
                    current.GetFieldIndex(field.Name, StringComparer.Ordinal)), field)).ToArray();
        var prune = predicate is { } expr ? ParquetPruning.Bind(expr, schema, physical, iceberg?.LogicalSchema) : null;
        var resources = QueryResources.Current;
        IcebergRowDeletes? deleted = iceberg?.TaskDeletes;
        if (iceberg is not null && deleted is null) resources.IcebergDeletes?.TryGetValue(iceberg, out deleted);
        using var parquet = reader.ParquetReader;
        // Sparse remote inputs retain footer entries for omitted groups. Prove
        // those omissions before a parallel scan can return without the serial loop.
        if (iceberg?.OmittedGroups is { Count: > 0 } omitted)
        {
            foreach (int index in omitted)
            {
                token.ThrowIfCancellationRequested();
                if (index < 0 || index >= reader.NumRowGroups || prune is null)
                    throw new InvalidDataException("Unverified omitted Iceberg row group.");
                using var group = parquet.RowGroup(index);
                if (prune(group.MetaData))
                    throw new InvalidDataException("An omitted Iceberg row group may match the filter.");
            }
        }
        int wideSlot = 0;
        if (parallelism > 1 && handle is not null && predicate is not null && iceberg is null &&
            !coalesce && grouped == GroupRead.None && sharedReaders is null && groupCount is null &&
            physicalBatchSize is null && endGroup > 1)
        {
            using var footer = parquet.FileMetaData;
            if (PreferSingleReader(schema, batchSize, footer.NumRows))
            {
                (parallelism, wideSlot) = snapshot is null
                    ? WideReaders(schema, batchSize, parallelism, endGroup - firstGroup, resources.AvailableMemoryBytes)
                    : (1, 0);
            }
        }

        // Position and equality deletes need serial physical row positions.
        // Delete-free Iceberg files can share the pinned handle and bounded
        // ordered workers used by ordinary Parquet scans.
        if (deleted is null && iceberg?.TrackRowPositions != true && columns.Length > 0 && endGroup - firstGroup > 1)
        {
            if ((handle is not null || streamFactory is not null) && parallelism > 1)
            {
                // Always re-evaluate pruning against the current file. Reusable
                // pages contain raw columns for an exact sequence of row groups.
                var selected = snapshot is not null && endGroup <= 1024 ? SelectedGroups().ToArray() : null;
                if (selected is not null && snapshot!.Replay(schema, columns, selected, token) is { } replay)
                {
                    foreach (var batch in replay) yield return batch;
                    yield break;
                }
                using var groups = (selected ?? SelectedGroups()).GetEnumerator();
                int decodeSize = physicalBatchSize ?? (grouped != GroupRead.None
                    ? ParquetParallelScan.GroupDecodeSize(schema, batchSize, parallelism, resources.AvailableMemoryBytes)
                    : batchSize);
                using var localReaders = sharedReaders is null
                    ? (streamFactory is not null
                        ? new ParquetParallelScan(streamFactory, batchSize, parallelism, decodeSize)
                        : new ParquetParallelScan(handle!, grouped == GroupRead.Native ? decodeSize : batchSize,
                            parallelism, decodeSize, snapshot, resources.BufferParquetInput))
                    : null;
                var readers = sharedReaders ?? localReaders!;
                ParquetParallelScan.ReadAhead ahead = default;
                if (wideSlot > 0) ahead = new(1, wideSlot);
                else if (predicate is not null && iceberg is null && grouped == GroupRead.None &&
                         sharedReaders is null && !coalesce)
                    ahead = ParquetParallelScan.ReadAhead.Filtered(
                        ParquetParallelScan.FilterSlotBytes(schema, batchSize, parallelism, resources.AvailableMemoryBytes));
                using var sparse = payload is { } probe
                    ? ParquetPayloadRead.TryCreate(reader, schema, columns, probe, batchSize, parallelism, resources)
                    : null;
                using var fixedWidth = decodeSize == batchSize && !coalesce && !verifyRows &&
                    handle is not null && iceberg is null && payload is null
                    ? ParquetFixedWidthRead.TryCreate(reader, schema, columns, batchSize, parallelism, resources,
                        allowPairs: physicalBatchSize == batchSize)
                    : null;
                var batches = readers.Read(groups, columns, endGroup - firstGroup, coalesce, resources, token, ahead, sparse, fixedWidth);
                if (selected is not null) batches = snapshot!.Capture(schema, columns, selected, batches, token);
                foreach (var batch in batches)
                    yield return iceberg is not null && !QueryEngine.SchemaMatches(schema, batch.Schema)
                        ? NormalizeIcebergBatch(batch, schema, token) : batch;
                yield break;
            }
            // Wide decimal projections with two integer keys can use one
            // fixed-width lane on the driver. Keep the usual group pruning
            // and batch boundaries without starting a queue or another reader.
            if (parallelism == 1 && handle is null && iceberg is null && streamFactory is null &&
                columns.Length is >= 4 and <= 6 &&
                !coalesce && !verifyRows && grouped == GroupRead.None && physicalBatchSize is null &&
                schema.FieldsList.Count(f => f.DataType is Decimal128Type) >= 2 &&
                schema.FieldsList.Count(f => f.DataType is Int32Type or Int64Type) == 2)
            {
                using var serial = ParquetFixedWidthRead.TryCreate(reader, schema, columns, batchSize, 1, resources,
                    allowPairs: false);
                if (serial is not null)
                {
                    var lane = new ParquetFixedWidthRead.Lane(serial);
                    foreach (var selected in SelectedGroups())
                    {
                        resources.RecordParquetRead(columns.Length);
                        resources.RecordParquetReaders(1);
                        foreach (var batch in lane.Read(reader, selected, columns, resources.ParquetDecoder, token))
                            yield return batch;
                    }
                    yield break;
                }
            }
            if (coalesce && iceberg is null)
            {
                foreach (var batch in ReadGroupRuns(reader, SelectedGroups(), columns, resources, token))
                    yield return batch;
                yield break;
            }
        }

        IEnumerable<ParquetGroup> SelectedGroups()
        {
            long rowsRead = 0;
            for (int index = firstGroup; index < endGroup; index++)
            {
                token.ThrowIfCancellationRequested();
                using var group = parquet.RowGroup(index);
                var metadata = group.MetaData;
                var rows = metadata.NumRows;
                if (rows < 0) throw new InvalidDataException("Invalid Parquet row-group size.");
                rowsRead = checked(rowsRead + rows);
                if (iceberg is not null && rowsRead > iceberg.Rows)
                    throw new InvalidDataException("Iceberg Parquet row-group sizes disagree with the manifest.");
                if (prune is not null && !prune(metadata))
                {
                    resources.RecordParquetSkip();
                    continue;
                }
                yield return new(index, rows);
            }
            if (iceberg is not null && rowsRead != iceberg.Rows)
                throw new InvalidDataException("Iceberg Parquet row-group sizes disagree with the manifest.");
        }
        long nextGroupStart = 0;

        for (int index = firstGroup; index < endGroup; index++)
        {
            token.ThrowIfCancellationRequested();
            using var group = parquet.RowGroup(index);
            var metadata = group.MetaData;
            long offset = nextGroupStart;
            long groupRows = metadata.NumRows;
            nextGroupStart = checked(nextGroupStart + groupRows);
            if (iceberg is not null && (groupRows < 0 || nextGroupStart > iceberg.Rows))
                throw new InvalidDataException("Iceberg Parquet row-group sizes disagree with the manifest.");
            if (prune is not null && !prune(metadata))
            {
                resources.RecordParquetSkip();
                continue;
            }

            resources.RecordParquetRead(columns.Length);
            if (columns.Length == 0)
            {
                // A constant projection needs row counts but no data pages.
                while (offset < nextGroupStart)
                {
                    token.ThrowIfCancellationRequested();
                    int length = (int)Math.Min(batchSize, nextGroupStart - offset);
                    int visible = length;
                    if (deleted is not null || iceberg?.TrackRowPositions == true)
                    {
                        List<long>? posList = iceberg?.TrackRowPositions == true ? new(length) : null;
                        for (int i = 0; i < length; i++)
                        {
                            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                            if (deleted is not null && deleted.Contains(offset + i)) visible--;
                            else posList?.Add(offset + i);
                        }
                        if (visible > 0)
                        {
                            if (iceberg is not null && posList is not null) iceberg.LastBatchPositions = posList.ToArray();
                            yield return new RecordBatch(schema, [], visible);
                        }
                    }
                    else if (visible > 0) yield return new RecordBatch(schema, [], visible);
                    offset += length;
                }
                continue;
            }

            resources.RecordParquetReaders(1);
            using var batches = reader.GetRecordBatchReader([index], columns);
            while (true)
            {
                token.ThrowIfCancellationRequested();
                var batch = ParquetDecoderProfile.ReadNext(batches, resources.ParquetDecoder, token);
                if (batch is null) break;
                long start = offset;
                offset = checked(offset + batch.Length);
                if ((iceberg is not null || verifyRows) && offset > nextGroupStart)
                {
                    batch.Dispose();
                    throw new InvalidDataException(iceberg is null ? "Parquet row group contains more rows than its footer."
                        : "Iceberg Parquet row group contains more rows than its footer.");
                }
                if (iceberg is not null)
                {
                    if (!QueryEngine.SchemaMatches(schema, batch.Schema)) batch = NormalizeIcebergBatch(batch, schema, token);
                }
                if (deleted is null)
                {
                    if (iceberg?.TrackRowPositions == true)
                    {
                        var positions = new long[batch.Length];
                        for (int i = 0; i < batch.Length; i++) positions[i] = start + i;
                        iceberg.LastBatchPositions = positions;
                    }
                    yield return batch;
                    continue;
                }
                using var owner = new BatchOwner(batch);
                long[]? visiblePositions = null;
                var output = QueryEngine.SelectRows(owner, (input, indices, cancellation) =>
                {
                    int count = SelectVisible(input, indices, cancellation);
                    if (iceberg?.TrackRowPositions == true && count > 0)
                    {
                        visiblePositions = new long[count];
                        for (int k = 0; k < count; k++) visiblePositions[k] = start + indices[k];
                    }
                    return count;
                }, token);
                if (output is not null)
                {
                    if (iceberg is not null && visiblePositions is not null) iceberg.LastBatchPositions = visiblePositions;
                    yield return output;
                }

                int SelectVisible(RecordBatch input, int[] indices, CancellationToken cancellation)
                {
                    int count = 0;
                    for (int i = 0; i < input.Length; i++)
                    {
                        cancellation.ThrowIfCancellationRequested();
                        if (!deleted.Contains(start + i, input, i)) indices[count++] = i;
                    }
                    return count;
                }
            }
            if ((iceberg is not null || verifyRows) && offset != nextGroupStart)
                throw new InvalidDataException(iceberg is null ? "Parquet row group contains fewer rows than its footer."
                    : "Iceberg Parquet row group contains fewer rows than its footer.");
        }
        if (iceberg is not null && nextGroupStart != iceberg.Rows)
            throw new InvalidDataException("Iceberg Parquet row-group sizes disagree with the manifest.");
    }

    private static IEnumerable<RecordBatch> ReadGroupRuns(FileReader reader, IEnumerable<ParquetGroup> selected,
        int[] columns, QueryResources resources, CancellationToken token)
    {
        // One native streaming reader per bounded run avoids rebuilding column
        // readers for every group, without prebuffering full row groups.
        foreach (var groups in selected.Chunk(32))
        {
            resources.RecordParquetReaders(1);
            var run = new ParquetGroupRun(groups);
            try
            {
                foreach (var batch in run.Read(reader, columns, resources.ParquetDecoder, token)) yield return batch;
            }
            finally { run.RecordMetrics(resources, columns.Length); }
        }
    }

    private static RecordBatch NormalizeIcebergBatch(RecordBatch batch, Schema schema, CancellationToken token)
    {
        using var owner = new BatchOwner(batch);
        return BatchViews.Build(schema, batch.Length, Column, owner);

        IArrowArray Column(int index)
        {
            return Normalize(batch.Column(index), schema.GetFieldByIndex(index).DataType);
        }

        IArrowArray Normalize(IArrowArray array, IArrowType type)
        {
            if (ArrowValues.SameType(array.Data.DataType, type))
                return ArrowArrayFactory.SliceShared(array, 0, array.Length);
            if (type is ListType or MapType)
                return IcebergCollectionProjection.Project(array, type, (child, index) => Normalize(child,
                    type is ListType list ? list.ValueField.DataType : index == 0
                        ? ((MapType)type).KeyField.DataType : ((MapType)type).ValueField.DataType), token);
            if (array is StructArray structure && type is StructType target)
            {
                var children = new List<IArrowArray>(target.Fields.Count);
                try
                {
                    for (int index = 0; index < target.Fields.Count; index++)
                        children.Add(Normalize(structure.Fields[index], target.Fields[index].DataType));
                    // Fields already reflect the parent's window. Rebase validity
                    // to that same window rather than applying its offset twice.
                    var bitmap = ArrowValidity.Intersect([structure], structure.Length, 0, token, out int nulls);
                    try { return new StructArray(target, structure.Length, children, bitmap, nulls); }
                    catch { bitmap.Dispose(); throw; }
                }
                catch
                {
                    foreach (var child in children) child.Dispose();
                    throw;
                }
            }
            if (array is not LargeStringArray source)
                return ArrowArrayFactory.SliceShared(array, 0, array.Length);
            var builder = new StringArray.Builder();
            builder.Reserve(source.Length);
            int bytes = 0;
            for (int row = 0; row < source.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (source.IsNull(row)) builder.AppendNull();
                else
                {
                    var value = source.GetBytes(row);
                    bytes = checked(bytes + value.Length);
                    builder.Append(value);
                }
            }
            return builder.Build();
        }
    }

    private static Schema SelectFields(Schema source, HashSet<string>? required, IcebergParquetFile? iceberg = null,
        IcebergFieldSelection? selection = null)
    {
        if (selection is not null) source = selection.SelectParquet(source);
        var names = new HashSet<string>(StringComparer.Ordinal);
        var fields = new List<Field>();
        foreach (var field in source.FieldsList)
        {
            if (!names.Add(field.Name)) throw new ArgumentException($"Duplicate Parquet field '{field.Name}'.");
            if (required is not null && !required.Contains(field.Name)) continue;
            var selected = iceberg?.Normalize(field) ?? field;
            if (!ArrowValues.IsPayloadSupported(selected.DataType))
                throw new NotSupportedException($"Column '{field.Name}' has unsupported Parquet Arrow type '{selected.DataType.Name}'.");
            fields.Add(selected);
        }
        if (required is not null && !required.IsSubsetOf(names))
            throw new ArgumentException($"Unknown Parquet column '{required.First(name => !names.Contains(name))}'.");
        return new Schema(fields, source.Metadata);
    }

    internal static IEnumerable<int> LeafColumns(SchemaField field)
    {
        if (field.ColumnIndex >= 0) yield return field.ColumnIndex;
        else foreach (var child in field.Children)
            foreach (int column in LeafColumns(child)) yield return column;
    }

    private static IEnumerable<int> SelectedLeafColumns(SchemaField source, Field selected)
    {
        if (selected.DataType is ListType list)
        {
            foreach (int column in SelectedLeafColumns(source.Children.Single(), list.ValueField)) yield return column;
            yield break;
        }
        if (selected.DataType is MapType map)
        {
            var entries = source.Children.Single().Children.ToArray();
            foreach (int column in SelectedLeafColumns(entries[0], map.KeyField)) yield return column;
            foreach (int column in SelectedLeafColumns(entries[1], map.ValueField)) yield return column;
            yield break;
        }
        if (selected.DataType is not StructType structure)
        {
            foreach (int column in LeafColumns(source)) yield return column;
            yield break;
        }
        foreach (var child in source.Children)
        {
            var field = structure.Fields.FirstOrDefault(field => field.Name == child.Field.Name);
            if (field is null) continue;
            foreach (int column in SelectedLeafColumns(child, field)) yield return column;
        }
    }

    private static Dictionary<string, int> PhysicalColumns(FileReader reader, Schema current, Schema selected)
    {
        // Arrow fields and physical leaf columns can have different ordinals when
        // the file contains an unselected nested column.
        var manifest = reader.SchemaManifest;
        return selected.FieldsList.Select(field => (field.Name,
                Column: manifest.SchemaField(current.GetFieldIndex(field.Name, StringComparer.Ordinal)).ColumnIndex))
            .Where(field => field.Column >= 0).ToDictionary(field => field.Name, field => field.Column, StringComparer.Ordinal);
    }
}
