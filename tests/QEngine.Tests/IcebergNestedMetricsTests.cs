using System.Security.Cryptography;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergNestedMetricsTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-nested-metrics-").FullName;
    private static readonly StructType Profile = new([
        new Field("score", DoubleType.Default, true), new Field("amount", new Decimal128Type(12, 2), true),
        new Field("required", Int64Type.Default, false)]);
    private static readonly StructType Element = new([
        new Field("label", StringType.Default, true), new Field("values", new ListType(Int32Type.Default), true)]);
    private static readonly StructType Value = new([new Field("count", Int64Type.Default, true), new Field("tag", StringType.Default, true)]);
    private static readonly Schema Arrow = new([
        new Field("id", Int64Type.Default, false), new Field("profile", Profile, true),
        new Field("items", new ListType(new Field("element", Element, true)), true),
        new Field("lookup", new MapType(StringType.Default, Value), true)], null);
    private const string NestedJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":10,"name":"profile","required":false,"type":{"type":"struct","fields":[
            {"id":11,"name":"score","required":false,"type":"double"},
            {"id":12,"name":"amount","required":false,"type":"decimal(12,2)"},
            {"id":13,"name":"required","required":true,"type":"long"}]}},
          {"id":20,"name":"items","required":false,"type":{"type":"list","element-id":21,"element-required":false,
            "element":{"type":"struct","fields":[{"id":22,"name":"label","required":false,"type":"string"},
              {"id":23,"name":"values","required":false,"type":{"type":"list","element-id":24,"element-required":false,"element":"int"}}]}}},
          {"id":30,"name":"lookup","required":false,"type":{"type":"map","key-id":31,"key":"string","value-id":32,
            "value-required":false,"value":{"type":"struct","fields":[
              {"id":33,"name":"count","required":false,"type":"long"},{"id":34,"name":"tag","required":false,"type":"string"}]}}}]}
        """;
    private static readonly object?[][] Rows = [
        [1L, null, null, null],
        [2L, new object?[] { double.NaN, (Int128)125, 5L }, System.Array.Empty<object?>(), System.Array.Empty<object?>()],
        [3L, new object?[] { 2.5d, (Int128)(-3), 7L }, new object?[] { null,
            new object?[] { "a", new object?[] { 1, null, 3 } }, new object?[] { "oversized", System.Array.Empty<object?>() } },
            new object?[] { new object?[] { "a", new object?[] { 4L, "x" } }, new object?[] { "b", null } }],
        [4L, new object?[] { null, null, 9L }, new object?[] { new object?[] { "z", null } },
            new object?[] { new object?[] { "c", new object?[] { -5L, "y" } } }]];

    [Theory]
    [InlineData(3)]
    [InlineData(1024)]
    public void StructLeafMetricsPropagateAncestorNullsAndRepeatedLeavesOnlyReportFooterSizes(int boundCap)
    {
        var target = Model(NestedJson);
        var file = Assert.Single(IcebergDataWriter.Write(Input(Arrow, Rows, 2, padding: 3), target.CurrentSchema, _root,
            options: new() { RowGroupRows = 2, MaxBoundBytes = boundCap }));
        Assert.Equal([1, 11, 12, 13], file.ValueCounts!.Keys.Order());
        Assert.Equal([1, 11, 12, 13], file.NullValueCounts!.Keys.Order());
        Assert.All(file.ValueCounts.Values, value => Assert.Equal(4, value));
        Assert.Equal(0, file.NullValueCounts[1]);
        Assert.Equal(2, file.NullValueCounts[11]);
        Assert.Equal(2, file.NullValueCounts[12]);
        Assert.Equal(1, file.NullValueCounts[13]);
        Assert.Equal([11], file.NaNValueCounts!.Keys);
        Assert.Equal(1, file.NaNValueCounts[11]);
        // A tiny bound cap omits 8-byte values; repeated leaves never receive
        // scalar bounds regardless of the cap.
        int[] bounded = boundCap < 8 ? [12] : [1, 11, 12, 13];
        Assert.Equal(bounded, file.LowerBounds!.Keys);
        Assert.Equal(bounded, file.UpperBounds!.Keys);
        if (boundCap >= 8)
        {
            Assert.Equal(1L, IcebergSingleValue.Decode("long", file.LowerBounds[1]));
            Assert.Equal(4L, IcebergSingleValue.Decode("long", file.UpperBounds[1]));
            Assert.Equal(2.5d, IcebergSingleValue.Decode("double", file.LowerBounds[11]));
            Assert.Equal(2.5d, IcebergSingleValue.Decode("double", file.UpperBounds[11]));
            Assert.Equal(5L, IcebergSingleValue.Decode("long", file.LowerBounds[13]));
            Assert.Equal(9L, IcebergSingleValue.Decode("long", file.UpperBounds[13]));
        }
        Assert.Equal(IcebergDecimal.Parse("-0.03"), IcebergSingleValue.Decode("decimal(12,2)", file.LowerBounds[12]));
        Assert.Equal(IcebergDecimal.Parse("1.25"), IcebergSingleValue.Decode("decimal(12,2)", file.UpperBounds[12]));
        using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        int[] ids = [1, 11, 12, 13, 22, 24, 31, 33, 34];
        Assert.Equal(ids.Order(), file.ColumnSizes!.Keys.Order());
        Assert.Equal(ids.Length, metadata.NumColumns);
        for (var column = 0; column < ids.Length; column++)
        {
            using var node = metadata.Schema.Column(column).SchemaNode;
            Assert.Equal(ids[column], node.FieldId);
            long size = 0;
            for (var group = 0; group < metadata.NumRowGroups; group++)
            {
                using var rowGroup = parquet.RowGroup(group);
                using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                size += chunk.TotalCompressedSize;
                if (column < 4) Assert.Equal(rowGroup.MetaData.NumRows, chunk.NumValues);
            }
            Assert.Equal(size, file.ColumnSizes[ids[column]]);
        }
        var predicate = new IcebergIntegralPredicate(24, IcebergComparison.Equal, long.MaxValue);
        Assert.True(predicate.MayMatch(file, target.PartitionSpecs[0]));
    }

    [Fact]
    public void HiddenStructPayloadDoesNotAffectDigestBoundsOrRequiredChildNullCounts()
    {
        var structure = new StructType([new Field("text", StringType.Default, true), new Field("required", Int64Type.Default, false)]);
        var arrow = new Schema([new Field("parent", structure, true)], null);
        var target = Model(IcebergDataWriter.SchemaJson(arrow)).CurrentSchema;
        object?[][] expected = [[null], [new object?[] { "é", 7L }]];
        var digest = Digest(target, expected);
        Assert.Equal(digest, IcebergDataWriter.ComputeInputDigest(Raw(validInvalid: false), target));
        var result = IcebergDataWriter.WriteWithDigest(Raw(validInvalid: false), target, _root);
        Assert.Equal(digest, result.InputSha256);
        var file = Assert.Single(result.Files);
        Assert.Equal(1, file.NullValueCounts![2]);
        Assert.Equal(1, file.NullValueCounts[3]);
        Assert.Equal(7L, IcebergSingleValue.Decode("long", file.LowerBounds![3]));
        Assert.Equal(7L, IcebergSingleValue.Decode("long", file.UpperBounds![3]));
        var before = Directory.GetFiles(_root).Order().ToArray();
        Assert.Contains("UTF-8", Assert.Throws<InvalidDataException>(() =>
            IcebergDataWriter.ComputeInputDigest(Raw(validInvalid: true), target)).Message, StringComparison.Ordinal);
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Raw(validInvalid: true), target, _root));
        Assert.Equal(before, Directory.GetFiles(_root).Order());

        Relation Raw(bool validInvalid) => new(arrow, token => ReadRaw(validInvalid, token));
        IEnumerable<RecordBatch> ReadRaw(bool validInvalid, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            // Both the parent and its children start at a nonzero Arrow offset.
            var offsets = new byte[16];
            for (var i = 0; i < 4; i++)
                System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan(i * 4), new[] { 0, 1, 2, 4 }[i]);
            var text = new StringArray(3, new ArrowBuffer(offsets), new ArrowBuffer(new byte[] { 112, 255, 195, 169 }), ArrowBuffer.Empty, 0, 0);
            var values = ArrowValues.Build(Int64Type.Default, [0L, null, 7L]);
            var parent = new StructArray(structure, 3, [text, values],
                validInvalid ? ArrowBuffer.Empty : new ArrowBuffer(new byte[] { 0b0000_0101 }), validInvalid ? 0 : 1);
            using var owner = new BatchOwner(new RecordBatch(arrow, [parent], 3));
            yield return owner.Slice(1, 2);
        }
    }

    [Theory]
    [InlineData(1, 1, false)]
    [InlineData(2, 3, false)]
    [InlineData(7, 2, false)]
    [InlineData(1, 2, true)]
    [InlineData(3, 1, true)]
    public void NestedDigestMatchesIndependentFramingAcrossBatchSliceGroupAndPartitionRouting(int chunk, int groupRows, bool partitioned)
    {
        var model = Model(NestedJson, partitioned);
        var expected = Digest(model.CurrentSchema, Rows);
        var options = new IcebergDataWriteOptions { RowGroupRows = groupRows, MaxRowGroupsPerFile = 2, MaxBufferedBytes = 4096 };
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Input(Arrow, Rows, chunk, padding: 2), model.CurrentSchema, options: options));
        var result = partitioned
            ? IcebergDataWriter.WriteWithDigest(Input(Arrow, Rows, chunk, padding: 3), model.CurrentSchema, model.PartitionSpecs[0], _root, options: options)
            : IcebergDataWriter.WriteWithDigest(Input(Arrow, Rows, chunk, padding: 3), model.CurrentSchema, _root, options: options);
        Assert.Equal(expected, result.InputSha256);
        Assert.Equal(Rows.Length, result.RecordCount);
    }

    [Fact]
    public void NestedDigestSeparatesNullEmptyAndDifferentlyGroupedCollectionsAndNestedSchemaIdentities()
    {
        var type = new ListType(new Field("element", new ListType(Int32Type.Default), true));
        var arrow = new Schema([new Field("items", type, true)], null);
        var target = Model(IcebergDataWriter.SchemaJson(arrow)).CurrentSchema;
        object?[] values = [null, System.Array.Empty<object?>(), new object?[] { null },
            new object?[] { System.Array.Empty<object?>() }, new object?[] { new object?[] { 1 }, System.Array.Empty<object?>() },
            new object?[] { System.Array.Empty<object?>(), new object?[] { 1 } }];
        var hashes = values.Select(value => IcebergDataWriter.ComputeInputDigest(Input(arrow, [[value]], 1), target)).ToArray();
        Assert.Equal(values.Length, hashes.Distinct().Count());
        var schemas = new[] { NestedJson, NestedJson.Replace("\"id\":11", "\"id\":101", StringComparison.Ordinal),
            NestedJson.Replace("\"name\":\"score\"", "\"name\":\"renamed\"", StringComparison.Ordinal),
            NestedJson.Replace("\"element-required\":false", "\"element-required\":true", StringComparison.Ordinal) };
        // Renamed fields require their matching empty source schema.
        var schemaHashes = schemas.Select(json =>
        {
            var schema = Model(json).CurrentSchema;
            var source = json.Contains("renamed", StringComparison.Ordinal)
                ? new Schema([Arrow.GetFieldByIndex(0), new Field("profile", new StructType([
                    new Field("renamed", DoubleType.Default, true), Profile.Fields[1], Profile.Fields[2]]), true), Arrow.GetFieldByIndex(2), Arrow.GetFieldByIndex(3)], null)
                : Arrow;
            return IcebergDataWriter.ComputeInputDigest(Input(source, [], 1), schema);
        }).ToArray();
        Assert.Equal(schemas.Length, schemaHashes.Distinct().Count());
    }

    [Fact]
    public async Task ExistingNestedCreateEmptyOperationReplaysWithItsFrozenV1Guard()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(_root, "catalog"), ["synthetic"]);
        catalog.CreateNamespace("synthetic");
        string[] identifier = ["synthetic", "nested"];
        var operation = Guid.NewGuid();
        var json = IcebergDataWriter.SchemaJson(Arrow);
        await catalog.WriteAsync(new(identifier, IcebergWriteMode.CreateEmpty, operation, json),
            (schema, _, _) => new IcebergStagedData([], Digest(schema, [], legacy: true)));
        var replay = await IcebergDataWriter.CreateEmptyAsync(catalog, identifier, Arrow, operation);
        Assert.True(replay.Replayed);
        Assert.Null((await catalog.LoadTableAsync(identifier)).Metadata.CurrentSnapshotId);
    }

    private static string Digest(IcebergSchema schema, object?[][] rows, bool legacy = false)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        writer.Write(legacy ? "QEngine.Iceberg.input.v1"u8 : "QEngine.Iceberg.input.v2"u8);
        writer.Write(schema.SchemaId);
        writer.Write(schema.Fields.Count);
        foreach (var field in schema.Fields) Field(field.Id, field.Name, field.Required, field.Type);
        foreach (var row in rows)
            for (var column = 0; column < row.Length; column++) Cell(schema.Fields[column].Type, row[column]);
        writer.Write((long)rows.Length);
        writer.Flush();
        return Convert.ToHexStringLower(SHA256.HashData(stream.ToArray()));
        void Bytes(byte[] bytes) { writer.Write(bytes.Length); writer.Write(bytes); }
        void Field(int id, string name, bool required, IcebergType type)
        {
            writer.Write(id); Bytes(Encoding.UTF8.GetBytes(name)); Bytes(Encoding.UTF8.GetBytes(type.Name)); writer.Write((byte)(required ? 1 : 0));
            if (legacy) return;
            switch (type)
            {
                case IcebergStructType structure:
                    writer.Write(structure.Fields.Count);
                    foreach (var field in structure.Fields) Field(field.Id, field.Name, field.Required, field.Type);
                    break;
                case IcebergListType list: Field(list.ElementId, "element", list.ElementRequired, list.ElementType); break;
                case IcebergMapType map:
                    Field(map.KeyId, "key", true, map.KeyType); Field(map.ValueId, "value", map.ValueRequired, map.ValueType); break;
            }
        }
        void Cell(IcebergType type, object? value)
        {
            if (value is null) { writer.Write((byte)0); return; }
            switch (type)
            {
                case IcebergStructType structure:
                    writer.Write((byte)2); writer.Write(structure.Fields.Count);
                    var fields = (object?[])value;
                    for (var child = 0; child < fields.Length; child++) Cell(structure.Fields[child].Type, fields[child]);
                    break;
                case IcebergListType list:
                    var elements = (object?[])value;
                    writer.Write((byte)3); writer.Write(elements.Length);
                    foreach (var element in elements) Cell(list.ElementType, element);
                    break;
                case IcebergMapType map:
                    var entries = (object?[])value;
                    writer.Write((byte)4); writer.Write(entries.Length);
                    foreach (object?[] entry in entries!) { Cell(map.KeyType, entry[0]); Cell(map.ValueType, entry[1]); }
                    break;
                default:
                    writer.Write((byte)1);
                    if (value is Int128 coefficient && type is IcebergPrimitiveType { Scale: int scale }) value = new IcebergDecimal((System.Numerics.BigInteger)coefficient, scale);
                    Bytes(IcebergSingleValue.Encode((IcebergPrimitiveType)type, value));
                    break;
            }
        }
    }

    private static Relation Input(Schema schema, object?[][] rows, int chunk, int padding = 0) =>
        new(schema, token => Read(schema, rows, chunk, padding, token));
    private static IEnumerable<RecordBatch> Read(Schema schema, object?[][] rows, int chunk, int padding, CancellationToken token)
    {
        for (var offset = 0; offset < rows.Length; offset += chunk)
        {
            token.ThrowIfCancellationRequested();
            var selected = rows.Skip(offset).Take(chunk).ToArray();
            var padded = Enumerable.Repeat(selected[0], padding).Concat(selected).Append(selected[^1]).ToArray();
            using var owner = new BatchOwner(new RecordBatch(schema, schema.FieldsList.Select((field, column) =>
                ArrowValues.Build(field.DataType, padded.Select(row => row[column]))), padded.Length));
            yield return owner.Slice(padding, selected.Length);
        }
    }
    private static IcebergTableMetadata Model(string schema, bool partitioned = false) => IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes("""
        {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///synthetic/table",
        "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
        """ + schema + """
        ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[
        """ + (partitioned ? """{"source-id":1,"field-id":1000,"name":"id_partition","transform":"identity"}""" : "") + """
        ]}],"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
        """));
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
