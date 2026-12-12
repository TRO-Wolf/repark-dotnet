using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergNestedWriterTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-nested-writer-").FullName;

    [Fact]
    public async Task RecursiveBindingPromotesReordersFillsAndWritesEveryFieldIdFromSlicedArrays()
    {
        var target = TargetSchema();
        var sourceEntry = new StructType([new Field("rates", new MapType(StringType.Default, FloatType.Default), true),
            new Field("amount", new Decimal128Type(9, 2), true)]);
        var sourcePayload = new StructType([new Field("entries", new ListType(new Field("item", sourceEntry, true)), true),
            new Field("count", Int32Type.Default, true)]);
        var source = new Schema([new Field("payload", sourcePayload, true), new Field("id", Int32Type.Default, true)], null);
        object?[][] sourceRows =
        [
            [new object?[] { new object?[] { new object?[] { new object?[] { new object?[] { "a", 0.1f }, new object?[] { "b", null } }, (Int128)123 }, null }, 7 }, 1],
            [null, 2],
            [new object?[] { System.Array.Empty<object?>(), -3 }, 3],
            [new object?[] { new object?[] { new object?[] { null, (Int128)(-456) } }, 9 }, 4]
        ];
        object?[][] expected =
        [
            [1L, new object?[] { 7L, null, new object?[] { new object?[] { (Int128)123, new object?[] { new object?[] { "a", (double)0.1f }, new object?[] { "b", null } } }, null } }],
            [2L, null],
            [3L, new object?[] { -3L, null, System.Array.Empty<object?>() }],
            [4L, new object?[] { 9L, null, new object?[] { new object?[] { (Int128)(-456), null } } }]
        ];
        var model = Model(target);
        var expectedDigest = IcebergDataWriter.ComputeInputDigest(Input(target, expected, 1), model);
        var output = IcebergDataWriter.WriteWithDigest(Input(source, sourceRows, 3, sliced: true), model, _root,
            options: new() { RowGroupRows = 1, MaxRowGroupsPerFile = 2 });
        Assert.Equal(expectedDigest, output.InputSha256);
        Assert.Equal(expectedDigest, IcebergDataWriter.ComputeInputDigest(Input(source, sourceRows, 2, sliced: true), model));
        var actual = new List<object?[]>();
        foreach (var file in output.Files)
        {
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            Assert.Equal(Enumerable.Range(1, 10).Select(id => id.ToString()), AllFields(reader.Schema.FieldsList)
                .Select(field => field.Metadata["PARQUET:field_id"]));
            using var batches = reader.GetRecordBatchReader();
            while (await batches.ReadNextRecordBatchAsync() is { } batch)
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                        actual.Add([ArrowValues.Get(batch.Column(0), row), StructColumns.ReadPayload(batch.Column(1), row)]);
        }
        Assert.Equal(expected.Length, actual.Count);
        for (int row = 0; row < expected.Length; row++) AssertPayload(expected[row], actual[row]);
    }

    [Fact]
    public async Task RequiredChildrenAreCheckedOnlyUnderPresentParentsAndPhysicalDefaultsDoNotLeak()
    {
        var item = new StructType([new Field("required", Int64Type.Default, false)]);
        var target = new Schema([new Field("parent", new StructType([new Field("child", item, false),
            new Field("list", new ListType(new Field("element", item, true)), true)]), true)], null);
        var rows = new object?[][] { [null], [new object?[] { new object?[] { 42L }, new object?[] { null, new object?[] { 7L } } }] };
        var output = IcebergDataWriter.WriteWithDigest(Input(target, rows, 2), Model(target), _root);
        using var reader = new FileReader(new Uri(Assert.Single(output.Files).FilePath).LocalPath);
        using var batches = reader.GetRecordBatchReader();
        using var batch = (await batches.ReadNextRecordBatchAsync())!;
        Assert.Null(StructColumns.ReadPayload(batch.Column(0), 0));
        AssertPayload(rows[1][0], StructColumns.ReadPayload(batch.Column(0), 1));
        var invalid = new object?[][] { [new object?[] { new object?[] { null }, null }] };
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(target, invalid, 1), Model(target), Path.Combine(_root, "invalid")));
        Assert.False(Directory.Exists(Path.Combine(_root, "invalid")));
    }

    [Fact]
    public void MissingOrUntypedRequiredDescendantsRejectOnlyWhenTheirParentExists()
    {
        var target = new Schema([new Field("parent", new StructType([new Field("required", Int64Type.Default, false),
            new Field("optional", StringType.Default, true)]), true)], null);
        foreach (var nested in new StructType[]
        {
            new([new Field("optional", StringType.Default, true)]),
            new([new Field("required", NullType.Default, true), new Field("optional", StringType.Default, true)])
        })
        {
            var source = new Schema([new Field("parent", nested, true)], null);
            var valid = IcebergDataWriter.ComputeInputDigest(Input(source, [[null]], 1), Model(target));
            Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, [[null]], 1), Model(target)), valid);
            var values = nested.Fields.Count == 1 ? new object?[] { null } : new object?[] { null, null };
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(Input(source, [[values]], 1), Model(target)));
        }
        var missingParent = new Schema([], null);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, [[null]], 1), Model(target)),
            IcebergDataWriter.ComputeInputDigest(Input(missingParent, [[]], 1), Model(target)));
    }

    [Fact]
    public void MapsRequireNonnullUniqueKeysPerPresentMapIncludingBinaryKeys()
    {
        foreach (var keyType in new IArrowType[] { StringType.Default, BinaryType.Default })
        {
            var schema = new Schema([new Field("map", new MapType(keyType, Int64Type.Default), true)], null);
            object Key() => keyType is BinaryType ? new byte[] { 1, 2 } : "same";
            object?[][] duplicate = [[new object?[] { new object?[] { Key(), 1L }, new object?[] { Key(), 2L } }]];
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(Input(schema, duplicate, 1), Model(schema)));
            object?[][] nullKey = [[new object?[] { new object?[] { null, 1L } }]];
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(Input(schema, nullKey, 1), Model(schema)));
            object?[][] valid = [[null], [System.Array.Empty<object?>()], [new object?[] { new object?[] { Key(), null } }],
                [new object?[] { new object?[] { Key(), 2L } }]];
            var output = IcebergDataWriter.WriteWithDigest(Input(schema, valid, 2, sliced: true), Model(schema), Path.Combine(_root, keyType.Name));
            Assert.Equal(4, output.RecordCount);
        }
    }

    [Fact]
    public void AbsentParentsHideInvalidMapPayloadsAndListElements()
    {
        var map = new MapType(StringType.Default, Int64Type.Default);
        var nested = new StructType([new Field("map", map, false),
            new Field("list", new ListType(new Field("element", Int64Type.Default, false)), false)]);
        var schema = new Schema([new Field("parent", nested, true)], null);
        var invalidChildren = new object?[] { new object?[] { new object?[] { "a", null }, new object?[] { "a", null } }, new object?[] { null } };
        using var built = (StructArray)ArrowValues.Build(nested, [invalidChildren]);
        var hidden = new StructArray(nested, 1, built.Fields.Select(child => ArrowArrayFactory.SliceShared(child, 0, 1)).ToList(),
            new ArrowBuffer(new byte[1]), 1);
        var input = new Relation(schema, _ => [new RecordBatch(schema, [hidden], 1)]);
        var output = IcebergDataWriter.WriteWithDigest(input, Model(schema), _root);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(schema, [[null]], 1), Model(schema)), output.InputSha256);
    }

    [Fact]
    public async Task RepeatedCollectionsNormalizeNestedOffsetsAndPromotions()
    {
        static Schema Collections(IArrowType number) => new([new Field("values", new MapType(StringType.Default,
            new ListType(new Field("element", new ListType(new Field("element", number, false)), true))), true)], null);
        var source = Collections(Int32Type.Default);
        var target = Collections(Int64Type.Default);
        object?[][] rows = [[new object?[] { new object?[] { "a", new object?[] { new object?[] { 1, 2 }, null, System.Array.Empty<object?>() } },
            new object?[] { "b", null } }], [null], [System.Array.Empty<object?>()]];
        object?[][] expected = [[new object?[] { new object?[] { "a", new object?[] { new object?[] { 1L, 2L }, null, System.Array.Empty<object?>() } },
            new object?[] { "b", null } }], [null], [System.Array.Empty<object?>()]];
        var model = Model(target);
        var output = IcebergDataWriter.WriteWithDigest(Input(source, rows, 2, sliced: true), model, _root,
            options: new() { RowGroupRows = 1 });
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, expected, 1), model), output.InputSha256);
        using var reader = new FileReader(new Uri(Assert.Single(output.Files).FilePath).LocalPath);
        using var batches = reader.GetRecordBatchReader();
        int index = 0;
        while (await batches.ReadNextRecordBatchAsync() is { } batch)
            using (batch)
                for (int row = 0; row < batch.Length; row++) AssertPayload(expected[index++][0], StructColumns.ReadPayload(batch.Column(0), row));
        Assert.Equal(expected.Length, index);
    }

    [Fact]
    public void NullStructListElementsHideInvalidUtf8BeforeAnyChildGatherOrDecoding()
    {
        var item = new StructType([new Field("text", StringType.Default, false)]);
        var list = new ListType(new Field("element", item, true));
        var schema = new Schema([new Field("items", list, true)], null);
        var text = new StringArray(2, new ArrowBuffer.Builder<int>().AppendRange([0, 1, 5]).Build(),
            new ArrowBuffer(new byte[] { 0xff, (byte)'l', (byte)'i', (byte)'v', (byte)'e' }), ArrowBuffer.Empty, 0);
        var values = new StructArray(item, 2, [text], new ArrowBuffer(new byte[] { 2 }), 1);
        var array = new ListArray(list, 1, new ArrowBuffer.Builder<int>().AppendRange([0, 2]).Build(), values, ArrowBuffer.Empty);
        var input = new Relation(schema, _ => [new RecordBatch(schema, [array], 1)]);
        var output = IcebergDataWriter.WriteWithDigest(input, Model(schema), _root);
        object?[][] expected = [[new object?[] { null, new object?[] { "live" } }]];
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(schema, expected, 1), Model(schema)), output.InputSha256);
    }

    [Fact]
    public void NestedSchemaErrorsAndUnsupportedShapesFailBeforeReading()
    {
        var target = new Schema([new Field("parent", new StructType([new Field("value", Int64Type.Default, true)]), true)], null);
        foreach (var type in new StructType[]
        {
            new([new Field("value", Int64Type.Default, true), new Field("value", Int64Type.Default, true)]),
            new([new Field("extra", Int64Type.Default, true)]),
            new([new Field("value", StringType.Default, true)])
        })
        {
            var input = new Relation(new Schema([new Field("parent", type, true)], null), _ => throw new InvalidOperationException("Must bind first."));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.ComputeInputDigest(input, Model(target)));
        }
        var unsupported = new Schema([new Field("map", new MapType(new StructType([new Field("key", Int32Type.Default, false)]), Int64Type.Default), true)], null);
        var unread = new Relation(unsupported, _ => throw new InvalidOperationException("Must bind first."));
        Assert.Throws<NotSupportedException>(() => IcebergDataWriter.Write(unread, Model(unsupported), _root));
        Assert.Empty(Directory.GetFiles(_root));
    }

    private static Schema TargetSchema() => new([new Field("id", Int64Type.Default, false),
        new Field("payload", new StructType([new Field("count", Int64Type.Default, false), new Field("added", StringType.Default, true),
            new Field("entries", new ListType(new Field("element", new StructType([new Field("amount", new Decimal128Type(12, 2), false),
                new Field("rates", new MapType(StringType.Default, DoubleType.Default), true)]), true)), true)]), true)], null);

    private static IEnumerable<Field> AllFields(IReadOnlyList<Field> fields)
    {
        foreach (var field in fields)
        {
            yield return field;
            var children = field.DataType switch
            {
                StructType structure => structure.Fields, ListType list => new[] { list.ValueField },
                MapType map => new[] { map.KeyField, map.ValueField }, _ => System.Array.Empty<Field>()
            };
            foreach (var child in AllFields(children)) yield return child;
        }
    }

    private static Relation Input(Schema schema, object?[][] rows, int batchRows, bool sliced = false) =>
        new(schema, token => ReadRows(schema, rows, batchRows, sliced, token));
    private static IEnumerable<RecordBatch> ReadRows(Schema schema, object?[][] rows, int batchRows, bool sliced, CancellationToken token)
    {
        for (int offset = 0; offset < rows.Length; offset += batchRows)
        {
            token.ThrowIfCancellationRequested();
            int count = Math.Min(batchRows, rows.Length - offset);
            using var full = new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                ArrowValues.Build(schema.GetFieldByIndex(column).DataType, sliced
                    ? new object?[] { null }.Concat(rows.Skip(offset).Take(count).Select(row => row[column])).Append(null)
                    : rows.Skip(offset).Take(count).Select(row => row[column]))), sliced ? count + 2 : count);
            yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count)
                .Select(column => ArrowArrayFactory.SliceShared(full.Column(column), sliced ? 1 : 0, count)), count);
        }
    }

    private static IcebergSchema Model(Schema schema)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///synthetic/nested-writer",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(json)).CurrentSchema;
    }

    private static void AssertPayload(object? expected, object? actual)
    {
        if (expected is object?[] values)
        {
            var other = Assert.IsType<object?[]>(actual);
            Assert.Equal(values.Length, other.Length);
            for (int index = 0; index < values.Length; index++) AssertPayload(values[index], other[index]);
        }
        else Assert.Equal(expected, actual);
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
