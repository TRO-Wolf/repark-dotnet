using System.Numerics;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Manifests;

public sealed class ManifestWriterTests
{
    private static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", name);
    private static string LocalPath(string uri) => Fixture(uri["iceberg-fixture://v2-deletes/".Length..].Replace('/', Path.DirectorySeparatorChar));

    [Theory]
    [InlineData("null")]
    [InlineData("deflate")]
    public async Task WritesJavaCurrentSnapshotMetadataWithNativeV2Writer(string codec)
    {
        var metadata = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v3.metadata.json")));
        var reader = new IcebergManifestReader();
        var writer = new IcebergManifestWriter(new IcebergManifestWriteOptions { Codec = codec, TargetBlockBytes = 128 });
        await using var originalList = File.OpenRead(Fixture("metadata/snap-1002-1.avro"));
        var manifests = await Collect(reader.ReadManifestListAsync(originalList));
        List<IcebergManifest> rewritten = [];
        List<object> expected = [];
        string? interop = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_MANIFEST_INTEROP_DIR");
        if (interop is not null) Directory.CreateDirectory(interop);
        for (int i = 0; i < manifests.Count; ++i)
        {
            var original = manifests[i];
            await using var input = File.OpenRead(LocalPath(original.ManifestPath));
            var entries = await Collect(reader.ReadManifestAsync(input, original));
            using var output = new MemoryStream();
            string name = $"java-rewrite-{codec}-{i}.avro";
            string path = interop is null ? name : Path.Combine(interop, name);
            var descriptor = await writer.WriteManifestAsync(output, path, metadata.CurrentSchema,
                metadata.PartitionSpecs.Single(spec => spec.SpecId == original.PartitionSpecId), original.Content,
                original.AddedSnapshotId, original.SequenceNumber, entries.Select(entry => new IcebergManifestWriteEntry(
                    entry.Status, entry.Status == IcebergEntryStatus.Added ? null : entry.SnapshotId,
                    entry.Status == IcebergEntryStatus.Added ? null : entry.SequenceNumber,
                    entry.Status == IcebergEntryStatus.Added ? null : entry.FileSequenceNumber, entry.DataFile)));
            Assert.Equal(output.Length, descriptor.ManifestLength);
            Assert.Equal(original.AddedFilesCount, descriptor.AddedFilesCount);
            Assert.Equal(original.ExistingFilesCount, descriptor.ExistingFilesCount);
            Assert.Equal(original.DeletedFilesCount, descriptor.DeletedFilesCount);
            Assert.Equal(original.MinSequenceNumber, descriptor.MinSequenceNumber);
            Assert.True(output.CanWrite);
            output.Position = 0;
            var roundTrip = await Collect(reader.ReadManifestAsync(output, descriptor));
            Assert.Equal(entries.Count, roundTrip.Count);
            for (int j = 0; j < entries.Count; ++j) AssertEquivalent(entries[j], roundTrip[j]);
            rewritten.Add(descriptor);
            expected.Add(Oracle(descriptor, entries));
            if (interop is not null) await File.WriteAllBytesAsync(path, output.ToArray());
        }
        using var listOutput = new MemoryStream();
        long length = await writer.WriteManifestListAsync(listOutput, 1002, 1001, 2, rewritten);
        Assert.Equal(listOutput.Length, length);
        listOutput.Position = 0;
        var listed = await Collect(reader.ReadManifestListAsync(listOutput));
        Assert.Equal(rewritten, listed);
        if (interop is not null)
        {
            await File.WriteAllBytesAsync(Path.Combine(interop, $"java-rewrite-{codec}-list.avro"), listOutput.ToArray());
            await File.WriteAllTextAsync(Path.Combine(interop, $"java-rewrite-{codec}-expected.json"), JsonSerializer.Serialize(expected));
        }
    }

    [Theory]
    [InlineData("null")]
    [InlineData("deflate")]
    public async Task WritesMixedStatusEvolvedSpecAndSummarizesOnlyLiveSequences(string codec)
    {
        var metadata = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v3.metadata.json")));
        var spec = new IcebergPartitionSpec(1, [new IcebergPartitionField(1, 1000, "id", "identity")]);
        var inputDescriptor = new IcebergManifest("fixture", 1, 1, IcebergManifestContent.Data, 3, 1, 1003);
        await using var input = File.OpenRead(Fixture($"contracts/mixed-status-spec1.{codec}.avro"));
        var entries = await Collect(new IcebergManifestReader().ReadManifestAsync(input, inputDescriptor));
        using var output = new MemoryStream();
        var writer = new IcebergManifestWriter(new IcebergManifestWriteOptions { Codec = codec, TargetBlockBytes = 1 });
        string? interop = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_MANIFEST_INTEROP_DIR");
        string name = $"mixed-{codec}.avro";
        string path = interop is null ? name : Path.Combine(interop, name);
        var descriptor = await writer.WriteManifestAsync(output, path, metadata.CurrentSchema, spec,
            IcebergManifestContent.Data, 1003, 3, entries.Select(entry => new IcebergManifestWriteEntry(entry.Status,
                entry.SnapshotId, entry.Status == IcebergEntryStatus.Added ? null : entry.SequenceNumber,
                entry.Status == IcebergEntryStatus.Added ? null : entry.FileSequenceNumber, entry.DataFile)));
        Assert.Equal(1, descriptor.AddedFilesCount);
        Assert.Equal(1, descriptor.ExistingFilesCount);
        Assert.Equal(1, descriptor.DeletedFilesCount);
        Assert.Equal(1, descriptor.MinSequenceNumber);
        output.Position = 0;
        var roundTrip = await Collect(new IcebergManifestReader().ReadManifestAsync(output, descriptor));
        for (int i = 0; i < entries.Count; ++i) AssertEquivalent(entries[i], roundTrip[i]);
        if (interop is not null)
        {
            Directory.CreateDirectory(interop);
            await File.WriteAllBytesAsync(path, output.ToArray());
            using var list = new MemoryStream();
            await writer.WriteManifestListAsync(list, 1003, 1002, 3, new[] { descriptor });
            await File.WriteAllBytesAsync(Path.Combine(interop, $"mixed-{codec}-list.avro"), list.ToArray());
            await File.WriteAllTextAsync(Path.Combine(interop, $"mixed-{codec}-expected.json"), JsonSerializer.Serialize(new[] { Oracle(descriptor, entries) }));
        }
    }

    [Fact]
    public async Task WritesTypedPartitionTuplesUsingTransformOutputTypes()
    {
        var sourceTypes = new[]
        {
            new IcebergPrimitiveType("boolean"), new IcebergPrimitiveType("int"), new IcebergPrimitiveType("long"),
            new IcebergPrimitiveType("float"), new IcebergPrimitiveType("double"), new IcebergPrimitiveType("string"),
            new IcebergPrimitiveType("date"), new IcebergPrimitiveType("time"), new IcebergPrimitiveType("timestamp"),
            new IcebergPrimitiveType("timestamptz"), new IcebergPrimitiveType("uuid"), new IcebergPrimitiveType("binary"),
            new IcebergPrimitiveType("fixed[4]", length: 4), new IcebergPrimitiveType("decimal(9,2)", precision: 9, scale: 2)
        };
        var fields = sourceTypes.Select((type, i) => new IcebergNestedField(i + 1, "source_" + i, false, type)).ToArray();
        var schema = new IcebergSchema(0, fields, [], fields.ToDictionary(field => field.Id));
        var partitionFields = fields.Select((field, i) => new IcebergPartitionField(field.Id, 1000 + i, "p_" + i, "identity"))
            .Concat([new IcebergPartitionField(3, 1014, "bucket", "bucket[16]"), new IcebergPartitionField(2, 1015, "truncated", "truncate[5]"),
                new IcebergPartitionField(9, 1016, "day", "day"), new IcebergPartitionField(2, 1017, "void_value", "void")]).ToArray();
        var spec = new IcebergPartitionSpec(2, partitionFields);
        Guid uuid = Guid.Parse("12345678-1234-4321-8765-123456789abc");
        object?[] values = [true, -3, -4L, 1.5f, -2.5d, "λ", new DateOnly(1969, 12, 31), new TimeOnly(1, 0),
            new DateTime(1969, 12, 31, 23, 59, 59, DateTimeKind.Unspecified).AddTicks(9_999_990),
            new DateTimeOffset(1969, 12, 31, 23, 59, 59, TimeSpan.Zero).AddTicks(9_999_990),
            uuid, new byte[] { 0, 1, 255 }, new byte[] { 1, 2, 3, 4 }, -123.45m, 12, -5, -1, null];
        var data = FileDescriptor() with { Partition = partitionFields.Select((field, i) => (field.FieldId, values[i])).ToDictionary(pair => pair.FieldId, pair => pair.Item2) };
        using var output = new MemoryStream();
        var writer = new IcebergManifestWriter();
        string? interop = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_MANIFEST_INTEROP_DIR");
        string path = interop is null ? "typed.avro" : Path.Combine(interop, "typed.avro");
        var descriptor = await writer.WriteManifestAsync(output, path, schema, spec, IcebergManifestContent.Data, 1004, 4,
            new[] { new IcebergManifestWriteEntry(IcebergEntryStatus.Added, null, null, null, data) });
        output.Position = 0;
        var roundTrip = Assert.Single(await Collect(new IcebergManifestReader().ReadManifestAsync(output, descriptor)));
        var partition = roundTrip.DataFile.Partition;
        Assert.Equal(-1, partition[1006]);
        Assert.Equal(3_600_000_000L, partition[1007]);
        Assert.Equal(-1L, partition[1008]);
        Assert.Equal(-1L, partition[1009]);
        Assert.Equal(uuid.ToByteArray(bigEndian: true), Assert.IsType<byte[]>(partition[1010]));
        Assert.Equal(new BigInteger(-12345), new BigInteger(Assert.IsType<byte[]>(partition[1013]), isUnsigned: false, isBigEndian: true));
        Assert.Equal(12, partition[1014]);
        Assert.Null(partition[1017]);
        if (interop is not null)
        {
            Directory.CreateDirectory(interop);
            await File.WriteAllBytesAsync(path, output.ToArray());
            using var list = new MemoryStream();
            await writer.WriteManifestListAsync(list, 1004, 1003, 4, new[] { descriptor });
            await File.WriteAllBytesAsync(Path.Combine(interop, "typed-list.avro"), list.ToArray());
            await File.WriteAllTextAsync(Path.Combine(interop, "typed-expected.json"), JsonSerializer.Serialize(new[] { Oracle(descriptor, new[] { roundTrip }) }));
        }
    }

    [Fact]
    public async Task WritesEmptyManifestAndEmptyManifestList()
    {
        var metadata = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v1.metadata.json")));
        var writer = new IcebergManifestWriter();
        using var output = new MemoryStream();
        var descriptor = await writer.WriteManifestAsync(output, "empty.avro", metadata.CurrentSchema, metadata.PartitionSpecs[0],
            IcebergManifestContent.Data, 1003, 3, Array.Empty<IcebergManifestWriteEntry>());
        Assert.Equal(0, descriptor.AddedFilesCount);
        Assert.Equal(3, descriptor.MinSequenceNumber);
        output.Position = 0;
        Assert.Empty(await Collect(new IcebergManifestReader().ReadManifestAsync(output, descriptor)));
        using var list = new MemoryStream();
        await writer.WriteManifestListAsync(list, 1003, 1002, 3, Array.Empty<IcebergManifest>());
        list.Position = 0;
        Assert.Empty(await Collect(new IcebergManifestReader().ReadManifestListAsync(list)));
    }

    [Fact]
    public async Task RejectsUnassignedExistingSequencesAndWrongPartitionTuple()
    {
        var metadata = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v1.metadata.json")));
        var writer = new IcebergManifestWriter();
        using var output = new MemoryStream();
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.WriteManifestAsync(output, "bad.avro", metadata.CurrentSchema,
            metadata.PartitionSpecs[0], IcebergManifestContent.Data, 1, 1,
            new[] { new IcebergManifestWriteEntry(IcebergEntryStatus.Existing, 1, null, null, FileDescriptor()) }));
        using var badPartition = new MemoryStream();
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.WriteManifestAsync(badPartition, "bad.avro", metadata.CurrentSchema,
            metadata.PartitionSpecs[0], IcebergManifestContent.Data, 1, 1,
            new[] { new IcebergManifestWriteEntry(IcebergEntryStatus.Added, 1, null, null,
                FileDescriptor() with { Partition = new Dictionary<int, object?> { [1000] = 2 } }) }));
    }

    [Fact]
    public async Task WritingHonorsCancellationAndBounds()
    {
        var metadata = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v1.metadata.json")));
        using var source = new CancellationTokenSource(); source.Cancel();
        using var output = new MemoryStream();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => new IcebergManifestWriter().WriteManifestListAsync(output, 1, null, 1,
            Array.Empty<IcebergManifest>(), source.Token));
        Assert.Equal(0, output.Length);
        using var bounded = new MemoryStream();
        var writer = new IcebergManifestWriter(new IcebergManifestWriteOptions
        {
            Limits = new IcebergManifestReadOptions { MaxRecords = 1 }
        });
        var entry = new IcebergManifestWriteEntry(IcebergEntryStatus.Added, 1, null, null, FileDescriptor());
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.WriteManifestAsync(bounded, "bad.avro", metadata.CurrentSchema,
            metadata.PartitionSpecs[0], IcebergManifestContent.Data, 1, 1, new[] { entry, entry }));
        Assert.True(bounded.CanWrite);
    }

    private static IcebergDataFile FileDescriptor() => new()
    {
        Content = IcebergFileContent.Data, FilePath = "not-opened.parquet", FileFormat = "PARQUET",
        Partition = new Dictionary<int, object?>(), RecordCount = 1, FileSizeInBytes = 100
    };

    private static void AssertEquivalent(IcebergManifestEntry expected, IcebergManifestEntry actual)
    {
        Assert.Equal(expected.Status, actual.Status);
        Assert.Equal(expected.SnapshotId, actual.SnapshotId);
        Assert.Equal(expected.SequenceNumber, actual.SequenceNumber);
        Assert.Equal(expected.FileSequenceNumber, actual.FileSequenceNumber);
        Assert.Equal(expected.DataFile.FilePath, actual.DataFile.FilePath);
        Assert.Equal(expected.DataFile.Content, actual.DataFile.Content);
        Assert.Equal(expected.DataFile.RecordCount, actual.DataFile.RecordCount);
        Assert.Equal(expected.DataFile.FileSizeInBytes, actual.DataFile.FileSizeInBytes);
        Assert.Equal(JsonSerializer.Serialize(expected.DataFile.Partition), JsonSerializer.Serialize(actual.DataFile.Partition));
        Assert.Equal(JsonSerializer.Serialize(expected.DataFile.ValueCounts), JsonSerializer.Serialize(actual.DataFile.ValueCounts));
        Assert.Equal(JsonSerializer.Serialize(expected.DataFile.LowerBounds), JsonSerializer.Serialize(actual.DataFile.LowerBounds));
        Assert.Equal(expected.DataFile.EqualityIds, actual.DataFile.EqualityIds);
    }

    private static object Oracle(IcebergManifest manifest, IEnumerable<IcebergManifestEntry> entries) => new
    {
        path = manifest.ManifestPath, content = (int)manifest.Content, specId = manifest.PartitionSpecId,
        snapshotId = manifest.AddedSnapshotId, sequence = manifest.SequenceNumber, minSequence = manifest.MinSequenceNumber,
        length = manifest.ManifestLength,
        entries = entries.Select(entry => new
        {
            status = (int)entry.Status, snapshotId = entry.SnapshotId, sequence = entry.SequenceNumber, fileSequence = entry.FileSequenceNumber,
            path = entry.DataFile.FilePath, content = (int)entry.DataFile.Content, records = entry.DataFile.RecordCount,
            size = entry.DataFile.FileSizeInBytes, equalityIds = entry.DataFile.EqualityIds,
            valueCounts = entry.DataFile.ValueCounts, lowerBounds = entry.DataFile.LowerBounds,
            partitionCount = entry.DataFile.Partition.Count
        })
    };

    private static async Task<List<T>> Collect<T>(IAsyncEnumerable<T> source)
    {
        List<T> result = [];
        await foreach (var item in source) result.Add(item);
        return result;
    }
}
