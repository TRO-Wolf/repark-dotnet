using System.Buffers.Binary;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Manifests;

public sealed class ManifestReaderTests
{
    private static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", name);
    private static string LocalPath(string uri) => Fixture(uri["iceberg-fixture://v2-deletes/".Length..].Replace('/', Path.DirectorySeparatorChar));

    [Theory]
    [InlineData("historical")]
    [InlineData("current")]
    public async Task ManifestListsAndEntriesMatchIndependentJavaOracle(string snapshotName)
    {
        using var expected = JsonDocument.Parse(await File.ReadAllTextAsync(Fixture("expected.json")));
        var snapshot = expected.RootElement.GetProperty(snapshotName);
        var reader = new IcebergManifestReader();
        await using var listStream = File.OpenRead(LocalPath(snapshot.GetProperty("manifestList").GetString()!));
        var manifests = await Collect(reader.ReadManifestListAsync(listStream));
        var oracleManifests = snapshot.GetProperty("manifests").EnumerateArray().ToArray();
        Assert.Equal(oracleManifests.Length, manifests.Count);
        List<IcebergManifestEntry> live = [];
        foreach (var oracle in oracleManifests)
        {
            string path = oracle.GetProperty("path").GetString()!;
            var manifest = Assert.Single(manifests, item => item.ManifestPath == path);
            Assert.Equal(oracle.GetProperty("length").GetInt64(), manifest.ManifestLength);
            Assert.Equal(oracle.GetProperty("partitionSpecId").GetInt32(), manifest.PartitionSpecId);
            Assert.Equal(oracle.GetProperty("content").GetInt32(), (int)manifest.Content);
            Assert.Equal(oracle.GetProperty("sequenceNumber").GetInt64(), manifest.SequenceNumber);
            Assert.Equal(oracle.GetProperty("minSequenceNumber").GetInt64(), manifest.MinSequenceNumber);
            Assert.Equal(oracle.GetProperty("snapshotId").GetInt64(), manifest.AddedSnapshotId);
            Assert.Equal(oracle.GetProperty("addedFilesCount").GetInt32(), manifest.AddedFilesCount);
            Assert.Equal(oracle.GetProperty("existingFilesCount").GetInt32(), manifest.ExistingFilesCount);
            Assert.Equal(oracle.GetProperty("deletedFilesCount").GetInt32(), manifest.DeletedFilesCount);
            await using var stream = File.OpenRead(LocalPath(path));
            var entries = await Collect(reader.ReadManifestAsync(stream, manifest));
            var oracleEntries = oracle.GetProperty("entries").EnumerateArray().ToArray();
            Assert.Equal(oracleEntries.Length, entries.Count);
            for (int i = 0; i < entries.Count; ++i)
            {
                var entry = entries[i];
                var oracleEntry = oracleEntries[i];
                Assert.Equal(oracleEntry.GetProperty("status").GetInt32(), (int)entry.Status);
                Assert.Equal(oracleEntry.GetProperty("snapshotId").GetInt64(), entry.SnapshotId);
                Assert.Equal(oracleEntry.GetProperty("sequenceNumber").ValueKind == JsonValueKind.Null
                    ? manifest.SequenceNumber : oracleEntry.GetProperty("sequenceNumber").GetInt64(), entry.SequenceNumber);
                Assert.Equal(oracleEntry.GetProperty("fileSequenceNumber").ValueKind == JsonValueKind.Null
                    ? manifest.SequenceNumber : oracleEntry.GetProperty("fileSequenceNumber").GetInt64(), entry.FileSequenceNumber);
                Assert.Equal(oracleEntry.GetProperty("path").GetString(), entry.DataFile.FilePath);
                Assert.Equal(oracleEntry.GetProperty("content").GetInt32(), (int)entry.DataFile.Content);
                if (entry.IsLive) live.Add(entry);
            }
            Assert.True(stream.CanRead); // The reader leaves its caller-owned stream open.
        }
        var tasks = snapshot.GetProperty("tasks").EnumerateArray().ToArray();
        var expectedFiles = tasks.Select(task => task.GetProperty("file"))
            .Concat(tasks.SelectMany(task => task.GetProperty("deletes").EnumerateArray()))
            .DistinctBy(file => file.GetProperty("path").GetString()).ToArray();
        Assert.Equal(expectedFiles.Length, live.Count);
        foreach (var file in expectedFiles)
        {
            var entry = Assert.Single(live, entry => entry.DataFile.FilePath == file.GetProperty("path").GetString());
            Assert.Equal(file.GetProperty("recordCount").GetInt64(), entry.DataFile.RecordCount);
            Assert.Equal(file.GetProperty("fileSizeInBytes").GetInt64(), entry.DataFile.FileSizeInBytes);
            Assert.Equal(file.GetProperty("dataSequenceNumber").GetInt64(), entry.SequenceNumber);
            Assert.Equal(file.GetProperty("fileSequenceNumber").GetInt64(), entry.FileSequenceNumber);
            Assert.Equal("PARQUET", entry.DataFile.FileFormat);
            Assert.Empty(entry.DataFile.Partition);
            if (file.GetProperty("equalityFieldIds").ValueKind == JsonValueKind.Null) Assert.Null(entry.DataFile.EqualityIds);
            else Assert.Equal(file.GetProperty("equalityFieldIds").EnumerateArray().Select(id => id.GetInt32()), entry.DataFile.EqualityIds);
        }
    }

    [Fact]
    public async Task ReadsJavaMetricsWithoutTreatingMissingBoundsAsKnown()
    {
        var manifest = new IcebergManifest("fixture", 6648, 0, IcebergManifestContent.Data, 1, 1, 1001);
        await using var input = File.OpenRead(Fixture("metadata/manifest-1000-m0.avro"));
        var entries = await Collect(new IcebergManifestReader().ReadManifestAsync(input, manifest));
        var first = entries[0].DataFile;
        Assert.Equal(4, first.ValueCounts![1]);
        Assert.Equal(0, first.NullValueCounts![1]);
        Assert.Equal(1, first.NullValueCounts[2]);
        Assert.Equal(1, BinaryPrimitives.ReadInt32LittleEndian(first.LowerBounds![1]));
        Assert.Equal(4, BinaryPrimitives.ReadInt32LittleEndian(first.UpperBounds![1]));
        Assert.False(first.LowerBounds.ContainsKey(999));
    }

    [Theory]
    [InlineData("deflate")]
    [InlineData("null")]
    public async Task IndependentMixedStatusManifestUsesWriterSpecAndExcludesDeletedFiles(string codec)
    {
        string path = Fixture($"contracts/mixed-status-spec1.{codec}.avro");
        var descriptor = new IcebergManifest(path, new FileInfo(path).Length, 1, IcebergManifestContent.Data, 3, 1, 1003);
        await using var input = File.OpenRead(path);
        var entries = await Collect(new IcebergManifestReader().ReadManifestAsync(input, descriptor));
        Assert.Equal(new[] { IcebergEntryStatus.Added, IcebergEntryStatus.Existing, IcebergEntryStatus.Deleted }, entries.Select(entry => entry.Status));
        Assert.Equal(new long[] { 3, 1, 1 }, entries.Select(entry => entry.SequenceNumber));
        Assert.Equal(new long[] { 3, 1, 1 }, entries.Select(entry => entry.FileSequenceNumber));
        Assert.Equal(new long[] { 1003, 1001, 1003 }, entries.Select(entry => entry.SnapshotId));
        Assert.Equal(new[] { 10, 20, 30 }, entries.Select(entry => Assert.IsType<int>(entry.DataFile.Partition[1000])));
        input.Position = 0;
        var live = await Collect(new IcebergManifestReader().ReadLiveEntriesAsync(input, descriptor));
        Assert.Equal(new[] { entries[0].DataFile.FilePath, entries[1].DataFile.FilePath }, live.Select(entry => entry.DataFile.FilePath));
    }

    [Fact]
    public async Task IndependentNullCodecManifestListMatchesDeflateList()
    {
        var reader = new IcebergManifestReader();
        await using var uncompressed = File.OpenRead(Fixture("contracts/historical-list.null.avro"));
        await using var compressed = File.OpenRead(Fixture("metadata/snap-1001-1.avro"));
        var left = Assert.Single(await Collect(reader.ReadManifestListAsync(uncompressed)));
        var right = Assert.Single(await Collect(reader.ReadManifestListAsync(compressed)));
        Assert.Equal(right.ManifestPath, left.ManifestPath);
        Assert.Equal(right.ManifestLength, left.ManifestLength);
        Assert.Equal(right.AddedSnapshotId, left.AddedSnapshotId);
        Assert.Equal(right.SequenceNumber, left.SequenceNumber);
        Assert.Equal(right.AddedFilesCount, left.AddedFilesCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ResolvesReorderedRenamedFieldsAndPartitionIds(bool deflate)
    {
        using var input = SyntheticManifest(status: 1, dataSequence: 3, fileSequence: null, deflate: deflate);
        var descriptor = Descriptor();
        var entry = Assert.Single(await Collect(new IcebergManifestReader().ReadManifestAsync(input, descriptor)));
        Assert.Equal(1234, entry.SnapshotId); // Nullable snapshot inherits for every status.
        Assert.Equal(3, entry.SequenceNumber); // Explicit older data age survives inheritance.
        Assert.Equal(7, entry.FileSequenceNumber);
        Assert.Equal("data.parquet", entry.DataFile.FilePath);
        Assert.Equal(-4, entry.DataFile.Partition[1000]);
        Assert.Equal("renamed_partition", entry.DataFile.PartitionFieldNames[1000]);
        Assert.Equal(1, entry.DataFile.RecordCount);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task ExistingAndDeletedEntriesRequireExplicitV2Sequences(int status)
    {
        using var input = SyntheticManifest(status: status, dataSequence: null, fileSequence: null);
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(input, Descriptor())));
    }

    [Fact]
    public async Task LiveDiscoveryOmitsDeletedEntries()
    {
        using var input = SyntheticManifest(status: 2, dataSequence: 2, fileSequence: 3);
        Assert.Empty(await Collect(new IcebergManifestReader().ReadLiveEntriesAsync(input, Descriptor())));
    }

    [Theory]
    [InlineData(3)]
    [InlineData(-1)]
    public async Task RejectsInvalidEntryStatus(int status)
    {
        using var input = SyntheticManifest(status: status);
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(input, Descriptor())));
    }

    [Fact]
    public async Task RejectsManifestContentAndPartitionSpecDisagreement()
    {
        using var wrongContent = SyntheticManifest();
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(wrongContent, Descriptor() with { Content = IcebergManifestContent.Deletes })));
        using var wrongSpec = SyntheticManifest();
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(wrongSpec, Descriptor() with { PartitionSpecId = 9 })));
    }

    [Fact]
    public async Task RejectsEncryptionAndUnsupportedFormatsBeforeExposingEntries()
    {
        using var encrypted = SyntheticManifest(encrypted: true);
        await Assert.ThrowsAsync<NotSupportedException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(encrypted, Descriptor())));
        using var future = SyntheticManifest(version: 4);
        await Assert.ThrowsAsync<NotSupportedException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(future, Descriptor())));
    }

    [Theory]
    [InlineData("header")]
    [InlineData("container")]
    [InlineData("encoded")]
    [InlineData("decoded")]
    [InlineData("records")]
    [InlineData("value")]
    public async Task EnforcesReadBounds(string bound)
    {
        var options = bound switch
        {
            "header" => new IcebergManifestReadOptions { MaxHeaderBytes = 10 },
            "container" => new IcebergManifestReadOptions { MaxContainerBytes = 20 },
            "encoded" => new IcebergManifestReadOptions { MaxBlockBytes = 1 },
            "decoded" => new IcebergManifestReadOptions { MaxDecompressedBlockBytes = 1 },
            "records" => new IcebergManifestReadOptions { MaxRecords = 1 },
            _ => new IcebergManifestReadOptions { MaxValueBytes = 1 }
        };
        await using var input = File.OpenRead(Fixture("metadata/manifest-1000-m0.avro"));
        var manifest = new IcebergManifest("fixture", input.Length, 0, IcebergManifestContent.Data, 1, 1, 1001);
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader(options).ReadManifestAsync(input, manifest)));
    }

    [Fact]
    public async Task RejectsCorruptContainerMagicSyncAndTruncation()
    {
        byte[] original = await File.ReadAllBytesAsync(Fixture("metadata/snap-1001-1.avro"));
        byte[] badMagic = (byte[])original.Clone();
        badMagic[0] ^= 0x01;
        byte[] badSync = (byte[])original.Clone();
        badSync[^1] ^= 0x01;
        foreach (byte[] bytes in new[] { badMagic, badSync, original[..^2] })
        {
            using var input = new MemoryStream(bytes);
            await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergManifestReader().ReadManifestListAsync(input)));
        }
    }

    [Fact]
    public async Task RejectsUnsupportedCodecWithoutReadingRecordData()
    {
        using var input = Container(Schema, [], "snappy");
        await Assert.ThrowsAsync<NotSupportedException>(() => Collect(new IcebergManifestReader().ReadManifestListAsync(input)));
    }

    [Fact]
    public async Task CancellationStopsBeforeAnyRead()
    {
        using var source = new CancellationTokenSource();
        source.Cancel();
        using var input = SyntheticManifest();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Collect(new IcebergManifestReader().ReadManifestAsync(input, Descriptor(), source.Token)));
        Assert.Equal(0, input.Position);
    }

    private static IcebergManifest Descriptor() => new("manifest.avro", 1, 1, IcebergManifestContent.Data, 7, 2, 1234);

    // Synthetic wire contracts cover malformed inputs and writer schema resolution. Java files
    // above, rather than this encoder, are the interoperability oracle.
    private const string Schema = """
        {"type":"record","name":"renamed_entry","fields":[
          {"name":"renamed_file","field-id":2,"type":{"type":"record","name":"file","fields":[
            {"name":"content","field-id":134,"type":"int"},
            {"name":"path_after_rename","field-id":100,"type":"string"},
            {"name":"file_format","field-id":101,"type":"string"},
            {"name":"partition","field-id":102,"type":{"type":"record","name":"partition","fields":[
              {"name":"renamed_partition","field-id":1000,"type":["int","null"]}]}},
            {"name":"record_count","field-id":103,"type":"long"},
            {"name":"file_size_in_bytes","field-id":104,"type":"long"},
            {"name":"key_metadata","field-id":131,"type":["null","bytes"]}]}},
          {"name":"file_seq","field-id":4,"type":["long","null"]},
          {"name":"data_seq","field-id":3,"type":["null","long"]},
          {"name":"extra","type":{"type":"enum","name":"extra_enum","symbols":["ONE","TWO"]}},
          {"name":"snap","field-id":1,"type":["null","long"]},
          {"name":"status","field-id":0,"type":"int"}]}
        """;

    private static MemoryStream SyntheticManifest(int status = 1, long? dataSequence = null, long? fileSequence = null,
        bool deflate = false, bool encrypted = false, int version = 2)
    {
        using var data = new MemoryStream();
        Long(data, 0); // data content
        String(data, "data.parquet");
        String(data, "parquet");
        Long(data, 0); Long(data, -4); // partition union int branch
        Long(data, 1); Long(data, 100);
        Long(data, encrypted ? 1 : 0);
        if (encrypted) Blob(data, [1, 2, 3]);
        Long(data, fileSequence is null ? 1 : 0);
        if (fileSequence is { } file) Long(data, file);
        Long(data, dataSequence is null ? 0 : 1);
        if (dataSequence is { } sequence) Long(data, sequence);
        Long(data, 1); // extra enum TWO
        Long(data, 0); // null snapshot
        Long(data, status);
        return Container(Schema, data.ToArray(), deflate ? "deflate" : "null", version: version);
    }

    private static MemoryStream Container(string schema, byte[] record, string codec, int version = 2)
    {
        var output = new MemoryStream();
        output.Write("Obj\u0001"u8);
        Long(output, 5);
        String(output, "avro.schema"); String(output, schema);
        String(output, "avro.codec"); String(output, codec);
        String(output, "format-version"); String(output, version.ToString(System.Globalization.CultureInfo.InvariantCulture));
        String(output, "partition-spec-id"); String(output, "1");
        String(output, "content"); String(output, "data");
        Long(output, 0);
        byte[] sync = Enumerable.Range(0, 16).Select(i => (byte)i).ToArray();
        output.Write(sync);
        if (record.Length > 0)
        {
            if (codec == "deflate")
            {
                using var compressed = new MemoryStream();
                using (var compressor = new DeflateStream(compressed, CompressionLevel.Fastest, leaveOpen: true)) compressor.Write(record);
                record = compressed.ToArray();
            }
            Long(output, 1); Blob(output, record); output.Write(sync);
        }
        output.Position = 0;
        return output;
    }

    private static void String(Stream stream, string value) => Blob(stream, Encoding.UTF8.GetBytes(value));
    private static void Blob(Stream stream, byte[] value) { Long(stream, value.Length); stream.Write(value); }
    private static void Long(Stream stream, long value)
    {
        ulong encoded = (ulong)((value << 1) ^ (value >> 63));
        while (encoded >= 128) { stream.WriteByte((byte)(encoded | 128)); encoded >>= 7; }
        stream.WriteByte((byte)encoded);
    }

    private static async Task<List<T>> Collect<T>(IAsyncEnumerable<T> source)
    {
        List<T> result = [];
        await foreach (var item in source) result.Add(item);
        return result;
    }
}
