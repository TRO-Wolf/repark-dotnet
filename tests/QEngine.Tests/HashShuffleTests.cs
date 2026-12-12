using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class HashShuffleTests : IDisposable
{
    private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("qengine-shuffle-");
    private static readonly Schema Schema = new([new Field("id", Int32Type.Default, false)], null);
    private static RecordBatch Batch(int n) => new(Schema,
        [new Int32Array.Builder().AppendRange(Enumerable.Range(0, n)).Build()], n);

    [Fact]
    public void CancellationAfterACompletedInputBatchRemovesOnlyOwnedFiles()
    {
        using var cancel = new CancellationTokenSource();
        var unrelated = Path.Combine(directory.FullName, "other-writer");
        bool disposed = false;
        IEnumerable<RecordBatch> Source(CancellationToken token)
        {
            try
            {
                yield return Batch(8195);
                Assert.Equal(5, directory.GetFiles().Length);
                File.WriteAllText(unrelated, "existing content");
                cancel.Cancel();
                token.ThrowIfCancellationRequested();
            }
            finally { disposed = true; }
        }
        var relation = new Relation(Schema, Source);
        Assert.Throws<OperationCanceledException>(() =>
            HashShuffle.Write(relation, ["id"], 5, directory.FullName, 1 << 20, cancel.Token));
        Assert.True(disposed);
        Assert.Equal("existing content", File.ReadAllText(unrelated));
        Assert.Equal("other-writer", Assert.Single(directory.GetFiles()).Name);
    }

    [Fact]
    public void ValidatesPrivateDirectoryAndKeysBeforeEnumeratingInput()
    {
        var query = new Relation(Schema, _ => throw new InvalidOperationException("Unexpected input read"));
        Assert.Throws<ArgumentException>(() => HashShuffle.Write(query, ["ID"], 2, directory.FullName, 512));
        Assert.Throws<ArgumentException>(() => HashShuffle.Write(query, ["id"], 2, ".", 512));
        var existing = Path.Combine(directory.FullName, "bucket-00000.arrows");
        File.WriteAllText(existing, "previous publication");
        Assert.Throws<ArgumentException>(() => HashShuffle.Write(query, ["id"], 2, directory.FullName, 512));
        Assert.Equal("previous publication", File.ReadAllText(existing));
    }

    [Fact]
    public void SchemaDriftAndInputFailureReleaseAllFiles()
    {
        var other = new Schema([new Field("id", Int64Type.Default, false)], null);
        IEnumerable<RecordBatch> Drift(CancellationToken token)
        {
            yield return Batch(9);
            yield return new RecordBatch(other, [new Int64Array.Builder().Append(1).Build()], 1);
        }
        Assert.Throws<InvalidDataException>(() =>
            HashShuffle.Write(new Relation(Schema, Drift), ["id"], 7, directory.FullName, 1 << 20));
        Assert.Empty(directory.GetFiles());
        var query = new Relation(Schema, _ => throw new IOException("Input lost"));
        var error = Assert.Throws<IOException>(() => HashShuffle.Write(query, ["id"], 7, directory.FullName, 4096));
        Assert.Equal("Input lost", error.Message);
        Assert.Empty(directory.GetFiles());
    }

    [Fact]
    public void QuotaIncludesEmptySchemasAndEndMarkersAtMaxFanout()
    {
        var input = new Relation(Schema, _ => []);
        var parts = HashShuffle.Write(input, ["id"], HashShuffle.MaxBuckets, directory.FullName, 1 << 20);
        Assert.Equal(HashShuffle.MaxBuckets, parts.Count);
        foreach (var part in parts)
        {
            Assert.Equal(0, part.Rows);
            var file = new FileInfo(Path.Combine(directory.FullName, part.File));
            Assert.Equal(part.Bytes, file.Length);
            using (var reader = new ArrowStreamReader(file.OpenRead()))
            {
                Assert.Equal("id", reader.Schema.FieldsList.Single().Name);
                Assert.Null(reader.ReadNextRecordBatch());
            }
            file.Delete();
        }
        long bytes = parts.Sum(p => p.Bytes);
        var error = Assert.Throws<StateLimitException>(() =>
            HashShuffle.Write(input, ["id"], HashShuffle.MaxBuckets, directory.FullName, bytes - 1));
        Assert.Contains("maxOutputBytes", error.Message);
        Assert.Empty(directory.GetFiles());
    }

    public void Dispose() => directory.Delete(true);
}
