using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed class IcebergS3ProjectedReadTests : IDisposable
{
    private const string Location = "s3://fixture-bucket/allowed/projected.parquet";
    private const string Tag = "\"immutable-etag\"";
    private const int TailBytes = 64 * 1024;
    private const int RangeBytes = 4096;
    private readonly string scratch = Path.Combine(Path.GetTempPath(), "qengine-projected-s3-" + Guid.NewGuid().ToString("N"));
    private static readonly byte[] Data = CreateData();
    private static readonly IcebergS3ObjectIdentity Identity = new(Location, Data.Length, Tag, "version+/?one");
    private static readonly IcebergSparseReadPlan Plan = new(
        [new(0, 4), new(16_384, 8192), new(65_536, 8192), new(131_072, 8192), new(196_608, 8192)], new HashSet<int> { 1, 3 });
    private static long ProjectedBytes => TailBytes + Plan.Ranges.Sum(range => range.Length);

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    public async Task ParallelReadsRespectConfiguredLimitAndPreserveExactSparseBytes(int limit)
    {
        if (OperatingSystem.IsWindows()) return;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var handler = new GatedHandler(limit) { CompleteHeaderLast = limit > 1 };
        using var http = new HttpClient(handler);
        using var files = Files(http, limit);
        var pending = files.StageProjectedAsync(Identity, FooterPlan, deadline.Token).AsTask();
        await handler.AtCapacity.Task.WaitAsync(deadline.Token);
        Assert.Equal(limit, handler.Active);
        Assert.Equal(limit, handler.Requests.Count(range => range.Offset < Data.Length - TailBytes));
        Assert.False(pending.IsCompleted);
        handler.Release.TrySetResult();
        using (var staged = (await pending).File)
        {
            byte[] expected = new byte[Data.Length];
            foreach (var range in Plan.Ranges.Append(new(Data.Length - TailBytes, TailBytes)))
                Data.AsSpan((int)range.Offset, (int)range.Length).CopyTo(expected.AsSpan((int)range.Offset));
            Assert.Equal(expected, await File.ReadAllBytesAsync(staged.Path, deadline.Token));
            Assert.Equal(ProjectedBytes, files.ReservedScratchBytes);
        }
        Assert.Equal(limit, handler.Peak);
        Assert.Equal(0, handler.Active);
        if (limit > 1) Assert.NotEqual(0, handler.Completed.First());
        Assert.Equal(ProjectedBytes, files.Transfer.FetchedBytes);
        Assert.Equal(handler.Requests.Count, files.Transfer.GetRequests);
        Assert.Equal(ProjectedBytes, handler.Requests.Sum(range => range.Length));
        Assert.All(handler.Requests, range => Assert.InRange(range.Length, 1, RangeBytes));
        AssertClean(files);
    }

    [Theory]
    [InlineData("etag")]
    [InlineData("version")]
    public async Task AFailedParallelFenceCancelsAndDrainsPeersBeforeDeletingTheFile(string failure)
    {
        if (OperatingSystem.IsWindows()) return;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var handler = new GatedHandler(3) { HeaderFailure = failure };
        using var http = new HttpClient(handler);
        using var files = Files(http, 3);
        var pending = files.StageProjectedAsync(Identity, FooterPlan, deadline.Token).AsTask();
        await handler.AtCapacity.Task.WaitAsync(deadline.Token);
        handler.Release.TrySetResult();
        await Assert.ThrowsAsync<InvalidDataException>(async () => await pending);
        Assert.Equal(0, handler.Active);
        AssertClean(files);

        // MaxStagedFiles is one: a subsequent lease also verifies the file-count reservation was released.
        handler.HeaderFailure = null;
        using (var retry = (await files.StageProjectedAsync(Identity, FooterPlan, deadline.Token)).File)
            Assert.Equal(ProjectedBytes, files.ReservedScratchBytes);
        AssertClean(files);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancellationAndDisposalDrainParallelReadsAndReleaseReservations(bool dispose)
    {
        if (OperatingSystem.IsWindows()) return;
        using var cancelled = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var handler = new GatedHandler(3);
        using var http = new HttpClient(handler);
        using var files = Files(http, 3);
        var pending = files.StageProjectedAsync(Identity, FooterPlan, cancelled.Token).AsTask();
        await handler.AtCapacity.Task.WaitAsync(cancelled.Token);
        if (dispose) files.Dispose();
        else await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await pending);
        Assert.Equal(0, handler.Active);
        AssertClean(files);
        if (!dispose)
        {
            handler.Release.TrySetResult();
            using var retry = (await files.StageProjectedAsync(Identity, FooterPlan, default)).File;
            Assert.Equal(ProjectedBytes, files.ReservedScratchBytes);
        }
    }

    [Fact]
    public async Task ScratchPreflightRejectsTheWholeProjectionBeforeAnyDataRequest()
    {
        if (OperatingSystem.IsWindows()) return;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var handler = new GatedHandler(3);
        using var http = new HttpClient(handler);
        using var files = Files(http, 3, ProjectedBytes - 1);
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await files.StageProjectedAsync(Identity, FooterPlan, deadline.Token));
        Assert.All(handler.Requests, range => Assert.True(range.Offset >= Data.Length - TailBytes));
        Assert.Equal(TailBytes, files.Transfer.FetchedBytes);
        AssertClean(files);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(33)]
    [InlineData(int.MaxValue)]
    public void RejectsAnUnboundedOrNonpositiveRequestLimitBeforeHttp(int limit)
    {
        using var handler = new GatedHandler(1);
        using var http = new HttpClient(handler);
        Assert.Throws<ArgumentOutOfRangeException>(() => Files(http, limit));
        Assert.Empty(handler.Requests);
    }

    private IcebergS3FileIO Files(HttpClient http, int concurrency, long maxScratch = 1 << 20) => new(http,
        new Uri("http://127.0.0.1:1/"), "us-east-1", [new("fixture-bucket", "allowed/")], new Credentials(), new(scratch)
        {
            MaxConcurrentRequests = concurrency, MaxRangeBytes = RangeBytes, MaxRetries = 0,
            MaxStagedFiles = 1, MaxScratchBytes = maxScratch
        });

    private static IcebergSparseReadPlan FooterPlan(string path, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        using var file = File.OpenRead(path);
        file.Position = file.Length - 8;
        Span<byte> footer = stackalloc byte[8];
        file.ReadExactly(footer);
        Assert.Equal(32, BinaryPrimitives.ReadInt32LittleEndian(footer));
        Assert.True(footer[4..].SequenceEqual("PAR1"u8));
        return Plan;
    }

    private static byte[] CreateData()
    {
        byte[] data = new byte[512 * 1024];
        for (int i = 0; i < data.Length; i++) data[i] = (byte)(i % 251);
        "PAR1"u8.CopyTo(data);
        BinaryPrimitives.WriteInt32LittleEndian(data.AsSpan(data.Length - 8), 32);
        "PAR1"u8.CopyTo(data.AsSpan(data.Length - 4));
        return data;
    }

    private void AssertClean(IcebergS3FileIO files)
    {
        Assert.Equal(0, files.ReservedScratchBytes);
        Assert.Empty(Directory.EnumerateFiles(scratch));
    }

    private sealed class Credentials : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("FAKEACCESS", "fake-secret"));
    }

    private sealed class GatedHandler(int capacity) : HttpMessageHandler
    {
        private int active, peak;
        private readonly TaskCompletionSource nonHeaderCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AtCapacity { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<IcebergByteRange> Requests { get; } = new();
        public ConcurrentQueue<long> Completed { get; } = new();
        public int Active => Volatile.Read(ref active);
        public int Peak => Volatile.Read(ref peak);
        public bool CompleteHeaderLast { get; init; }
        public string? HeaderFailure { get; set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            // This injected handler never opens a socket. Every request must remain pinned to the same version.
            Assert.Equal("http://127.0.0.1:1/fixture-bucket/allowed/projected.parquet?versionId=version%2B%2F%3Fone", request.RequestUri!.AbsoluteUri);
            Assert.Equal(Tag, request.Headers.IfMatch.Single().ToString());
            var requested = request.Headers.Range!.Ranges.Single();
            long start = requested.From!.Value, end = requested.To!.Value;
            Requests.Enqueue(new(start, end - start + 1));
            if (start >= Data.Length - TailBytes) return Response();
            int current = Interlocked.Increment(ref active);
            int observed;
            do { observed = Volatile.Read(ref peak); }
            while (current > observed && Interlocked.CompareExchange(ref peak, current, observed) != observed);
            if (current == capacity) AtCapacity.TrySetResult();
            try
            {
                await Release.Task.WaitAsync(token);
                if (HeaderFailure is not null && start != 0) await Task.Delay(Timeout.InfiniteTimeSpan, token);
                if (CompleteHeaderLast && start == 0) await nonHeaderCompleted.Task.WaitAsync(token);
                var response = Response();
                if (start == 0 && HeaderFailure == "etag") response.Headers.ETag = new("\"changed\"");
                if (start == 0 && HeaderFailure == "version")
                {
                    response.Headers.Remove("x-amz-version-id");
                    response.Headers.Add("x-amz-version-id", "changed-version");
                }
                Completed.Enqueue(start);
                if (start != 0) nonHeaderCompleted.TrySetResult();
                return response;
            }
            finally { Interlocked.Decrement(ref active); }

            HttpResponseMessage Response()
            {
                var response = new HttpResponseMessage(HttpStatusCode.PartialContent)
                {
                    RequestMessage = request, Content = new ByteArrayContent(Data[(int)start..((int)end + 1)]),
                    Headers = { ETag = new(Tag) }
                };
                response.Content.Headers.ContentRange = new(start, end, Data.Length);
                response.Headers.Add("x-amz-version-id", Identity.VersionId);
                return response;
            }
        }
    }

    public void Dispose() { if (Directory.Exists(scratch)) Directory.Delete(scratch, true); }
}
