using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace QEngine;

internal sealed record SortRun(string Path, long FileBytes, long MaxFrameBytes);
internal readonly record struct SortPage(RecordBatch Batch, long FrameBytes);

// A private namespace for exactly one sort enumeration, created on its first spill.
// Runs are immutable once closed. Only a completed successor permits deleting its inputs.
internal sealed class SpillWorkspace(string root, Schema schema, QueryResources resources, string operation = "sort") : IDisposable
{
    private readonly ResourceAccount disk = resources.SpillAccount($"{operation} spill disk");
    private string? directory;
    private long nextId;

    internal SortRun Write(IEnumerable<SortPage> pages, CancellationToken ct, Schema? runSchema = null)
    {
        using var writer = BeginRun(runSchema);
        foreach (var page in pages)
        {
            using (page.Batch)
            {
                ct.ThrowIfCancellationRequested();
                writer.Append(page);
            }
        }
        ct.ThrowIfCancellationRequested();
        return writer.Complete();
    }

    internal RunWriter BeginRun(Schema? runSchema = null)
    {
        if (directory is null)
        {
            Directory.CreateDirectory(root);
            var child = Path.Combine(root, $"qengine-{operation}-{Guid.NewGuid():N}");
            if (OperatingSystem.IsWindows())
                Directory.CreateDirectory(child);
            else
                Directory.CreateDirectory(child, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            directory = child;
        }
        return new RunWriter(Path.Combine(directory, $"run-{nextId++}.arrows"), runSchema ?? schema, disk, resources);
    }

    // Partitioning interleaves writes to a fixed set of immutable-on-close runs.
    internal sealed class RunWriter : IDisposable
    {
        private readonly string path;
        private readonly QueryResources resources;
        private readonly FileStream file;
        private readonly QuotaWriteStream quota;
        private readonly ArrowStreamWriter writer;
        private long maxFrame;

        internal RunWriter(string path, Schema schema, ResourceAccount disk, QueryResources resources)
        {
            this.path = path;
            this.resources = resources;
            file = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 16384);
            try
            {
                quota = new QuotaWriteStream(file, disk);
                writer = new ArrowStreamWriter(quota, schema);
                writer.WriteStart();
            }
            catch
            {
                DisposeFile();
                throw;
            }
        }

        internal void Append(SortPage page)
        {
            writer.WriteRecordBatch(page.Batch);
            maxFrame = Math.Max(maxFrame, page.FrameBytes);
        }

        internal SortRun Complete()
        {
            writer.WriteEnd();
            quota.Flush();
            var run = new SortRun(path, file.Length, maxFrame);
            resources.RecordSpill(run.FileBytes);
            return run;
        }

        public void Dispose()
        {
            try { writer.Dispose(); }
            finally { DisposeFile(); }
        }

        private void DisposeFile()
        {
            try { file.Dispose(); }
            catch (ArgumentOutOfRangeException error)
            {
                throw new IOException("The filesystem rejected an Arrow IPC write.", error);
            }
        }
    }

    internal void Delete(SortRun run)
    {
        File.Delete(run.Path);
        disk.Release(run.FileBytes);
    }

    public void Dispose()
    {
        try
        {
            if (directory is not null)
                Directory.Delete(directory, recursive: true);
        }
        finally { disk.Dispose(); }
    }

}
