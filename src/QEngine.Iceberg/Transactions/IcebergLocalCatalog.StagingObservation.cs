namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    private const int MaxObservedWriteAttempts = 10_000;
    private const int MaxObservedWriteFiles = 10_000;

    private static bool CanonicalStagingId(string id, out Guid value) =>
        Guid.TryParseExact(id, "D", out value) && value != Guid.Empty && id == value.ToString("D");

    private sealed class StagingObservation(IcebergLocalFileIO files, CancellationToken token)
    {
        public int MissingPaths { get; private set; }
        public int EmptyDirectories { get; private set; }
        public int AttemptsWithFiles { get; private set; }
        public int ObservedFiles { get; private set; }
        public long ObservedBytes { get; private set; }

        public void Observe(string target, bool metadata = false)
        {
            string path = files.Resolve(target);
            FileAttributes attributes;
            try { attributes = File.GetAttributes(path); }
            catch (FileNotFoundException) { MissingPaths++; return; }
            catch (DirectoryNotFoundException) { MissingPaths++; return; }
            if (metadata)
            {
                ObserveFile(path);
                AttemptsWithFiles++;
                return;
            }
            if ((attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != FileAttributes.Directory)
                throw new InvalidDataException("Invalid Iceberg staging directory.");
            int prior = ObservedFiles;
            foreach (string item in Directory.EnumerateFileSystemEntries(path))
                ObserveFile(item);
            if (prior == ObservedFiles) EmptyDirectories++;
            else AttemptsWithFiles++;
        }

        private void ObserveFile(string file)
        {
            token.ThrowIfCancellationRequested();
            if (++ObservedFiles > MaxObservedWriteFiles)
                throw new InvalidDataException("Too many files for one Iceberg staging inventory.");
            var info = new FileInfo(files.Resolve(file));
            if ((info.Attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
                throw new InvalidDataException("Unexpected Iceberg staging entry.");
            ObservedBytes = checked(ObservedBytes + info.Length);
        }
    }
}
