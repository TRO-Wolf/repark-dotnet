using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Data.Sqlite;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    // SQLite owns only a disposable index. Blobs preserve Arrow scalar representations, including
    // decimal coefficients, timestamp units, signed zero, NaNs and embedded string NULs.
    internal sealed partial class MergeSpill : IDisposable
    {
        private const int PageBytes = 4096;
        // Qualified with identical-build installed SQL controls; see the native MERGE benchmark.
        private const int InsertReconciliationRows = 256;
        private readonly int insertReconciliationRows;
        private readonly bool deferIndex;
        private readonly bool trackMatchesInMemory;
        private bool indexCreated;
        private Roaring64Bitmap? matchedSeqs;
        private long matchedSeqBytes;
        private byte[]? bloom;
        private int bloomBitMask;
        private bool insertWindow;
        private bool diskLease;
        private int leasedInserts;
        private long leaseStartBytes;
        private readonly IArrowType[] types;
        private readonly IArrowType[] keyTypes;
        private readonly int[] sourceKeys;
        private readonly ResourceAccount memory;
        private readonly ResourceAccount disk;
        private readonly QueryResources resources;
        private readonly long maxDiskBytes;
        private SqliteConnection? db;
        private SqliteCommand? add, probe, mark, unmatched, pageCount;
        private SqliteTransaction? insertTransaction;
        private SqliteTransaction? matchTransaction;
        private string? directory;
        private long pageLimit;
        private bool disposed;

        internal long Bytes => memory.HeldBytes;
        internal long DiskBytes => disk.HeldBytes;
        internal long Inserts { get; private set; }
        internal long PageCountQueries { get; private set; }
        internal long DiskProbes { get; private set; }
        internal long MatchedWrites { get; private set; }
        internal long MatchedCommits { get; private set; }

        internal MergeSpill(EngineOptions options, Schema sourceSchema, int[] sourceKeys,
            int insertReconciliationRows = InsertReconciliationRows,
            bool deferIndex = false, bool trackMatchesInMemory = false)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(insertReconciliationRows, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(insertReconciliationRows, 256);
            this.insertReconciliationRows = insertReconciliationRows;
            this.deferIndex = deferIndex;
            this.trackMatchesInMemory = trackMatchesInMemory;
            resources = QueryResources.Current;
            memory = resources.MemoryAccount("MERGE spill cache");
            disk = resources.SpillAccount("MERGE source spill");
            maxDiskBytes = options.MaxSpillBytes;
            maxProbeBytes = Math.Min(64L << 10, options.MaxMemoryBytes / 48);
            types = sourceSchema.FieldsList.Select(field => field.DataType).ToArray();
            this.sourceKeys = sourceKeys.ToArray();
            keyTypes = sourceKeys.Select(key => types[key]).ToArray();
            try
            {
                if (options.SpillDirectory is null)
                    throw new StateLimitException("MERGE source requires SpillDirectory to exceed its resident index limit.");
                if (types.Any(type => !ArrowValues.IsPayloadSupported(type)))
                    throw new NotSupportedException("MERGE spill requires supported columns.");
                // Reserve both the bounded native page cache and connection/statement overhead.
                long cacheCap = deferIndex ? (8L << 20) : (64L << 10);
                long cacheDiv = deferIndex ? 32L : 24L;
                long cacheBytes = Math.Min(cacheCap, Math.Max(PageBytes, options.MaxMemoryBytes / cacheDiv / PageBytes * PageBytes));
                long bloomBytes = 0;
                if (trackMatchesInMemory && options.MaxMemoryBytes >= (4L << 20))
                {
                    int targetBloom = (int)Math.Min(1L << 20, options.MaxMemoryBytes / 256);
                    int pow2 = 1024;
                    while ((pow2 << 1) <= targetBloom) pow2 <<= 1;
                    bloom = new byte[pow2];
                    bloomBitMask = (pow2 * 8) - 1;
                    bloomBytes = pow2;
                }
                memory.Reserve(checked((16L << 10) + cacheBytes + bloomBytes + 128L * types.Length + 64L * sourceKeys.Length +
                    RetainedSize.ReferenceArray(3 * ProbeSlots)));
                if (trackMatchesInMemory) matchedSeqs = new Roaring64Bitmap();
                if (maxDiskBytes < PageBytes)
                    throw new StateLimitException("MERGE source spill exceeded maxSpillBytes before creating its database.");
                Directory.CreateDirectory(options.SpillDirectory);
                directory = Path.Combine(options.SpillDirectory, $"qengine-merge-{Guid.NewGuid():N}");
                if (OperatingSystem.IsWindows()) Directory.CreateDirectory(directory);
                else Directory.CreateDirectory(directory, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
                db = new SqliteConnection(new SqliteConnectionStringBuilder
                {
                    DataSource = Path.Combine(directory, "source.sqlite"), Pooling = false,
                    Mode = SqliteOpenMode.ReadWriteCreate, Cache = SqliteCacheMode.Private
                }.ToString());
                db.Open();
                using (var configure = db.CreateCommand())
                {
                    configure.CommandText = $"PRAGMA page_size={PageBytes}; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; " +
                        $"PRAGMA temp_store=MEMORY; PRAGMA mmap_size=0; PRAGMA locking_mode=EXCLUSIVE; PRAGMA cache_size={cacheBytes / PageBytes};";
                    configure.ExecuteNonQuery();
                }
                // Reuse the invariant accounting statement across bounded insertion windows.
                pageCount = Prepare("PRAGMA page_count");
                Write(() =>
                {
                    using var create = db.CreateCommand();
                    create.CommandText = deferIndex
                        ? "CREATE TABLE source(seq INTEGER PRIMARY KEY, key BLOB, payload BLOB NOT NULL, matched INTEGER NOT NULL);"
                        : "CREATE TABLE source(seq INTEGER PRIMARY KEY, key BLOB, payload BLOB NOT NULL, matched INTEGER NOT NULL); CREATE INDEX source_key ON source(key);";
                    create.ExecuteNonQuery();
                });
                indexCreated = !deferIndex;
                if (OperatingSystem.IsLinux())
                {
                    // EXCLUSIVE locking plus journal_mode=OFF keeps the existing descriptor usable
                    // without reopening its path. The kernel reclaims the scratch file on a kill too.
                    File.Delete(Path.Combine(directory, "source.sqlite"));
                    Directory.Delete(directory);
                    directory = null;
                }
                add = Prepare("INSERT INTO source(key,payload,matched) VALUES($key,$payload,$matched)",
                    ("$key", SqliteType.Blob), ("$payload", SqliteType.Blob), ("$matched", SqliteType.Integer));
                if (!deferIndex)
                    PrepareReadCommands();
            }
            catch { Dispose(); throw; }
        }

        private void PrepareReadCommands()
        {
            probe ??= Prepare(
                trackMatchesInMemory
                    ? "SELECT payload,matched,seq FROM source WHERE key=$key ORDER BY seq"
                    : "SELECT payload,matched FROM source WHERE key=$key ORDER BY seq LIMIT 2",
                ("$key", SqliteType.Blob));
            mark ??= Prepare("UPDATE source SET matched=1 WHERE key=$key AND matched=0", ("$key", SqliteType.Blob));
            unmatched ??= Prepare(
                trackMatchesInMemory
                    ? "SELECT payload,seq FROM source WHERE matched=0 ORDER BY seq"
                    : "SELECT payload FROM source WHERE matched=0 ORDER BY seq");
        }

        private void BloomAdd(ReadOnlySpan<byte> key)
        {
            if (bloom is null) return;
            BloomHashes(key, out uint h1, out uint h2);
            int b1 = (int)(h1 & (uint)bloomBitMask);
            int b2 = (int)(h2 & (uint)bloomBitMask);
            bloom[b1 >> 3] |= (byte)(1 << (b1 & 7));
            bloom[b2 >> 3] |= (byte)(1 << (b2 & 7));
        }

        private bool BloomMayContain(ReadOnlySpan<byte> key)
        {
            if (bloom is null) return true;
            BloomHashes(key, out uint h1, out uint h2);
            int b1 = (int)(h1 & (uint)bloomBitMask);
            int b2 = (int)(h2 & (uint)bloomBitMask);
            return (bloom[b1 >> 3] & (1 << (b1 & 7))) != 0 &&
                   (bloom[b2 >> 3] & (1 << (b2 & 7))) != 0;
        }

        private static void BloomHashes(ReadOnlySpan<byte> key, out uint h1, out uint h2)
        {
            h1 = 2166136261u;
            h2 = 0x9E3779B9u;
            foreach (byte b in key)
            {
                h1 = unchecked((h1 ^ b) * 16777619u);
                h2 = unchecked((h2 * 31u) ^ b);
            }
            h2 ^= h2 >> 16;
        }

        // A window is confined to synchronous consumption of one incoming batch. Its caller
        // must end it before advancing the producer or yielding to any other operator.
        internal void BeginInsertWindow()
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (insertWindow) throw new InvalidOperationException("A MERGE insert window is already open.");
            insertWindow = true;
        }

        internal void EndInsertWindow()
        {
            insertWindow = false;
            if (!disposed) ReconcileDisk();
        }

        internal void Add(MergeInput input)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            CommitMatches();
            ClearProbeCache();
            var keys = sourceKeys.Select(key => input.Values[key]).ToArray();
            bool nullKey = !input.Matchable || keys.Any(value => value is null);
            int payloadSize = EncodedSize(input.Values, types);
            int keySize = nullKey ? 0 : EncodedSize(keys, keyTypes);
            using var scratch = resources.MemoryAccount("MERGE spill encoding");
            scratch.Reserve(checked(3L * (payloadSize + (long)keySize) + 192 + RetainedSize.ReferenceArray(keys.Length)));
            try
            {
                insertTransaction ??= db!.BeginTransaction();
                add!.Transaction = insertTransaction;
                byte[]? encodedKey = nullKey ? null : Encode(keys, keyTypes, keySize);
                if (encodedKey is not null) BloomAdd(encodedKey);
                add!.Parameters["$key"].Value = encodedKey is null ? DBNull.Value : encodedKey;
                add.Parameters["$payload"].Value = Encode(input.Values, types, payloadSize);
                add.Parameters["$matched"].Value = input.Matched ? 1 : 0;
                Write(() => { add.ExecuteNonQuery(); Inserts++; }, deferReconciliation: insertWindow);
            }
            finally { if (!disposed) Clear(add!); }
        }

        internal MergeInput? Match(object?[] key, bool hasMatchedActions)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            Seal();
            if (key.Any(value => value is null)) return null;
            int size = EncodedSize(key, keyTypes);
            using var scratch = QueryResources.Current.MemoryAccount("MERGE spill probe");
            ReserveProbe(scratch, checked(3L * size + 192));
            try
            {
                var encoded = Encode(key, keyTypes, size);
                if (!BloomMayContain(encoded)) return null;
                int slot = ProbeSlot(encoded);
                if (slot >= 0 && probes[slot].Key is { } cached && encoded.AsSpan().SequenceEqual(cached))
                {
                    probeMisses = 0;
                    var match = probes[slot].Input;
                    if (match?.Duplicate == true && hasMatchedActions)
                        throw new InvalidOperationException("Multiple MERGE source rows matched one target row.");
                    return match;
                }
                // Unique keys and working sets that thrash these slots should pay only
                // a short trial, then use the ordinary SQLite path for this window.
                if (slot >= 0 && ++probeMisses >= 4 * ProbeSlots)
                {
                    ClearProbeCache();
                    slot = -1;
                }
                probe!.Parameters["$key"].Value = encoded;
                MergeInput item;
                bool alreadyMatched;
                DiskProbes++;
                using (var reader = probe.ExecuteReader())
                {
                    if (!reader.Read()) { CacheProbe(slot, encoded, null); return null; }
                    alreadyMatched = reader.GetInt32(1) != 0;
                    item = ReadInput(reader, scratch);
                    if (trackMatchesInMemory)
                    {
                        long firstSeq = reader.GetInt64(2);
                        bool hasSecond = reader.Read();
                        item.Duplicate = hasSecond;
                        if (item.Duplicate && hasMatchedActions)
                            throw new InvalidOperationException("Multiple MERGE source rows matched one target row.");
                        matchedSeqs!.Add(firstSeq);
                        if (hasSecond)
                        {
                            matchedSeqs.Add(reader.GetInt64(2));
                            while (reader.Read()) matchedSeqs.Add(reader.GetInt64(2));
                        }
                        long currentBmBytes = matchedSeqs.EstimatedMemoryBytes;
                        if (currentBmBytes > matchedSeqBytes)
                        {
                            memory.Reserve(currentBmBytes - matchedSeqBytes);
                            matchedSeqBytes = currentBmBytes;
                        }
                        item.Matched = true;
                        CacheProbe(slot, encoded, item);
                        return item;
                    }
                    item.Duplicate = reader.Read();
                    if (item.Duplicate && hasMatchedActions)
                        throw new InvalidOperationException("Multiple MERGE source rows matched one target row.");
                }
                mark!.Parameters["$key"].Value = encoded;
                // The matched column changes between SQLite's same-size encodings of 0 and 1.
                // All duplicate rows become matched even for an INSERT-only MERGE.
                // This cannot grow the table or its key index, so retain the existing disk
                // reservation rather than leasing the budget and reading page_count per key.
                if (!alreadyMatched)
                {
                    if (probeMemory is not null && matchTransaction is null)
                    {
                        // The target window already bounds retained rows. Coalesce only
                        // its same-size matched writes; repeated cache hits stay read-free.
                        matchTransaction = db!.BeginTransaction();
                        probe.Transaction = mark.Transaction = matchTransaction;
                    }
                    mark.ExecuteNonQuery();
                    MatchedWrites++;
                    if (matchTransaction is null) MatchedCommits++;
                }
                item.Matched = true;
                CacheProbe(slot, encoded, item);
                return item;
            }
            finally { if (!disposed) { Clear(probe!); Clear(mark!); } }
        }

        internal IEnumerable<MergeInput> Unmatched(CancellationToken token)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            token.ThrowIfCancellationRequested();
            Seal();
            CommitMatches();
            using var reader = unmatched!.ExecuteReader();
            while (reader.Read())
            {
                token.ThrowIfCancellationRequested();
                if (trackMatchesInMemory && matchedSeqs!.Contains(reader.GetInt64(1))) continue;
                using var scratch = QueryResources.Current.MemoryAccount("MERGE spill replay");
                yield return ReadInput(reader, scratch);
            }
        }

        private MergeInput ReadInput(SqliteDataReader reader, ResourceAccount scratch)
        {
            long length = reader.GetBytes(0, 0, null, 0, 0);
            ReserveProbe(scratch, checked(3 * length + 64L * types.Length + 128));
            return new MergeInput(Decode(reader.GetFieldValue<byte[]>(0), types));
        }

        private SqliteCommand Prepare(string sql, params (string Name, SqliteType Type)[] parameters)
        {
            var command = db!.CreateCommand();
            try
            {
                command.CommandText = sql;
                foreach (var parameter in parameters) command.Parameters.Add(parameter.Name, parameter.Type);
                command.Prepare();
                return command;
            }
            catch { command.Dispose(); throw; }
        }

        private static void Clear(SqliteCommand command)
        {
            foreach (SqliteParameter parameter in command.Parameters) parameter.Value = DBNull.Value;
        }

        private void Seal()
        {
            if (insertTransaction is not null)
            {
                Write(insertTransaction.Commit);
                insertTransaction.Dispose();
                insertTransaction = null;
                add!.Transaction = null;
            }
            else
            {
                ReconcileDisk();
            }
            if (!indexCreated)
            {
                Write(() =>
                {
                    using var createIdx = db!.CreateCommand();
                    createIdx.CommandText = "CREATE INDEX IF NOT EXISTS source_key ON source(key);";
                    createIdx.ExecuteNonQuery();
                });
                indexCreated = true;
                PrepareReadCommands();
            }
        }

        private void CommitMatches()
        {
            if (matchTransaction is null) return;
            using var phase = IcebergMergeDiagnostics.Measure("matched-commit");
            try
            {
                matchTransaction.Commit();
                MatchedCommits++;
            }
            finally
            {
                matchTransaction.Dispose();
                matchTransaction = null;
                probe!.Transaction = mark!.Transaction = null;
            }
        }

        private void Write(Action action, bool deferReconciliation = false)
        {
            bool succeeded = false;
            try
            {
                if (!diskLease)
                {
                    // Lease only until this bounded synchronous window ends. SQLite's hard
                    // limit remains effective for every insert, including oversized blobs.
                    leaseStartBytes = disk.HeldBytes;
                    long lease = Math.Min(maxDiskBytes - leaseStartBytes, disk.AvailableBytes);
                    long pages = (leaseStartBytes + lease) / PageBytes;
                    if (pages == 0) throw new StateLimitException("MERGE source spill exceeded maxSpillBytes.");
                    disk.Reserve(lease);
                    diskLease = true;
                    if (pageLimit != pages)
                    {
                        using var cap = db!.CreateCommand();
                        cap.Transaction = insertTransaction;
                        cap.CommandText = $"PRAGMA max_page_count={pages}";
                        long actualLimit = (long)cap.ExecuteScalar()!;
                        if (actualLimit > pages) throw new StateLimitException("MERGE source spill exceeded maxSpillBytes.");
                        pageLimit = pages;
                    }
                }
                action();
                if (!deferReconciliation || ++leasedInserts >= insertReconciliationRows) ReconcileDisk();
                succeeded = true;
            }
            catch (SqliteException error) when (error.SqliteErrorCode == 13)
            {
                throw new StateLimitException("MERGE source spill exceeded maxSpillBytes.");
            }
            finally { if (!succeeded) Dispose(); }
        }

        private void ReconcileDisk()
        {
            if (!diskLease) return;
            try
            {
                // FULL may automatically complete a transaction. Failed writes dispose the
                // database directly; only successful writes reach this accounting query.
                pageCount!.Transaction = insertTransaction?.Connection is null ? null : insertTransaction;
                PageCountQueries++;
                long bytes = checked((long)pageCount.ExecuteScalar()! * PageBytes);
                long growth = bytes - leaseStartBytes;
                disk.Release(disk.HeldBytes - bytes);
                diskLease = false;
                leasedInserts = 0;
                if (growth > 0) resources.RecordSpill(growth);
            }
            catch { Dispose(); throw; }
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            try
            {
                // The database is private scratch. Abandon pending matched flags on
                // disposal; cleanup must not depend on a successful final commit.
                try { ClearProbeCache(); }
                finally
                {
                    try { add?.Dispose(); probe?.Dispose(); mark?.Dispose(); unmatched?.Dispose(); pageCount?.Dispose(); }
                    finally
                    {
                        try { insertTransaction?.Dispose(); }
                        finally
                        {
                            try { matchTransaction?.Dispose(); }
                            finally { db?.Dispose(); }
                        }
                    }
                }
            }
            finally
            {
                try { if (directory is not null) Directory.Delete(directory, recursive: true); }
                finally { disk.Dispose(); memory.Dispose(); }
            }
            IcebergMergeDiagnostics.Spill(DiskProbes, MatchedWrites, MatchedCommits, Inserts, PageCountQueries);
        }
    }
}
