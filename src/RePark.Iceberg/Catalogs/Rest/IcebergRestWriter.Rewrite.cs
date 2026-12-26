using System.Text.Json;

namespace RePark.Iceberg;

public sealed partial class IcebergRestWriter
{
    public Task<IcebergWriteReceipt> UpdateAsync(IcebergWriteRequest request, JsonElement predicate,
        JsonElement assignments, Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        if (assignments.ValueKind != JsonValueKind.Array || assignments.GetArrayLength() is < 1 or > 128)
            throw new ArgumentException("UPDATE requires 1 to 128 assignments.", nameof(assignments));
        return RewriteCoreAsync(request, IcebergRewriteKind.Update, predicate, assignments.Clone(), stage,
            static (_, _, _) => IcebergLocalCatalog.UpdateDigest, maxStageBytes, cancellationToken);
    }

    public Task<IcebergWriteReceipt> RewriteAsync(IcebergWriteRequest request, JsonElement predicate, bool isDelete,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(computeInputDigest);
        var kind = isDelete ? IcebergRewriteKind.Delete : IcebergRewriteKind.OverwriteWhere;
        return RewriteCoreAsync(request, kind, predicate, null, stage, computeInputDigest, maxStageBytes, cancellationToken);
    }

    private async Task<IcebergWriteReceipt> RewriteCoreAsync(IcebergWriteRequest request, IcebergRewriteKind kind,
        JsonElement predicate, JsonElement? assignments,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest,
        long maxStageBytes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        cancellationToken.ThrowIfCancellationRequested();
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        if (request.Mode != IcebergWriteMode.Overwrite || request.Epoch is not null || request.InitialPartition is not null ||
            predicate.ValueKind != JsonValueKind.Object)
            throw new ArgumentException("A remote row mutation requires a predicate and an existing batch overwrite target.");

        predicate = predicate.Clone();
        var existing = ReadIntent(request.OperationId);
        IcebergTable prior;
        IcebergS3FileIO storage;
        try { (prior, storage) = await LoadForWriteAsync(cancellationToken).ConfigureAwait(false); }
        catch (Exception error) when (existing is not null)
        {
            throw new IcebergCommitUnknownException(request.OperationId, error);
        }
        ValidateTable(prior, allowPartitioned: true);
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);

        if (existing is not null)
        {
            string retrySha = computeInputDigest(prior.Metadata.CurrentSchema, activeSpec, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            string expectedFingerprint = Fingerprint(retrySha);
            if (kind == IcebergRewriteKind.Update && existing.Fingerprint != expectedFingerprint &&
                existing.Fingerprint == Fingerprint(IcebergLocalCatalog.LegacyUpdateDigest))
                expectedFingerprint = existing.Fingerprint;
            return await ReplayAsync(request.OperationId, expectedFingerprint, cancellationToken).ConfigureAwait(false)
                ?? throw new IcebergCommitUnknownException(request.OperationId, new InvalidDataException("Missing REST rewrite intent."));
        }

        if ((request.ExpectedSchemaId is { } schemaId && schemaId != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } specId && specId != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("REST schema or partition spec no longer matches the expected base.");
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST snapshot no longer matches the expected base.");

        await RequireNoDeleteManifestsAsync(prior, cancellationToken).ConfigureAwait(false);

        using var scratch = CreateWorkspace();
        IcebergRewriteData rewritten;
        using (IcebergWriteDiagnostics.Measure("stage"))
            rewritten = stage(prior, scratch.Data, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();

        if (kind == IcebergRewriteKind.Update && rewritten.Staged.InputSha256 != IcebergLocalCatalog.UpdateDigest)
            throw new InvalidDataException("UPDATE must use the fixed input digest.");
        var files = rewritten.Staged.Files;
        if (files.Count > 10_000)
            throw new InvalidDataException("Remote row mutation exceeds the 10,000 staged file limit.");

        long stagedRows = files.Sum(f => f.RecordCount);
        long expectedSourceRows = rewritten.SourceRows(stagedRows, kind);
        string fingerprint = Fingerprint(rewritten.Staged.InputSha256);
        string replayFingerprint = fingerprint;
        if (kind == IcebergRewriteKind.Update && ReadIntent(request.OperationId) is { } concurrent &&
            concurrent.Fingerprint != fingerprint && concurrent.Fingerprint == Fingerprint(IcebergLocalCatalog.LegacyUpdateDigest))
            replayFingerprint = concurrent.Fingerprint;
        var replay = await ReplayAsync(request.OperationId, replayFingerprint, cancellationToken).ConfigureAwait(false);
        if (replay is not null) return replay;

        if (rewritten.MatchedRows == 0 && rewritten.IncomingRows == 0)
            return new IcebergWriteReceipt(grant.TableUuid, prior.Metadata.CurrentSnapshotId, request.OperationId, 0, false, Unchanged: true);

        long receiptRows = kind == IcebergRewriteKind.OverwriteWhere ? rewritten.IncomingRows : rewritten.MatchedRows;
        var publication = new RewritePublication(null, receiptRows, Unchanged: false, HasMergeCounts: false,
            0, 0, 0, maxStageBytes, expectedSourceRows, rewritten.ReplacedFilePaths);
        return await PublishAsync(prior, storage, request.OperationId, IcebergWriteMode.Overwrite, files,
            fingerprint, scratch, null, cancellationToken, publication).ConfigureAwait(false);

        string Fingerprint(string inputSha256)
        {
            if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Remote row mutation requires a SHA-256 input fingerprint.");
            return Digest(new
            {
                operation = "rest-row-rewrite-v1",
                target,
                kind,
                request.Mode,
                request.RequireExpectedSnapshot,
                request.ExpectedSnapshotId,
                request.ExpectedSchemaId,
                request.ExpectedSpecId,
                request.InputSchemaJson,
                predicate,
                assignments,
                inputSha256
            });
        }
    }

    private static async Task RequireNoDeleteManifestsAsync(IcebergTable table, CancellationToken token)
    {
        if (table.Metadata.SelectSnapshot() is not { } snapshot) return;
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
        int count = 0;
        await foreach (var _ in new IcebergManifestReader().ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++count > 100_000) throw new InvalidDataException("Too many manifests for a remote commit.");
        }
    }

    public static async Task<IcebergWriteReceipt> CreateTableWithDataAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, IcebergWriteRequest request,
        string? explicitLocation,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        cancellationToken.ThrowIfCancellationRequested();
        if (settings.Storage is not IcebergRemoteS3Storage s3 || s3.LogicalPrefix is not null || s3.StoragePrefix is not null)
            throw new UnauthorizedAccessException("Remote table creation requires direct native S3 storage without prefix remapping.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grantedNamespaces);
        if (request.OperationId == Guid.Empty)
            throw new ArgumentException("Expected a nonempty operation UUID.", nameof(request));
        if (request.Mode is not (IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty))
            throw new ArgumentException("CreateTableWithDataAsync requires Create or CreateEmpty mode.", nameof(request));
        if (explicitLocation is not null && !settings.RequestVendedCredentials)
            IcebergRemoteReadFactory.RequireAllowedS3Location(explicitLocation, s3);

        var templateMeta = IcebergSnapshotCommit.InitialMetadata("s3://placeholder/table", request.InputSchemaJson,
            request.InitialPartition?.ToArray(), request.FormatVersion, request.TableProperties);
        var templateSpec = templateMeta.PartitionSpecs.Single(s => s.SpecId == templateMeta.DefaultSpecId);

        // Stage incoming data locally before checking replay or creating the remote catalog table
        // so the input digest is bound into ctasFingerprint and source errors never leave empty tables.
        using var preScratch = request.Mode == IcebergWriteMode.Create ? new Workspace(s3.ScratchDirectory) : null;
        IcebergStagedData? preStaged = null;
        if (preScratch is not null)
        {
            preStaged = stage(templateMeta.CurrentSchema, templateSpec, preScratch.Data, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            if (preStaged.InputSha256 is not { Length: 64 } || !preStaged.InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Remote CTAS requires a 64-hex SHA-256 input fingerprint.");
            long limit = Math.Min(s3.MaxScratchBytes, maxStageBytes);
            if (preStaged.Files.Sum(f => f.FileSizeInBytes) > limit)
                throw new InvalidDataException("Remote CTAS publication exceeds its staging quota.");
        }

        string ctasFingerprint = Digest(new
        {
            operation = "rest-ctas-v1",
            settings.Uri,
            identifier,
            request.Mode,
            request.InputSchemaJson,
            request.FormatVersion,
            explicitLocation,
            request.InitialPartition,
            inputSha256 = preStaged?.InputSha256
        });
        IcebergRestJournal? ctasJournal = IcebergRestJournal.IsConfigured ? new IcebergRestJournal() : null;
        if (ctasJournal?.TryReadMetadataOp(request.OperationId, ctasFingerprint) is { } replayedCtas)
            return replayedCtas;

        IcebergRestJournal.Intent? existingPublication = null;
        if (ctasJournal is not null)
        {
            try { existingPublication = ctasJournal.Read(request.OperationId); }
            catch (Exception error) when (JournalReadFailed(error))
            {
                throw new IcebergCommitUnknownException(request.OperationId, error);
            }
        }

        using var context = IcebergRemoteReadFactory.Open(settings);
        using var rest = await context.ConnectCatalogAsync(cancellationToken, allowImplicitWriteEndpoints: true).ConfigureAwait(false);
        if (await rest.TableExistsAsync(identifier, cancellationToken).ConfigureAwait(false))
        {
            if (existingPublication is not null && request.Mode == IcebergWriteMode.Create)
            {
                using var observer = await OpenCoreAsync(settings, identifier, grantedNamespaces, inspection: true, cancellationToken).ConfigureAwait(false);
                var observerIntent = observer.ReadIntent(request.OperationId)
                    ?? throw new IcebergCommitUnknownException(request.OperationId, new InvalidDataException("The REST CTAS publication intent is no longer available."));
                string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
                var expectedPublishRequest = request with
                {
                    Mode = IcebergWriteMode.Append,
                    ExpectedTableUuid = observer.grant.TableUuid,
                    ExpectedSnapshotId = null,
                    RequireExpectedSnapshot = true,
                    InitialPartition = null,
                    TableProperties = null
                };
                string expectedPublishFp = observer.ComputeWriteFingerprint(expectedPublishRequest, branch, preStaged!.InputSha256);
                if (!string.Equals(observerIntent.Fingerprint, expectedPublishFp, StringComparison.Ordinal))
                    throw new IcebergConflictException("REST CTAS operation input changed.");
                var reconciled = await observer.ReconcileIntentAsync(request.OperationId, observerIntent, cancellationToken).ConfigureAwait(false);
                ctasJournal!.RecordMetadataOp(request.OperationId, ctasFingerprint, reconciled with { Replayed = false });
                return reconciled;
            }
            throw new IcebergConflictException($"Iceberg table '{string.Join('.', identifier)}' already exists.");
        }
        if (existingPublication is not null)
            throw new IcebergCommitUnknownException(request.OperationId, new InvalidDataException("No matching retained REST CTAS table proof."));

        var tableProps = new Dictionary<string, string>(StringComparer.Ordinal);
        if (request.TableProperties is not null)
            foreach (var (k, v) in request.TableProperties) tableProps[k] = v;
        tableProps["format-version"] = request.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var (createdMeta, _) = await context.CreateRemoteTableAsync(rest, identifier, templateMeta.CurrentSchema,
            explicitLocation, tableProps, stageCreate: false, cancellationToken,
            templateSpec.Fields.Count > 0 ? templateSpec : null).ConfigureAwait(false);

        if (request.Mode == IcebergWriteMode.CreateEmpty)
        {
            var emptyReceipt = new IcebergWriteReceipt(createdMeta.TableUuid, null, request.OperationId, 0, false);
            ctasJournal?.RecordMetadataOp(request.OperationId, ctasFingerprint, emptyReceipt);
            return emptyReceipt;
        }

        try
        {
            using var writer = await OpenAsync(settings, identifier, grantedNamespaces, cancellationToken).ConfigureAwait(false);
            var publishRequest = request with
            {
                Mode = IcebergWriteMode.Append,
                ExpectedTableUuid = createdMeta.TableUuid,
                ExpectedSnapshotId = null,
                RequireExpectedSnapshot = true,
                InitialPartition = null,
                TableProperties = null
            };
            var receipt = await writer.WriteAsync(publishRequest, (schema, spec, dir, ct) =>
            {
                ct.ThrowIfCancellationRequested();
                if (!SchemasStructurallyCompatible(templateMeta.CurrentSchema, schema) || !SpecsStructurallyCompatible(templateSpec, spec))
                    throw new InvalidDataException("Remote catalog returned a schema or partition spec incompatible with CTAS.");
                // If server preserved exact recursive field IDs and spec field IDs, reuse pre-staged Parquet files directly.
                if (SchemasStrictlyMatch(templateMeta.CurrentSchema, schema) && SpecsStrictlyMatch(templateSpec, spec))
                {
                    var local = new IcebergLocalFileIO(preScratch!.Root);
                    var moved = new List<IcebergDataFile>(preStaged!.Files.Count);
                    foreach (var file in preStaged.Files)
                    {
                        string src = local.Resolve(file.FilePath);
                        string dst = Path.Combine(dir, Path.GetFileName(src));
                        File.Move(src, dst);
                        moved.Add(file with { FilePath = new Uri(dst).AbsoluteUri });
                    }
                    return new IcebergStagedData(moved, preStaged.InputSha256);
                }
                // Server reassigned field IDs (e.g. breadth-first nested assignment): re-stage directly with server IDs!
                var aligned = stage(schema, spec, dir, ct);
                long limit = Math.Min(s3.MaxScratchBytes, maxStageBytes);
                if (aligned.Files.Sum(f => f.FileSizeInBytes) > limit)
                    throw new InvalidDataException("Remote CTAS publication exceeds its staging quota.");
                return aligned;
            }, cancellationToken).ConfigureAwait(false);
            ctasJournal?.RecordMetadataOp(request.OperationId, ctasFingerprint, receipt);
            return receipt;
        }
        catch (Exception ex) when (ex is not IcebergCommitUnknownException)
        {
            // Clean up empty newly created table if initial data commit unambiguously failed before publication.
            try { await rest.DropTableAsync(identifier, purgeRequested: settings.S3TableBucketArn is not null, CancellationToken.None).ConfigureAwait(false); }
            catch { }
            throw;
        }
    }

    internal static bool SchemasStrictlyMatch(IcebergSchema expected, IcebergSchema actual) =>
        FieldsMatch(expected.Fields, actual.Fields, requireSameIds: true);

    internal static bool SchemasStructurallyCompatible(IcebergSchema expected, IcebergSchema actual) =>
        FieldsMatch(expected.Fields, actual.Fields, requireSameIds: false);

    private static bool FieldsMatch(IReadOnlyList<IcebergNestedField> expected, IReadOnlyList<IcebergNestedField> actual, bool requireSameIds)
    {
        if (expected.Count != actual.Count) return false;
        for (int i = 0; i < expected.Count; i++)
        {
            var e = expected[i]; var a = actual[i];
            if ((requireSameIds && e.Id != a.Id) ||
                !string.Equals(e.Name, a.Name, StringComparison.Ordinal) ||
                !TypesMatch(e.Type, a.Type, requireSameIds))
                return false;
        }
        return true;
    }

    private static bool TypesMatch(IcebergType expected, IcebergType actual, bool requireSameIds) => (expected, actual) switch
    {
        (IcebergPrimitiveType e, IcebergPrimitiveType a) =>
            string.Equals(e.Name, a.Name, StringComparison.Ordinal) &&
            e.Precision == a.Precision && e.Scale == a.Scale && e.Length == a.Length,
        (IcebergStructType e, IcebergStructType a) => FieldsMatch(e.Fields, a.Fields, requireSameIds),
        (IcebergListType e, IcebergListType a) =>
            (!requireSameIds || e.ElementId == a.ElementId) &&
            TypesMatch(e.ElementType, a.ElementType, requireSameIds),
        (IcebergMapType e, IcebergMapType a) =>
            (!requireSameIds || (e.KeyId == a.KeyId && e.ValueId == a.ValueId)) &&
            TypesMatch(e.KeyType, a.KeyType, requireSameIds) &&
            TypesMatch(e.ValueType, a.ValueType, requireSameIds),
        _ => false
    };

    private static bool SpecsStrictlyMatch(IcebergPartitionSpec expected, IcebergPartitionSpec actual) =>
        expected.Fields.Count == actual.Fields.Count &&
        expected.Fields.Zip(actual.Fields).All(p =>
            p.First.FieldId == p.Second.FieldId &&
            p.First.SourceId == p.Second.SourceId &&
            string.Equals(p.First.Transform, p.Second.Transform, StringComparison.Ordinal));

    private static bool SpecsStructurallyCompatible(IcebergPartitionSpec expected, IcebergPartitionSpec actual) =>
        expected.Fields.Count == actual.Fields.Count &&
        expected.Fields.Zip(actual.Fields).All(p =>
            string.Equals(p.First.Transform, p.Second.Transform, StringComparison.Ordinal));
}
