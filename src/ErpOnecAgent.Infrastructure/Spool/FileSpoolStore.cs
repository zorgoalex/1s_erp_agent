using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Etl;
using ErpOnecAgent.Domain.Etl;

namespace ErpOnecAgent.Infrastructure.Spool;

// A08: with a disk probe, a batch is started only while the data volume keeps the command
// reserve plus batch headroom free, and writing stops as soon as the reserve would be cut.
// A real disk-full IOException is surfaced as EtlDiskReserveException. In every case the
// temporary file is removed and no ready file or batch is produced.
public sealed class FileSpoolStore(string spoolRoot, long maxBatchCompressedBytes = long.MaxValue, long maxSpoolBytes = long.MaxValue,
    IDiskSpaceProbe? diskProbe = null, long reservedBytesForCommands = 0) : ISpoolStore
{
    internal const int DiskCheckRowInterval = 256;
    private readonly long _reservedBytes = reservedBytesForCommands >= 0 ? reservedBytesForCommands : throw new ArgumentOutOfRangeException(nameof(reservedBytesForCommands));
    private readonly string _root = Path.GetFullPath(spoolRoot);
    private readonly long _maxBatchCompressedBytes = maxBatchCompressedBytes > 0 ? maxBatchCompressedBytes : throw new ArgumentOutOfRangeException(nameof(maxBatchCompressedBytes));
    private readonly long _maxSpoolBytes = maxSpoolBytes > 0 ? maxSpoolBytes : throw new ArgumentOutOfRangeException(nameof(maxSpoolBytes));

    // gzip of zero bytes: 10-byte header, an empty final deflate block (03 00), CRC32 = 0, ISIZE = 0.
    private static readonly byte[] EmptyGzipMember = [0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0a, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];

    public async Task<EtlBatch> WriteBatchAsync(Guid runId, EtlEntityDefinition entity, IReadOnlyList<JsonElement> rows, EtlCursor? watermarkFrom, EtlCursor? watermarkTo, CancellationToken cancellationToken)
    {
        var batchId = Guid.NewGuid();
        var creating = EnsureSubdirectory("creating");
        var ready = EnsureSubdirectory("ready");
        var fileName = $"{Sanitize(entity.EntityCode)}-{runId:D}-{batchId:D}.ndjson.gz";
        var temporaryPath = Path.Combine(creating, fileName + ".tmp");
        var readyPath = Path.Combine(ready, fileName);
        var existingSpoolBytes = await GetSizeAsync(cancellationToken).ConfigureAwait(false);
        if (existingSpoolBytes >= _maxSpoolBytes) throw new EtlSpoolLimitException($"ETL spool limit reached: {existingSpoolBytes} bytes of {_maxSpoolBytes} bytes.");
        EnsureDiskReserve(Math.Min(_maxBatchCompressedBytes, EtlDiskAdmission.DefaultBatchHeadroomBytes), "before the batch file is created");
        long uncompressed = 0;
        try
        {
            await using (var file = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65_536, FileOptions.Asynchronous | FileOptions.WriteThrough))
            await using (var gzip = new GZipStream(file, CompressionLevel.SmallestSize, leaveOpen: false))
            {
                var written = 0;
                long sinceCheck = 0;
                foreach (var row in rows)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var bytes = JsonSerializer.SerializeToUtf8Bytes(BuildEnvelope(row, entity));
                    // The reserve is re-checked every DiskCheckRowInterval rows AND every
                    // CheckIntervalBytes of payload, and a single row larger than the interval is
                    // checked against its own size before it is written (compressed <= raw).
                    written++;
                    if (bytes.Length >= EtlDiskAdmission.CheckIntervalBytes) EnsureDiskReserve(bytes.Length, "before a large row is written");
                    else if (written % DiskCheckRowInterval == 0 || sinceCheck + bytes.Length >= EtlDiskAdmission.CheckIntervalBytes)
                    {
                        EnsureDiskReserve(EtlDiskAdmission.CheckIntervalBytes, "while writing the batch file");
                        sinceCheck = 0;
                    }
                    sinceCheck += bytes.Length + 1;
                    if (file.Length > _maxBatchCompressedBytes) throw new IOException($"Compressed ETL batch exceeds configured limit of {_maxBatchCompressedBytes} bytes.");
                    await gzip.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
                    await gzip.WriteAsync("\n"u8.ToArray(), cancellationToken).ConfigureAwait(false);
                    uncompressed += bytes.Length + 1;
                }
                // An empty batch (an empty entity set) must still be a valid gzip member: GZipStream
                // emits nothing at all unless something was written, and a 0-byte body under
                // Content-Encoding: gzip is not gzip (ERP answered 400, stage 2026-10-02).
                // (a zero-length write does not make it emit the member either), so the member of an empty
                // stream is written as is; the unused GZipStream then adds nothing when disposed.
                if (rows.Count == 0) await file.WriteAsync(EmptyGzipMember, cancellationToken).ConfigureAwait(false);
            }
            var temporaryLength = new FileInfo(temporaryPath).Length;
            if (temporaryLength > _maxBatchCompressedBytes) throw new IOException($"Compressed ETL batch exceeds configured limit of {_maxBatchCompressedBytes} bytes.");
            if (existingSpoolBytes + temporaryLength > _maxSpoolBytes) throw new EtlSpoolLimitException($"ETL batch would exceed configured spool limit of {_maxSpoolBytes} bytes.");
            File.Move(temporaryPath, readyPath, overwrite: false);
            await using var verify = new FileStream(readyPath, FileMode.Open, FileAccess.Read, FileShare.Read, 65_536, FileOptions.Asynchronous | FileOptions.SequentialScan);
            var compressedLength = verify.Length;
            var hash = Convert.ToBase64String(await SHA256.HashDataAsync(verify, cancellationToken).ConfigureAwait(false));
            return new EtlBatch(batchId, runId, entity.EntityCode, entity.SchemaVersion, readyPath, EtlBatchStatus.Ready, rows.Count, watermarkFrom, watermarkTo, hash, compressedLength, uncompressed, 0, DateTimeOffset.UtcNow);
        }
        catch (IOException ex) when (ex is not EtlDiskReserveException && EtlDiskAdmission.IsDiskFull(ex))
        {
            TryDelete(temporaryPath);
            throw new EtlDiskReserveException("The disk is full; ETL spool writing stopped.", ex);
        }
        catch
        {
            // A failed cleanup never replaces the original error; the leftover .tmp is
            // quarantined by QuarantineTemporaryFilesAsync at the next start.
            TryDelete(temporaryPath);
            throw;
        }
    }

    private static void TryDelete(string path)
    {
        try
        {
            if (File.Exists(path)) File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Swallowed deliberately: see the caller.
        }
    }

    private void EnsureDiskReserve(long projectedWriteBytes, string stage)
    {
        if (diskProbe is null) return;
        long free;
        try
        {
            free = diskProbe.GetAvailableFreeBytes(_root);
        }
        catch (Exception ex) when (ex is IOException or ArgumentException or UnauthorizedAccessException or InvalidOperationException)
        {
            // An unknown free-space state fails closed: nothing is written.
            throw new EtlDiskReserveException($"ETL spool writing refused {stage}: free disk space could not be determined.", ex);
        }
        if (!EtlDiskAdmission.Allows(free, _reservedBytes, projectedWriteBytes))
            throw new EtlDiskReserveException($"ETL spool writing refused {stage}: {free} bytes free would not keep the {_reservedBytes}-byte command reserve.");
    }

    public Task<Stream> OpenReadAsync(EtlBatch batch, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Stream stream = new FileStream(EnsureInsideRoot(batch.FilePath), FileMode.Open, FileAccess.Read, FileShare.Read, 65_536, FileOptions.Asynchronous | FileOptions.SequentialScan);
        return Task.FromResult(stream);
    }

    public Task<long> GetSizeAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!Directory.Exists(_root)) return Task.FromResult(0L);
        // The quota bounds the upload backlog; quarantined files (orphans, leftover .tmp) are
        // evidence, not backlog, and would otherwise hold extraction deferred forever. They
        // still count against the real disk reserve (A08).
        var quarantine = Path.Combine(_root, "quarantine") + Path.DirectorySeparatorChar;
        return Task.FromResult(Directory.EnumerateFiles(_root, "*", SearchOption.AllDirectories)
            .Where(path => !path.StartsWith(quarantine, StringComparison.OrdinalIgnoreCase))
            .Sum(LengthOrZero));
    }

    // The upload worker deletes an acknowledged file at any moment, also between the enumeration and
    // the length read. A file that is gone takes no space; it must not fail the run (production
    // 2026-12-19: FileNotFoundException here ended the 18:01 UTC run).
    internal static long LengthOrZero(string path)
    {
        try
        {
            return new FileInfo(path).Length;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return 0;
        }
    }

    public Task QuarantineTemporaryFilesAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var creating = EnsureSubdirectory("creating"); var quarantine = EnsureSubdirectory("quarantine");
        foreach (var path in Directory.EnumerateFiles(creating, "*.tmp", SearchOption.TopDirectoryOnly))
        {
            var destination = Path.Combine(quarantine, Path.GetFileName(path) + "." + DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture));
            File.Move(path, destination, overwrite: false);
        }
        return Task.CompletedTask;
    }

    public Task DeleteAcknowledgedAsync(EtlBatch batch, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var path = EnsureInsideRoot(batch.FilePath);
        if (File.Exists(path)) File.Delete(path);
        return Task.CompletedTask;
    }

    /// <inheritdoc cref="ISpoolStore.QuarantineUnreferencedReadyFilesAsync"/>
    public Task<int> QuarantineUnreferencedReadyFilesAsync(IReadOnlySet<string> referencedPaths, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(referencedPaths);
        var ready = Path.Combine(_root, "ready");
        if (!Directory.Exists(ready)) return Task.FromResult(0);
        var known = new HashSet<string>(referencedPaths.Select(static path => Path.GetFullPath(path)), StringComparer.OrdinalIgnoreCase);
        var quarantine = EnsureSubdirectory("quarantine");
        var moved = 0;
        foreach (var path in Directory.EnumerateFiles(ready, "*", SearchOption.TopDirectoryOnly))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (known.Contains(Path.GetFullPath(path))) continue;
            File.Move(path, Path.Combine(quarantine, Path.GetFileName(path) + ".orphan." + DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture)), overwrite: false);
            moved++;
        }
        return Task.FromResult(moved);
    }

    // <entity>-<runId>-<batchId>.ndjson.gz, then ".tmp.<ms>" or ".orphan.<ms>" when quarantined.
    private static readonly System.Text.RegularExpressions.Regex QuarantinedName = new(
        @"^(?<entity>.+)-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.ndjson\.gz(\.tmp)?(\.orphan)?(\.(?<ms>[0-9]{1,15}))?$",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <inheritdoc cref="ISpoolStore.GetQuarantinedFilesAsync"/>
    public Task<IReadOnlyList<SpoolQuarantinedFile>> GetQuarantinedFilesAsync(CancellationToken cancellationToken)
    {
        var quarantine = Path.Combine(_root, "quarantine");
        if (!Directory.Exists(quarantine)) return Task.FromResult<IReadOnlyList<SpoolQuarantinedFile>>([]);
        var files = new List<SpoolQuarantinedFile>();
        foreach (var path in Directory.EnumerateFiles(quarantine, "*", SearchOption.TopDirectoryOnly))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var match = QuarantinedName.Match(Path.GetFileName(path));
            // The quarantine time is the move time in the name; a file without one falls back to its write time.
            var at = match.Success && match.Groups["ms"].Success && long.TryParse(match.Groups["ms"].Value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var ms)
                ? DateTimeOffset.FromUnixTimeMilliseconds(ms)
                : new DateTimeOffset(File.GetLastWriteTimeUtc(path), TimeSpan.Zero);
            files.Add(new SpoolQuarantinedFile(path, match.Success ? match.Groups["entity"].Value : null, at));
        }
        return Task.FromResult<IReadOnlyList<SpoolQuarantinedFile>>(files);
    }

    /// <inheritdoc cref="ISpoolStore.DeleteQuarantinedFileAsync"/>
    public Task DeleteQuarantinedFileAsync(string path, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var full = EnsureInsideRoot(path);
        if (!string.Equals(Path.GetDirectoryName(full), Path.Combine(_root, "quarantine"), StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Only files directly in the spool quarantine directory can be deleted this way.");
        if (File.Exists(full)) File.Delete(full);
        return Task.CompletedTask;
    }

    private static object BuildEnvelope(JsonElement row, EtlEntityDefinition entity)
    {
        var sourceId = entity.SourceIdFrom(row);
        JsonElement? updated = null;
        if (entity.UpdatedAtField is not null && row.TryGetProperty(entity.UpdatedAtField, out var updatedValue)) updated = updatedValue.Clone();
        var deleted = entity.DeletedField is not null && row.TryGetProperty(entity.DeletedField, out var deletedValue) && deletedValue.ValueKind == JsonValueKind.True;
        return new { sourceId, sourceUpdatedAt = updated, deleted, data = row.Clone() };
    }

    private string EnsureSubdirectory(string name) { var directory = Path.Combine(_root, name); Directory.CreateDirectory(directory); return directory; }
    private string EnsureInsideRoot(string path)
    {
        var full = Path.GetFullPath(path); var root = _root.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
        if (!full.StartsWith(root, StringComparison.OrdinalIgnoreCase)) throw new InvalidOperationException("Spool path escapes configured root.");
        return full;
    }

    public static string Sanitize(string value)
    {
        var invalid = Path.GetInvalidFileNameChars().ToHashSet();
        var result = new string(value.Select(c => invalid.Contains(c) || c is '/' or '\\' ? '_' : c).ToArray()).Trim();
        return string.IsNullOrWhiteSpace(result) ? "entity" : result;
    }
}
