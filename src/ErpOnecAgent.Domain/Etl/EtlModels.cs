using System.Text.Json;

namespace ErpOnecAgent.Domain.Etl;

public enum EtlRunStatus { Pending, Running, Paused, Uploading, Completing, Succeeded, PartialSuccess, Failed, Cancelled, Blocked }
public enum EtlBatchStatus { Creating, Ready, Uploading, Acknowledged, RetryWaiting, DeadLetter, Deleted }

public sealed record EtlCursor(DateTimeOffset? UpdatedAtUtc, string? SourceId);

public sealed record EtlEntityDefinition(
    string EntityCode,
    string ODataPath,
    string KeyField,
    string? UpdatedAtField,
    string? DeletedField,
    IReadOnlyList<string> Select,
    string SyncMode,
    int PageSize,
    int OverlapMinutes,
    int SchemaVersion = 1,
    int ODataVersion = 3,
    bool Enabled = true,
    IReadOnlyList<string>? KeyFields = null,
    string UpdatedAtEdmType = "Edm.DateTimeOffset",
    // A static OData $filter expression over the entity set (e.g. "Тип eq 'Телефон'"): applied
    // to the data read, $count and the V1 key pass alike. Part of the definition, so part of the
    // domain fingerprint. Null: the whole set — and then NOT serialized, so every existing
    // definition JSON (and its fingerprint) stays byte-identical.
    [property: System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)] string? Filter = null,
    // Retention for sensitive entities (counterparty phones): the spool file of a batch is
    // deleted right after ERP's ACK instead of after AcknowledgedBatchRetentionDays; only the
    // metadata stays. When such an entity is revoked (dropped from the configuration) every
    // remaining file of it is deleted. Not part of the data domain (EtlDomainFingerprint drops
    // it), and false is NOT serialized, so every existing definition JSON stays byte-identical.
    [property: System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)] bool DeleteBatchAfterAck = false);

public static class EtlEntityDefinitionExtensions
{
    public static IReadOnlyList<string> EffectiveKeyFields(this EtlEntityDefinition entity) =>
        entity.KeyFields is { Count: > 0 } ? entity.KeyFields : [entity.KeyField];

    public static string SourceIdFrom(this EtlEntityDefinition entity, JsonElement row)
    {
        if (row.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException($"OData row for '{entity.EntityCode}' is not an object.");

        var fields = entity.EffectiveKeyFields();
        var values = new string[fields.Count];
        for (var index = 0; index < fields.Count; index++)
        {
            var field = fields[index];
            if (!row.TryGetProperty(field, out var value))
                throw new InvalidDataException($"OData row for '{entity.EntityCode}' has no key field '{field}'.");
            values[index] = value.GetRawText();
        }

        return values.Length == 1
            ? row.GetProperty(fields[0]).ToString()
            : "[" + string.Join(',', values) + "]";
    }

    /// <summary>
    /// A set read through a method of the 1C extension instead of OData (path "ext:…", e.g.
    /// "ext:objectchanges" — the event log). It has no $count and no key pass.
    /// </summary>
    public static bool IsExtensionSource(this EtlEntityDefinition entity) =>
        entity.ODataPath.StartsWith("ext:", StringComparison.Ordinal);

    public static bool RunsOnSchedule(this EtlEntityDefinition entity) =>
        !string.Equals(entity.SyncMode, "manual_only", StringComparison.OrdinalIgnoreCase);
}

public sealed record EtlRun(Guid RunId, string Mode, IReadOnlyList<string> Entities, EtlRunStatus Status);

public sealed record EtlBatch(
    Guid BatchId,
    Guid RunId,
    string EntityName,
    int SchemaVersion,
    string FilePath,
    EtlBatchStatus Status,
    int RowCount,
    EtlCursor? WatermarkFrom,
    EtlCursor? WatermarkTo,
    string Sha256,
    long CompressedSize,
    long UncompressedSize,
    int AttemptCount,
    DateTimeOffset CreatedAtUtc);
