using System.Globalization;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Domain.Etl;
using ErpOnecAgent.Infrastructure.Persistence.Sqlite;
using ErpOnecAgent.Infrastructure.Spool;
using ErpOnecAgent.Service.Workers.Etl;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace ErpOnecAgent.IntegrationTests;

/// <summary>
/// A05 (user decision 2026-10-01; ERP to-onec/0066): a run blocked UPLOAD_OUTCOME_UNKNOWN is
/// verified at ERP (GET etl/batches) and, when no sent batch is stored, resolved and re-queued
/// like A04. A failed lookup waits; a stored batch is left for the operator.
/// </summary>
public sealed class EtlUnknownOutcomeA05Tests : IAsyncLifetime
{
    private const string QueryMode = "bootstrap_full";
    private const string SourceNamespace = "1c-identity:v1:11111111-1111-1111-1111-111111111111:22222222-2222-2222-2222-222222222222:test";
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly SqliteTestDatabase _database = new();
    private SqliteConnectionFactory _factory = null!;
    private SqliteAgentStore _store = null!;

    public async Task InitializeAsync()
    {
        _factory = _database.CreateFactory(Path.Combine("data", "agent.db"));
        _store = new(_factory, new SqliteMigrator(_factory));
        await _store.InitializeAsync(CancellationToken.None);
    }

    public async Task DisposeAsync() => await _database.DisposeAsync();

    [Fact]
    public async Task A_502_on_upload_not_stored_at_erp_is_resolved_and_its_work_requeued()
    {
        var (runId, batchId) = await RunBlockedByA502Async();
        var erp = new LookupErp { [batchId] = false };

        Assert.Equal(1, await Worker(erp).RunOnceAsync(CancellationToken.None));

        Assert.Equal([batchId], erp.Asked);
        Assert.NotNull(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
        Assert.Equal("agent:auto-verify", await ScalarStringAsync($"SELECT operator_id FROM etl_run_resolutions WHERE run_id='{runId:D}'"));
        Assert.Equal("retry", await ScalarStringAsync($"SELECT decision FROM etl_run_resolutions WHERE run_id='{runId:D}'"));
        Assert.Contains(batchId.ToString("D"), await ScalarStringAsync($"SELECT remote_verification FROM etl_run_resolutions WHERE run_id='{runId:D}'"), StringComparison.Ordinal);
        var newRunId = Guid.Parse((await ScalarStringAsync($"SELECT run_id FROM etl_runs WHERE status='pending'"))!);
        using var acceptance = JsonDocument.Parse((await ScalarStringAsync($"SELECT acceptance_result_json FROM etl_jobs WHERE run_id='{newRunId:D}'"))!);
        Assert.Equal(runId, acceptance.RootElement.GetProperty("recovery").GetProperty("recoveryOf").GetGuid());
        Assert.Equal("UPLOAD_OUTCOME_UNKNOWN", acceptance.RootElement.GetProperty("recovery").GetProperty("reason").GetString());

        // Nothing left to verify.
        Assert.Equal(0, await Worker(erp).RunOnceAsync(CancellationToken.None));
        Assert.Single(erp.Asked);
    }

    [Fact]
    public async Task While_erp_cannot_answer_nothing_changes_and_the_next_pass_asks_again()
    {
        var (runId, batchId) = await RunBlockedByA502Async();
        var erp = new LookupErp { Failure = new ErpApiException(System.Net.HttpStatusCode.BadGateway, null, null, "req-502") };
        var worker = Worker(erp);

        Assert.Equal(0, await worker.RunOnceAsync(CancellationToken.None));
        Assert.Null(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
        Assert.Equal("UPLOAD_OUTCOME_UNKNOWN", await ScalarStringAsync($"SELECT finalize_conflict_code FROM etl_runs WHERE run_id='{runId:D}'"));

        erp.Failure = null;
        erp[batchId] = false;
        Assert.Equal(1, await worker.RunOnceAsync(CancellationToken.None));
        Assert.NotNull(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
    }

    // Stage run c499c546 (2026-10-02 20:02 UTC): the connection broke during an upload, ERP had stored the batch.
    [Fact]
    public async Task A_batch_erp_did_store_closes_the_run_as_interrupted_counts_it_as_acknowledged_and_requeues_the_work()
    {
        var (runId, batchId) = await RunBlockedByA502Async();
        // ERP knows the run: it accepted the command result that carries the run id.
        await ExecuteSqlAsync("UPDATE results_outbox SET status='acknowledged' WHERE command_id=(SELECT command_id FROM etl_jobs WHERE run_id=$run);", ("$run", runId.ToString("D")));

        Assert.Equal(1, await Worker(new LookupErp { [batchId] = true }).RunOnceAsync(CancellationToken.None));

        Assert.NotNull(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
        Assert.Contains("is stored at ERP with a valid checksum", await ScalarStringAsync($"SELECT remote_verification FROM etl_run_resolutions WHERE run_id='{runId:D}'"), StringComparison.Ordinal);
        Assert.Equal(1, await ScalarAsync("SELECT COUNT(*) FROM etl_runs WHERE status='pending'"));
        // Nothing is re-sent and the batch is not resurrected locally.
        Assert.NotEqual("acknowledged", await ScalarStringAsync($"SELECT status FROM etl_batches WHERE batch_id='{batchId:D}'"));
        Assert.Equal(0, await ScalarAsync("SELECT COUNT(*) FROM etl_batches WHERE status IN ('ready','uploading')"));
        // The closing complete matches what ERP holds.
        using var notice = JsonDocument.Parse((await ScalarStringAsync($"SELECT payload_json FROM etl_run_interruption_notices WHERE run_id='{runId:D}'"))!);
        Assert.Equal(1, notice.RootElement.GetProperty("batchesAcknowledged").GetInt64());
        Assert.Equal("partial_success", notice.RootElement.GetProperty("status").GetString());
        Assert.All(notice.RootElement.GetProperty("entities").EnumerateArray(), static entity => Assert.Equal("RUN_INTERRUPTED", entity.GetProperty("errorCode").GetString()));
    }

    [Fact]
    public async Task A_stored_batch_with_a_failed_checksum_or_with_the_recovery_switched_off_is_left_for_the_operator()
    {
        var (runId, batchId) = await RunBlockedByA502Async();

        Assert.Equal(0, await Worker(new LookupErp { [batchId] = true, ChecksumValid = false }).RunOnceAsync(CancellationToken.None));
        Assert.Equal(0, await Worker(new LookupErp { [batchId] = true }, new EtlOptions { RecoverStoredUnknownOutcome = false }).RunOnceAsync(CancellationToken.None));

        Assert.Null(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
        Assert.Equal(0, await ScalarAsync("SELECT COUNT(*) FROM etl_runs WHERE status='pending'"));
    }

    [Fact]
    public async Task A_scheduled_run_is_resolved_and_its_schedule_key_released()
    {
        var created = Assert.IsType<EtlScheduledRunEnsureOutcome.Created>(await _store.EnsureScheduledEtlRunAsync(
            new EtlScheduledRunRequest("etl:incremental", "incremental", [Entity("clients")], 7), DateTimeOffset.UtcNow, CancellationToken.None));
        var claim = Assert.IsType<EtlScheduledRunClaimOutcome.Claimed>(await _store.TryClaimScheduledRunAsync(created.RunId, "scheduler", DateTimeOffset.UtcNow, CancellationToken.None)).Claim;
        // A scheduled read is incremental over a committed baseline of the same domain.
        await ExecuteSqlAsync(
            "INSERT INTO watermarks(entity_name,committed_cursor_json,extracting_cursor_json,last_run_id,generation,domain_fingerprint,updated_at_utc) VALUES('clients',$cursor,NULL,$run,1,$fp,$now);",
            ("$cursor", JsonSerializer.Serialize(new EtlCursor(DateTimeOffset.UtcNow.AddHours(-1), null), JsonOptions)), ("$run", Guid.NewGuid().ToString("D")),
            ("$fp", EtlDomainFingerprint.Compute(SourceNamespace, "clients", JsonSerializer.Serialize(Entity("clients"), JsonOptions), "incremental")), ("$now", DateTimeOffset.UtcNow.ToString("O")));
        var batchId = await FailedUploadAsync(created.RunId, claim.ExtractionClaimId, "incremental");

        Assert.Equal(1, await Worker(new LookupErp { [batchId] = false }).RunOnceAsync(CancellationToken.None));

        Assert.NotNull(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{created.RunId:D}'"));
        Assert.IsType<EtlScheduledRunEnsureOutcome.Created>(await _store.EnsureScheduledEtlRunAsync(
            new EtlScheduledRunRequest("etl:incremental", "incremental", [Entity("clients")], 7), DateTimeOffset.UtcNow, CancellationToken.None));
    }

    [Fact]
    public async Task Dead_letters_of_a_resolved_run_leave_the_heartbeat_count_but_stay_in_the_total()
    {
        // ERP to-onec/0067 (option b): deadLetters > 0 means "something to handle".
        var (_, batchId) = await RunBlockedByA502Async();
        var before = await _store.GetQueueMetricsAsync(CancellationToken.None);
        Assert.True(before.DeadLetters >= 1);
        Assert.Equal(before.DeadLetters, before.DeadLettersTotal);

        await Worker(new LookupErp { [batchId] = false }).RunOnceAsync(CancellationToken.None);

        var after = await _store.GetQueueMetricsAsync(CancellationToken.None);
        Assert.Equal(0, after.DeadLetters);
        Assert.Equal(before.DeadLettersTotal, after.DeadLettersTotal);
    }

    [Fact]
    public async Task Only_a_run_still_blocked_by_an_unknown_outcome_is_recovered_this_way()
    {
        var (runId, _, claim) = await ClaimedManualRunAsync(["clients"]);
        Assert.IsType<EtlEntityBeginOutcome.Begun>(await _store.BeginEtlEntityExtractionAsync(runId, claim, Request("clients", QueryMode), CancellationToken.None));
        await _store.RecoverInterruptedEtlRunsAsync(CancellationToken.None);
        Assert.Equal("INTERRUPTED_NO_CHECKPOINT", await ScalarStringAsync($"SELECT finalize_conflict_code FROM etl_runs WHERE run_id='{runId:D}'"));

        var outcome = await _store.RecoverVerifiedUnknownOutcomeRunAsync(runId, "verified", 3, DateTimeOffset.UtcNow, CancellationToken.None);

        Assert.Equal(EtlAutoRecoveryResult.Refused, outcome.Result);
        Assert.Equal(EtlRunResolutionRefusal.RunNotResolvable, outcome.RefusalReason);
        Assert.Null(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
    }

    // ---------- helpers ----------

    private EtlUnknownOutcomeWorker Worker(LookupErp erp, EtlOptions? options = null) => new(_store, erp, new ErpOnecAgent.Service.Runtime.AgentRuntimeState(),
        Options.Create(options ?? new EtlOptions()), Options.Create(new OnecOptions { SourceBinding = Binding }), NullLogger<EtlUnknownOutcomeWorker>.Instance);

    // The identity the closing complete carries when the run recorded none.
    private static readonly OnecSourceBindingOptions Binding = new()
    {
        DatabaseId = "11111111-1111-1111-1111-111111111111", ExportEpoch = "22222222-2222-2222-2222-222222222222", Environment = "test", ODataEndpoint = "https://onec.example.test/odata"
    };

    // A manual run whose first batch upload got a 502 while extraction was still going on (stage run d8975893).
    private async Task<(Guid RunId, Guid BatchId)> RunBlockedByA502Async()
    {
        var (runId, _, claim) = await ClaimedManualRunAsync(["clients", "orders"]);
        return (runId, await FailedUploadAsync(runId, claim, QueryMode));
    }

    private async Task<Guid> FailedUploadAsync(Guid runId, Guid claim, string mode)
    {
        var spool = new FileSpoolStore(Path.Combine(_database.Root, "spool"));
        Assert.IsType<EtlEntityBeginOutcome.Begun>(await _store.BeginEtlEntityExtractionAsync(runId, claim, Request("clients", mode), CancellationToken.None));
        var batch = await spool.WriteBatchAsync(runId, Entity("clients"), Rows("clients", 2), null, null, CancellationToken.None);
        Assert.IsType<EtlBatchRegistrationOutcome.Registered>(await _store.RegisterGuardedEtlBatchAsync(batch, claim, CancellationToken.None));
        var send = Assert.IsType<EtlBatchUploadClaimOutcome.Claimed>(await _store.TryClaimBatchUploadAsync(batch.BatchId, "uploader", DateTimeOffset.UtcNow, 5, CancellationToken.None)).Claim;
        await _store.FailClaimedBatchSendAsync(batch.BatchId, send.AttemptId, "ErpApiException: ERP API returned 502 (body withheld).", 502, CancellationToken.None);
        Assert.Equal("UPLOAD_OUTCOME_UNKNOWN", await ScalarStringAsync($"SELECT finalize_conflict_code FROM etl_runs WHERE run_id='{runId:D}'"));
        return batch.BatchId;
    }

    private sealed class LookupErp : IErpClient
    {
        private readonly Dictionary<Guid, bool> _stored = [];
        public List<Guid> Asked { get; } = [];
        public Exception? Failure { get; set; }
        public bool this[Guid batchId] { set => _stored[batchId] = value; }
        public bool ChecksumValid { get; set; } = true;

        public Task<EtlBatchRemoteStatus> GetBatchStatusAsync(Guid batchId, CancellationToken cancellationToken)
        {
            if (Failure is not null) return Task.FromException<EtlBatchRemoteStatus>(Failure);
            Asked.Add(batchId);
            return Task.FromResult(new EtlBatchRemoteStatus(_stored[batchId],
                _stored[batchId] ? new ErpOnecAgent.Contracts.Erp.BatchAcknowledgement(batchId, "acknowledged", 2, ChecksumValid, DateTimeOffset.UtcNow) : null));
        }

        public Task<ErpOnecAgent.Contracts.Erp.SessionStartResponse> StartSessionAsync(ErpOnecAgent.Contracts.Erp.SessionStartRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<ErpOnecAgent.Contracts.Erp.LeaseResponse> LeaseCommandAsync(ErpOnecAgent.Contracts.Erp.LeaseRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task AcknowledgeReceivedAsync(Guid commandId, ErpOnecAgent.Contracts.Erp.CommandReceivedRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task AcknowledgeResultAsync(Guid commandId, string resultJson, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<ErpOnecAgent.Contracts.Erp.BatchAcknowledgement> UploadBatchAsync(EtlBatch batch, Stream content, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task CompleteEtlRunAsync(Guid runId, object summary, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task SendHeartbeatAsync(ErpOnecAgent.Contracts.Erp.HeartbeatRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<ErpOnecAgent.Contracts.Erp.RemoteConfigurationResponse?> GetConfigurationAsync(long currentVersion, CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    private async Task<(Guid RunId, Guid JobId, Guid Claim)> ClaimedManualRunAsync(string[] entities)
    {
        var runId = Guid.NewGuid();
        var jobId = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow.ToString("O");
        await ExecuteSqlAsync(
            "INSERT INTO etl_runs(run_id,mode,requested_entities_json,status,configuration_version,created_at_utc,updated_at_utc,row_version) VALUES($run,$mode,$manifest,'pending',7,$now,$now,1);",
            ("$run", runId.ToString("D")), ("$mode", QueryMode), ("$manifest", JsonSerializer.Serialize(entities, JsonOptions)), ("$now", now));
        await ExecuteSqlAsync(
            "INSERT INTO etl_jobs(job_id,command_id,run_id,mode,entities_json,configuration_version,status,command_payload_hash,acceptance_result_json,created_at_utc,updated_at_utc,row_version) VALUES($job,$cmd,$run,$mode,$defs,7,'pending','hash','{}',$now,$now,1);",
            ("$job", jobId.ToString("D")), ("$cmd", Guid.NewGuid().ToString("D")), ("$run", runId.ToString("D")), ("$mode", QueryMode),
            ("$defs", JsonSerializer.Serialize(entities.Select(Entity).ToArray(), JsonOptions)), ("$now", now));
        var claimed = Assert.IsType<EtlJobClaimOutcome.Claimed>(
            await _store.TryClaimEtlJobAsync(jobId, "test-dispatcher", DateTimeOffset.UtcNow.AddMinutes(5), DateTimeOffset.UtcNow, CancellationToken.None));
        return (runId, jobId, claimed.Claim.ExtractionClaimId);
    }

    private static EtlEntityDefinition Entity(string code) =>
        new(code, "Catalog_" + code, "Ref_Key", "UpdatedAt", "DeletionMark", ["Ref_Key", "UpdatedAt", "DeletionMark"], "incremental", 500, 10);

    private static EtlEntityExtractionRequest Request(string entity, string mode) =>
        new(entity, JsonSerializer.Serialize(Entity(entity), JsonOptions), SourceNamespace, mode,
            JsonSerializer.Serialize(new EtlCursor(DateTimeOffset.UtcNow, null), JsonOptions));

    private static List<JsonElement> Rows(string entity, int count) =>
        Enumerable.Range(0, count).Select(index => JsonDocument.Parse($"{{\"Ref_Key\":\"{entity}-{index}\",\"UpdatedAt\":\"2026-09-19T09:00:00Z\",\"DeletionMark\":false}}").RootElement.Clone()).ToList();

    private async Task<long> ScalarAsync(string sql)
    {
        await using var connection = await _factory.OpenAsync(CancellationToken.None);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToInt64(await command.ExecuteScalarAsync(CancellationToken.None), CultureInfo.InvariantCulture);
    }

    private async Task<string?> ScalarStringAsync(string sql)
    {
        await using var connection = await _factory.OpenAsync(CancellationToken.None);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = await command.ExecuteScalarAsync(CancellationToken.None);
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    private async Task ExecuteSqlAsync(string sql, params (string Name, object? Value)[] parameters)
    {
        await using var connection = await _factory.OpenAsync(CancellationToken.None);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters) command.Parameters.AddWithValue(name, value ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }
}
