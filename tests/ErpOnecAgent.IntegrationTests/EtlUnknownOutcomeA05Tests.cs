using System.Globalization;
using System.Text.Json;
using ErpOnecAgent.Application.Abstractions;
using ErpOnecAgent.Application.Configuration;
using ErpOnecAgent.Domain.Agent;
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

    // ---------- 1.3.17 (user decision 2026-11-18, production stop 12–18.11; ERP to-onec/0192) ----------

    [Fact]
    public void The_not_stored_retry_pause_grows_from_the_initial_delay_to_the_maximum()
    {
        var options = new EtlOptions { NotStoredRetryInitialDelaySeconds = 30, NotStoredRetryMaxDelayMinutes = 60 };
        Assert.Equal(TimeSpan.Zero, EtlUnknownOutcomeWorker.RetryDelay(0, options));
        Assert.Equal(TimeSpan.FromSeconds(30), EtlUnknownOutcomeWorker.RetryDelay(1, options));
        Assert.Equal(TimeSpan.FromSeconds(60), EtlUnknownOutcomeWorker.RetryDelay(2, options));
        Assert.Equal(TimeSpan.FromSeconds(960), EtlUnknownOutcomeWorker.RetryDelay(6, options));
        Assert.Equal(TimeSpan.FromMinutes(60), EtlUnknownOutcomeWorker.RetryDelay(8, options));
        Assert.Equal(TimeSpan.FromMinutes(60), EtlUnknownOutcomeWorker.RetryDelay(500, options));
    }

    [Fact]
    public async Task A_run_erp_never_stored_is_retried_past_the_chain_limit_after_a_growing_pause_without_asking_erp_meanwhile()
    {
        // Production 13.11: the third retry of bootstrap_full hit MaxAutoRecoveries and waited six days for a person.
        var options = new EtlOptions { MaxAutoRecoveries = 1, NotStoredRetryInitialDelaySeconds = 30 };
        var (firstRun, firstBatch) = await RunBlockedByA502Async();
        var erp = new LookupErp { [firstBatch] = false };
        Assert.Equal(1, await Worker(erp, options).RunOnceAsync(CancellationToken.None));

        for (var attempt = 1; attempt <= 3; attempt++)
        {
            var run = Guid.Parse((await ScalarStringAsync("SELECT run_id FROM etl_runs WHERE status='pending'"))!);
            var batch = await FailedUploadAsync(run, await ClaimJobOfRunAsync(run), QueryMode);
            erp[batch] = false;
            var asked = erp.Asked.Count;

            // Blocked just now: the pause has not passed, ERP is not asked.
            Assert.Equal(0, await Worker(erp, options).RunOnceAsync(CancellationToken.None));
            Assert.Equal(asked, erp.Asked.Count);
            Assert.Null(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{run:D}'"));

            // After the pause of this attempt (30 s, 60 s, 120 s) the run is verified and retried again.
            var pause = EtlUnknownOutcomeWorker.RetryDelay(attempt, options);
            await ExecuteSqlAsync("UPDATE etl_runs SET finished_at_utc=$at WHERE run_id=$run;",
                ("$at", DateTimeOffset.UtcNow.Add(-pause).AddSeconds(-1).ToString("O")), ("$run", run.ToString("D")));
            Assert.Equal(1, await Worker(erp, options).RunOnceAsync(CancellationToken.None));
            Assert.Equal("retry", await ScalarStringAsync($"SELECT decision FROM etl_run_resolutions WHERE run_id='{run:D}'"));
        }
        Assert.Equal(firstRun, Guid.Parse((await ScalarStringAsync("SELECT run_id FROM etl_runs ORDER BY created_at_utc LIMIT 1"))!));
        Assert.Equal(1, await ScalarAsync("SELECT COUNT(*) FROM etl_runs WHERE status='pending'"));
    }

    [Fact]
    public async Task A_stuck_run_older_than_the_reset_age_is_abandoned_its_entities_released_and_a_new_full_run_queued()
    {
        var (runId, _) = await RunBlockedByA502Async();
        await ExecuteSqlAsync("UPDATE etl_runs SET finished_at_utc=$at WHERE run_id=$run;", ("$at", DateTimeOffset.UtcNow.AddHours(-25).ToString("O")), ("$run", runId.ToString("D")));
        Assert.Equal(1, (await _store.GetQueueMetricsAsync(CancellationToken.None)).EtlRunsUnresolved);
        Assert.True((await _store.GetQueueMetricsAsync(CancellationToken.None)).DeadLetters >= 1);

        var outcome = await _store.ResetStuckRunsAsync(ResetRequest(DateTimeOffset.UtcNow.AddHours(-24)), DateTimeOffset.UtcNow, CancellationToken.None);

        Assert.Equal(1, outcome.Resolved);
        var reset = Assert.Single(outcome.Runs);
        Assert.Equal((runId, "abandoned", "UPLOAD_OUTCOME_UNKNOWN"), (reset.RunId, reset.Status, reset.ConflictCode));
        Assert.Equal("agent:auto-reset", await ScalarStringAsync($"SELECT operator_id FROM etl_run_resolutions WHERE run_id='{runId:D}'"));
        Assert.Equal("abandon", await ScalarStringAsync($"SELECT decision FROM etl_run_resolutions WHERE run_id='{runId:D}'"));
        Assert.Equal(0, await ScalarAsync($"SELECT COUNT(*) FROM etl_entity_ownership WHERE owner_run_id='{runId:D}' AND released_at_utc IS NULL"));
        var metrics = await _store.GetQueueMetricsAsync(CancellationToken.None);
        Assert.Equal(0, metrics.EtlRunsUnresolved);
        Assert.Equal(0, metrics.DeadLetters);
        Assert.True(metrics.DeadLettersTotal >= 1); // kept as evidence

        Assert.False(outcome.FullRunAlreadyQueued);
        var full = outcome.FullRunId!.Value;
        Assert.Equal("pending", await ScalarStringAsync($"SELECT status FROM etl_runs WHERE run_id='{full:D}'"));
        Assert.Equal("bootstrap_full", await ScalarStringAsync($"SELECT mode FROM etl_jobs WHERE run_id='{full:D}'"));
        Assert.Equal("[\"clients\",\"orders\"]", await ScalarStringAsync($"SELECT requested_entities_json FROM etl_runs WHERE run_id='{full:D}'"));
        using var acceptance = JsonDocument.Parse((await ScalarStringAsync($"SELECT acceptance_result_json FROM etl_jobs WHERE run_id='{full:D}'"))!);
        Assert.Equal(runId, acceptance.RootElement.GetProperty("reset").GetProperty("runs")[0].GetGuid());
        // The new full run can be dispatched: the reset released everything it needs.
        Assert.IsType<EtlJobClaimOutcome.Claimed>(await _store.TryClaimEtlJobAsync(
            Guid.Parse((await ScalarStringAsync($"SELECT job_id FROM etl_jobs WHERE run_id='{full:D}'"))!), "test-dispatcher", DateTimeOffset.UtcNow.AddMinutes(5), DateTimeOffset.UtcNow, CancellationToken.None));

        // Nothing is left to reset.
        var again = await _store.ResetStuckRunsAsync(ResetRequest(DateTimeOffset.UtcNow), DateTimeOffset.UtcNow, CancellationToken.None);
        Assert.Empty(again.Runs);
        Assert.Null(again.FullRunId);
    }

    [Fact]
    public async Task A_run_stuck_for_less_than_the_reset_age_is_left_alone()
    {
        var (runId, _) = await RunBlockedByA502Async();

        var outcome = await _store.ResetStuckRunsAsync(ResetRequest(DateTimeOffset.UtcNow.AddHours(-24)), DateTimeOffset.UtcNow, CancellationToken.None);

        Assert.Empty(outcome.Runs);
        Assert.Null(outcome.FullRunId);
        Assert.Null(await ScalarStringAsync($"SELECT resolved_at_utc FROM etl_runs WHERE run_id='{runId:D}'"));
    }

    [Fact]
    public async Task A_full_run_already_waiting_behind_the_stuck_run_is_reused_instead_of_queuing_another()
    {
        // Production 14–18.11: ERP's nightly start_full_sync jobs were accepted and waited behind the stuck run.
        var (stuck, _) = await RunBlockedByA502Async();
        var waiting = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow.ToString("O");
        await ExecuteSqlAsync(
            "INSERT INTO etl_runs(run_id,mode,requested_entities_json,status,configuration_version,created_at_utc,updated_at_utc,row_version) VALUES($run,'bootstrap_full','[\"clients\"]','pending',7,$now,$now,1);",
            ("$run", waiting.ToString("D")), ("$now", now));
        await ExecuteSqlAsync(
            "INSERT INTO etl_jobs(job_id,command_id,run_id,mode,entities_json,configuration_version,status,command_payload_hash,acceptance_result_json,created_at_utc,updated_at_utc,row_version) VALUES($job,$cmd,$run,'bootstrap_full',$defs,7,'deferred','hash','{}',$now,$now,1);",
            ("$job", Guid.NewGuid().ToString("D")), ("$cmd", Guid.NewGuid().ToString("D")), ("$run", waiting.ToString("D")),
            ("$defs", JsonSerializer.Serialize(new[] { Entity("clients") }, JsonOptions)), ("$now", now));

        var outcome = await _store.ResetStuckRunsAsync(ResetRequest(DateTimeOffset.UtcNow, [stuck]), DateTimeOffset.UtcNow, CancellationToken.None);

        Assert.Equal(1, outcome.Resolved);
        Assert.True(outcome.FullRunAlreadyQueued);
        Assert.Equal(waiting, outcome.FullRunId);
        Assert.Equal(1, await ScalarAsync("SELECT COUNT(*) FROM etl_jobs WHERE status IN ('pending','deferred')"));
    }

    [Fact]
    public async Task A_named_run_that_is_not_stuck_is_reported_as_refused_and_nothing_is_queued()
    {
        var unknown = Guid.NewGuid();

        var outcome = await _store.ResetStuckRunsAsync(ResetRequest(DateTimeOffset.UtcNow, [unknown]), DateTimeOffset.UtcNow, CancellationToken.None);

        var run = Assert.Single(outcome.Runs);
        Assert.Equal((unknown, "refused", (EtlRunResolutionRefusal?)EtlRunResolutionRefusal.RunNotResolvable), (run.RunId, run.Status, run.RefusalReason));
        Assert.Null(outcome.FullRunId);
        Assert.Equal(0, await ScalarAsync("SELECT COUNT(*) FROM etl_runs"));
    }

    [Fact]
    public void After_a_reset_the_heartbeat_says_ETL_AUTO_RESET_until_a_run_succeeds()
    {
        var state = new ErpOnecAgent.Service.Runtime.AgentRuntimeState();
        state.SetRemoteMode(AgentMode.Normal);
        state.CompleteBootstrap();
        state.OnecCommandApiAvailable = true;
        state.OnecODataAvailable = true;
        var metrics = new ErpOnecAgent.Service.Runtime.AgentMetrics(long.MaxValue, 0, 0, 0, 0);
        (string, string) Health() => ErpOnecAgent.Service.Workers.HeartbeatWorker.EvaluateHealth(state, metrics, new StorageOptions(), TimeSpan.FromSeconds(30), new QueueMetrics(0, 0, 0, 0));
        Assert.Equal(("healthy", "OK"), Health());

        state.LastEtlSuccessAtUtc = DateTimeOffset.UtcNow.AddDays(-6);
        state.RecordEtlReset(DateTimeOffset.UtcNow);
        Assert.Equal(("degraded", "ETL_AUTO_RESET"), Health());
        Assert.Equal(1, state.EtlResetCount);

        state.LastEtlSuccessAtUtc = DateTimeOffset.UtcNow.AddSeconds(1);
        Assert.Equal(("healthy", "OK"), Health());
    }

    private static EtlResetRequest ResetRequest(DateTimeOffset blockedBefore, IReadOnlyList<Guid>? runIds = null) =>
        new("agent:auto-reset", "Agent auto reset: test.", blockedBefore, runIds,
            new EtlJobAcceptanceRequest("bootstrap_full", [Entity("clients"), Entity("orders")], 7), SourceNamespace);

    private async Task<Guid> ClaimJobOfRunAsync(Guid runId)
    {
        var jobId = Guid.Parse((await ScalarStringAsync($"SELECT job_id FROM etl_jobs WHERE run_id='{runId:D}'"))!);
        return Assert.IsType<EtlJobClaimOutcome.Claimed>(
            await _store.TryClaimEtlJobAsync(jobId, "test-dispatcher", DateTimeOffset.UtcNow.AddMinutes(5), DateTimeOffset.UtcNow, CancellationToken.None)).Claim.ExtractionClaimId;
    }

    // ---------- helpers ----------

    private EtlUnknownOutcomeWorker Worker(LookupErp erp, EtlOptions? options = null) => new(_store, erp, new ErpOnecAgent.Service.Runtime.AgentRuntimeState(),
        Options.Create(options ?? new EtlOptions()), Options.Create(new OnecOptions { SourceBinding = Binding }), NullLogger<EtlUnknownOutcomeWorker>.Instance);

    // The identity the closing complete carries when the run recorded none.
    private static readonly OnecSourceBindingOptions Binding = new()
    {
        DatabaseId = "11111111-1111-1111-1111-111111111111",
        ExportEpoch = "22222222-2222-2222-2222-222222222222",
        Environment = "test",
        ODataEndpoint = "https://onec.example.test/odata"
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
