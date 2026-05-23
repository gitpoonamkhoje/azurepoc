using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using PollProcessorFunction.Configuration;
using PollProcessorFunction.Models;
using PollProcessorFunction.Services;

namespace PollProcessorFunction.Functions.Activities;

public sealed class PollActivity
{
    private readonly IEnvironmentResources _resources;
    private readonly IPollProcessRepository _repository;
    private readonly IFileReadyChecker _fileReadyChecker;
    private readonly IAdfPipelineTriggerService _adfTrigger;
    private readonly ILogger<PollActivity> _log;

    public PollActivity(
        IEnvironmentResources resources,
        IPollProcessRepository repository,
        IFileReadyChecker fileReadyChecker,
        IAdfPipelineTriggerService adfTrigger,
        ILogger<PollActivity> log)
    {
        _resources = resources;
        _repository = repository;
        _fileReadyChecker = fileReadyChecker;
        _adfTrigger = adfTrigger;
        _log = log;
    }

    [Function("PollActivity")]
    public async Task<bool> RunAsync([ActivityTrigger] PollRequest input, CancellationToken cancellationToken)
    {
        await using var conn = _resources.CreateSqlConnection();
        await conn.OpenAsync(cancellationToken);

        var concurrency = await _repository.GetConcurrencyLimitAsync(conn, input.AppId, cancellationToken);
        var active = await _repository.GetActiveCountAsync(conn, input.AppId, cancellationToken);

        if (active >= concurrency)
        {
            _log.LogInformation(
                "AppId {AppId} at concurrency limit ({Active}/{Limit})",
                input.AppId,
                active,
                concurrency);
            return false;
        }

        var waiting = await _repository.GetWaitingItemsAsync(conn, input.AppId, cancellationToken);
        if (waiting.Count == 0)
        {
            _log.LogInformation("AppId {AppId} has no waiting poll_process rows", input.AppId);
            return true;
        }

        var share = _resources.CreateFileShareClient();
        var slots = concurrency - active;

        foreach (var item in waiting.Take(slots))
        {
            if (!await _repository.TryMarkActiveAsync(conn, item.Id, cancellationToken))
            {
                continue;
            }

            var mode = ResolveMode(item, input);
            var conditionMet = await IsConditionMetAsync(share, conn, item, mode, cancellationToken);

            if (!conditionMet)
            {
                await _repository.RevertToWaitingAsync(conn, item.Id, cancellationToken);
                continue;
            }

            await ProcessReadyItemAsync(conn, item, cancellationToken);
        }

        return false;
    }

    private async Task<bool> IsConditionMetAsync(
        Azure.Storage.Files.Shares.ShareClient share,
        Microsoft.Data.SqlClient.SqlConnection conn,
        PollItem item,
        string mode,
        CancellationToken cancellationToken)
    {
        if (mode == "S")
        {
            return await _repository.EvaluateSqlConditionAsync(conn, item, cancellationToken);
        }

        if (mode == "F")
        {
            return await _fileReadyChecker.IsConditionMetAsync(share, item, cancellationToken);
        }

        _log.LogWarning("Poll item {ItemId} has unknown mode '{Mode}'; skipping", item.Id, mode);
        return false;
    }

    private async Task ProcessReadyItemAsync(
        Microsoft.Data.SqlClient.SqlConnection conn,
        PollItem item,
        CancellationToken cancellationToken)
    {
        if (string.Equals(item.JobName, PollProcessConstants.DbaLoopback, StringComparison.OrdinalIgnoreCase))
        {
            _log.LogInformation("DBA_LOOPBACK for poll item {ItemId}; marking complete without ADF trigger", item.Id);
            await _repository.MarkCompleteAsync(conn, item.Id, cancellationToken);
            await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
            return;
        }

        await _adfTrigger.TriggerAsync(item, cancellationToken);
        await _repository.MarkCompleteAsync(conn, item.Id, cancellationToken);

        _log.LogInformation(
            "Started pipeline/job {JobName} for poll item {ItemId} (file {FileName})",
            item.JobName,
            item.Id,
            item.FileName);
    }

    private static string ResolveMode(PollItem item, PollRequest input) =>
        string.IsNullOrWhiteSpace(item.Mode) ? input.Mode : item.Mode;
}
