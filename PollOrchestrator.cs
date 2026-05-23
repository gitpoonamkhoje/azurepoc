using Microsoft.Azure.Functions.Worker;
using Microsoft.DurableTask;
using PollProcessorFunction.Models;

namespace PollProcessorFunction.Functions;

public static class PollOrchestrator
{
    [Function("PollOrchestrator")]
    public static async Task RunAsync([OrchestrationTrigger] TaskOrchestrationContext context)
    {
        var input = context.GetInput<PollRequest>() ?? new PollRequest();

        bool isRetry = await context.CallActivityAsync<bool>(
            "DetectRetryActivity",
            input);

        if (isRetry)
        {
            await context.CallActivityAsync(
                "FixIncompleteActivity",
                input);
        }

        bool shouldReset = input.Reset;
        if (shouldReset && !isRetry)
        {
            await context.CallActivityAsync(
                "ResetStatusActivity",
                input);
        }

        DateTime stopTime = context.CurrentUtcDateTime.AddHours(input.PollForHours);

        while (context.CurrentUtcDateTime < stopTime)
        {
            bool completed = await context.CallActivityAsync<bool>(
                "PollActivity",
                input);

            if (completed)
            {
                break;
            }

            await context.CreateTimer(
                context.CurrentUtcDateTime.AddSeconds(30),
                CancellationToken.None);
        }

        await context.CallActivityAsync(
            "FinalizeActivity",
            input);
    }
}

