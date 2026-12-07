using Microsoft.Extensions.Options;
using VehicleCache.Core;
using VehicleCache.Core.Valkey;

namespace VehicleCache.Worker;

public enum HandleOutcome
{
    Applied,
    /// <summary>Stale, duplicate, or the vehicle is already deleted.</summary>
    NoOp,
    Ignored,
    /// <summary>Malformed: stored in the dead-letter topic, not applied.</summary>
    DeadLettered,
}

/// <summary>
/// Handles one CDC record. Returns only when the record is fully taken care of (applied to Valkey or stored in
/// the dead-letter topic): the caller may then store its offset. Never skips a record: failures of Valkey or of
/// the dead-letter topic are retried with backoff, blocking this partition until they recover.
/// </summary>
public sealed class CdcMessageHandler(
    IOptions<WorkerOptions> options,
    DebeziumParser parser,
    IVehicleViewStore store,
    IDeadLetterSink deadLetters,
    ILogger<CdcMessageHandler> logger)
{
    private static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(5);

    /// <summary>First retry delay; doubles up to 5 s. Settable so tests do not wait.</summary>
    public TimeSpan InitialRetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    public async Task<HandleOutcome> HandleAsync(CdcRecord record, CancellationToken ct)
    {
        CdcChange change;
        try
        {
            change = record.Topic == options.Value.VehiclesTopic
                ? parser.ParseVehicle(record.Value)
                : parser.ParsePosition(record.Value);
        }
        catch (CdcFormatException e)
        {
            logger.LogError("Malformed event {Topic}[{Partition}]@{Offset} sent to {Dlq}: {Reason}",
                record.Topic, record.Partition, record.Offset, options.Value.DeadLetterTopic, e.Message);
            await RetryAsync(async () => { await deadLetters.SendAsync(record, e.Message, ct); return true; },
                "Dead-letter produce", ct);
            return HandleOutcome.DeadLettered;
        }

        var outcome = await RetryAsync(() => store.ApplyAsync(change), "Valkey write", ct);
        return outcome switch
        {
            ApplyOutcome.Applied => HandleOutcome.Applied,
            ApplyOutcome.NoOp => HandleOutcome.NoOp,
            _ => HandleOutcome.Ignored,
        };
    }

    private async Task<T> RetryAsync<T>(Func<Task<T>> action, string what, CancellationToken ct)
    {
        var delay = InitialRetryDelay;
        while (true)
        {
            try
            {
                return await action();
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                logger.LogWarning(e, "{What} failed, retrying in {Delay}", what, delay);
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxDelay.Ticks));
            }
        }
    }
}
