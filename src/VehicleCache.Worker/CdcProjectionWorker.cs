using Confluent.Kafka;
using Microsoft.Extensions.Options;
using VehicleCache.Core;
using VehicleCache.Core.Valkey;

namespace VehicleCache.Worker;

/// <summary>
/// Consumes both CDC topics and projects them into the Valkey view.
/// Delivery is at-least-once: an offset is stored only after Valkey acknowledged the write,
/// which is safe because every write is idempotent and order-independent.
/// </summary>
public sealed class CdcProjectionWorker(
    IOptions<WorkerOptions> options,
    DebeziumParser parser,
    IVehicleViewStore store,
    ILogger<CdcProjectionWorker> logger) : BackgroundService
{
    // Consume() blocks; run the loop off the host startup path.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken ct)
    {
        var o = options.Value;
        var config = new ConsumerConfig
        {
            BootstrapServers = o.KafkaBootstrapServers,
            GroupId = o.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,        // commits periodically...
            EnableAutoOffsetStore = false,  // ...but only offsets we explicitly stored after a successful write
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config)
            .SetErrorHandler((_, e) => logger.LogWarning("Kafka error: {Reason} (fatal={Fatal})", e.Reason, e.IsFatal))
            .Build();

        consumer.Subscribe([o.VehiclesTopic, o.PositionsTopic]);
        logger.LogInformation("Subscribed to {Vehicles} and {Positions}", o.VehiclesTopic, o.PositionsTopic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<Ignore, string> result;
                try
                {
                    result = consumer.Consume(ct);
                }
                catch (ConsumeException e) when (!e.Error.IsFatal)
                {
                    logger.LogWarning("Consume error: {Reason}", e.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), ct);
                    continue;
                }

                if (result is null || result.IsPartitionEOF) continue;

                var change = Parse(result, o);
                var outcome = await ApplyWithRetryAsync(change, ct);
                logger.LogDebug("{Topic}[{Partition}]@{Offset} {Change} -> {Outcome}",
                    result.Topic, result.Partition.Value, result.Offset.Value, change.GetType().Name, outcome);

                consumer.StoreOffset(result);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // shutting down
        }
        finally
        {
            consumer.Close(); // commits stored offsets and leaves the group cleanly
        }
    }

    private CdcChange Parse(ConsumeResult<Ignore, string> result, WorkerOptions o)
    {
        // Value is null for Kafka tombstones even though the generic type is non-nullable.
        string? value = result.Message.Value;
        try
        {
            return result.Topic == o.VehiclesTopic
                ? parser.ParseVehicle(value)
                : parser.ParsePosition(value);
        }
        catch (CdcFormatException e)
        {
            // Poison message: skipping keeps the partition moving. A DLQ topic is the next step (see spec).
            logger.LogError("Skipping malformed event {Topic}[{Partition}]@{Offset}: {Reason}",
                result.Topic, result.Partition.Value, result.Offset.Value, e.Message);
            return new IgnoredChange("malformed");
        }
    }

    /// <summary>Never skips a valid event: retries until Valkey accepts it, blocking this partition.</summary>
    private async Task<ApplyOutcome> ApplyWithRetryAsync(CdcChange change, CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(100);
        while (true)
        {
            try
            {
                return await store.ApplyAsync(change);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                logger.LogWarning(e, "Valkey write failed, retrying in {Delay}", delay);
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 5_000));
            }
        }
    }
}
