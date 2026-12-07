using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace VehicleCache.Worker;

/// <summary>
/// Consumes both CDC topics and hands each record to <see cref="CdcMessageHandler"/>.
/// Delivery is at-least-once: an offset is stored only after the record was applied to Valkey (or stored in the
/// dead-letter topic), which is safe because every write is idempotent and order-independent.
/// </summary>
public sealed class CdcProjectionWorker(
    IOptions<WorkerOptions> options,
    CdcMessageHandler handler,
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

        // The key is kept as raw bytes so a malformed record reaches the dead-letter topic unchanged.
        using var consumer = new ConsumerBuilder<byte[], string>(config)
            .SetErrorHandler((_, e) => logger.LogWarning("Kafka error: {Reason} (fatal={Fatal})", e.Reason, e.IsFatal))
            .Build();

        consumer.Subscribe([o.VehiclesTopic, o.PositionsTopic]);
        logger.LogInformation("Subscribed to {Vehicles} and {Positions}", o.VehiclesTopic, o.PositionsTopic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<byte[], string> result;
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

                // Key and Value are null for null keys and Kafka tombstones, despite the non-nullable generic types.
                var record = new CdcRecord(result.Topic, result.Partition.Value, result.Offset.Value,
                    result.Message.Key, result.Message.Value);
                var outcome = await handler.HandleAsync(record, ct);
                logger.LogDebug("{Topic}[{Partition}]@{Offset} -> {Outcome}",
                    record.Topic, record.Partition, record.Offset, outcome);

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
}
