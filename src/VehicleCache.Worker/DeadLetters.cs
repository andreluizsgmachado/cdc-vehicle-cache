using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace VehicleCache.Worker;

/// <summary>A consumed CDC record, decoupled from the Kafka client so the handling logic is testable.</summary>
public sealed record CdcRecord(string Topic, int Partition, long Offset, byte[]? Key, string? Value);

/// <summary>Where records that cannot be parsed go, so they are kept instead of lost.</summary>
public interface IDeadLetterSink
{
    /// <summary>Completes only once the record is durably stored; throws otherwise.</summary>
    Task SendAsync(CdcRecord record, string error, CancellationToken ct);
}

/// <summary>
/// Produces the original key and value, unchanged, to the dead-letter topic, with the source coordinates and
/// the error as headers. acks=all and idempotence, so an acknowledged record is durable and not duplicated by
/// producer retries (it can still be duplicated if the worker crashes after the ack, before storing the offset:
/// at-least-once, like everything else in the worker).
/// </summary>
public sealed class KafkaDeadLetterSink : IDeadLetterSink, IDisposable
{
    private readonly IProducer<byte[], string> _producer;
    private readonly string _topic;

    public KafkaDeadLetterSink(IOptions<WorkerOptions> options)
    {
        var o = options.Value;
        _topic = o.DeadLetterTopic;
        _producer = new ProducerBuilder<byte[], string>(new ProducerConfig
        {
            BootstrapServers = o.KafkaBootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
        }).Build();
    }

    public async Task SendAsync(CdcRecord record, string error, CancellationToken ct)
    {
        var message = new Message<byte[], string>
        {
            Key = record.Key!,                 // a null key is valid in Kafka and is kept as-is
            Value = record.Value ?? string.Empty, // tombstones never get here: the parser ignores them
            Headers = new Headers
            {
                { "dlq.source.topic", Encoding.UTF8.GetBytes(record.Topic) },
                { "dlq.source.partition", Encoding.UTF8.GetBytes(record.Partition.ToString()) },
                { "dlq.source.offset", Encoding.UTF8.GetBytes(record.Offset.ToString()) },
                { "dlq.error", Encoding.UTF8.GetBytes(error) },
            },
        };
        await _producer.ProduceAsync(_topic, message, ct);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
