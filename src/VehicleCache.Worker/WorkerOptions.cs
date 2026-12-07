namespace VehicleCache.Worker;

public sealed class WorkerOptions
{
    public const string Section = "Worker";

    public string KafkaBootstrapServers { get; set; } = "localhost:9092";
    public string GroupId { get; set; } = "vehicle-cache-projector";
    public string VehiclesTopic { get; set; } = "fleet.public.vehicles";
    public string PositionsTopic { get; set; } = "fleet.public.positions";
    public string DeadLetterTopic { get; set; } = "fleet.dlq";
    public string ValkeyConnection { get; set; } = "localhost:6379";
    public int MaxFutureSkewSeconds { get; set; } = 300;
}
