using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VehicleCache.Core;
using VehicleCache.Core.Valkey;
using VehicleCache.Worker;

namespace VehicleCache.Tests;

/// <summary>
/// B18 (malformed event goes to the dead-letter topic) and B19 (Valkey outage is retried, never skipped),
/// against the worker's per-record handler with in-memory doubles. No Kafka or Valkey needed.
/// </summary>
public class CdcMessageHandlerTests
{
    private const string VehiclesTopic = "fleet.public.vehicles";
    private const string PositionsTopic = "fleet.public.positions";

    private static readonly string ValidVehicle = """
        {
          "before": null,
          "after": { "id": "7f1c2a9e-0000-4000-8000-000000000001", "state": "ACTIVE", "updated_at": "2026-01-01T10:00:00.000000Z" },
          "source": { "lsn": 100, "ts_ms": 1767261600000, "snapshot": "false" },
          "op": "c"
        }
        """;

    private sealed class FakeStore : IVehicleViewStore
    {
        public int FailuresLeft { get; set; }
        public List<CdcChange> Applied { get; } = [];

        public Task<ApplyOutcome> ApplyAsync(CdcChange change)
        {
            if (FailuresLeft-- > 0) throw new InvalidOperationException("Valkey down");
            Applied.Add(change);
            return Task.FromResult(change is IgnoredChange ? ApplyOutcome.Ignored : ApplyOutcome.Applied);
        }
    }

    private sealed class FakeDeadLetters : IDeadLetterSink
    {
        public int FailuresLeft { get; set; }
        public List<(CdcRecord Record, string Error)> Sent { get; } = [];

        public Task SendAsync(CdcRecord record, string error, CancellationToken ct)
        {
            if (FailuresLeft-- > 0) throw new InvalidOperationException("Kafka down");
            Sent.Add((record, error));
            return Task.CompletedTask;
        }
    }

    private static CdcMessageHandler Handler(FakeStore store, FakeDeadLetters dlq) =>
        new(Options.Create(new WorkerOptions { VehiclesTopic = VehiclesTopic, PositionsTopic = PositionsTopic }),
            new DebeziumParser(TimeSpan.FromMinutes(5)), store, dlq, NullLogger<CdcMessageHandler>.Instance)
        {
            InitialRetryDelay = TimeSpan.Zero,
        };

    private static CdcRecord Record(string topic, string? value, long offset = 7) =>
        new(topic, Partition: 1, offset, Key: Encoding.UTF8.GetBytes("{\"id\":\"k\"}"), value);

    [Theory]
    [InlineData(VehiclesTopic, "not json")]
    [InlineData(VehiclesTopic, """{"op":"c","after":{"id":"7f1c2a9e-0000-4000-8000-000000000001"},"source":{}}""")]
    [InlineData(PositionsTopic, """{"op":"c","after":null,"source":{"lsn":1}}""")]
    public async Task B18_malformed_event_goes_to_the_dead_letter_topic_unchanged_and_is_not_applied(string topic, string value)
    {
        // Given a malformed CDC record
        var store = new FakeStore();
        var dlq = new FakeDeadLetters();
        var record = Record(topic, value);
        // When it is handled
        var outcome = await Handler(store, dlq).HandleAsync(record, CancellationToken.None);
        // Then the original record is stored in the dead-letter topic with the error, and Valkey is untouched
        Assert.Equal(HandleOutcome.DeadLettered, outcome);
        var (sent, error) = Assert.Single(dlq.Sent);
        Assert.Same(record, sent);
        Assert.False(string.IsNullOrWhiteSpace(error));
        Assert.Empty(store.Applied);
    }

    [Fact]
    public async Task B18_dead_letter_failure_is_retried_until_it_succeeds_never_dropped()
    {
        // Given the dead-letter topic fails twice
        var store = new FakeStore();
        var dlq = new FakeDeadLetters { FailuresLeft = 2 };
        // When a malformed record is handled
        var outcome = await Handler(store, dlq).HandleAsync(Record(VehiclesTopic, "not json"), CancellationToken.None);
        // Then the handler only returns (and the offset may be stored) once the record was dead-lettered
        Assert.Equal(HandleOutcome.DeadLettered, outcome);
        Assert.Single(dlq.Sent);
    }

    [Fact]
    public async Task Valid_event_is_applied_and_not_dead_lettered()
    {
        var store = new FakeStore();
        var dlq = new FakeDeadLetters();

        var outcome = await Handler(store, dlq).HandleAsync(Record(VehiclesTopic, ValidVehicle), CancellationToken.None);

        Assert.Equal(HandleOutcome.Applied, outcome);
        Assert.IsType<VehicleStateChanged>(Assert.Single(store.Applied));
        Assert.Empty(dlq.Sent);
    }

    [Fact]
    public async Task Tombstone_is_ignored_not_dead_lettered()
    {
        var store = new FakeStore();
        var dlq = new FakeDeadLetters();

        var outcome = await Handler(store, dlq).HandleAsync(Record(VehiclesTopic, null), CancellationToken.None);

        Assert.Equal(HandleOutcome.Ignored, outcome);
        Assert.Empty(dlq.Sent);
    }

    [Fact]
    public async Task B19_valkey_outage_is_retried_and_the_event_is_never_skipped()
    {
        // Given Valkey fails three times
        var store = new FakeStore { FailuresLeft = 3 };
        var dlq = new FakeDeadLetters();
        // When a valid event is handled
        var outcome = await Handler(store, dlq).HandleAsync(Record(VehiclesTopic, ValidVehicle), CancellationToken.None);
        // Then it is eventually applied, exactly once, and never dead-lettered
        Assert.Equal(HandleOutcome.Applied, outcome);
        Assert.Single(store.Applied);
        Assert.Empty(dlq.Sent);
    }

    [Fact]
    public async Task Shutdown_during_a_valkey_outage_stops_without_completing_the_record()
    {
        // Given Valkey is down for good
        var store = new FakeStore { FailuresLeft = int.MaxValue };
        var handler = new CdcMessageHandler(
            Options.Create(new WorkerOptions()), new DebeziumParser(TimeSpan.FromMinutes(5)), store,
            new FakeDeadLetters(), NullLogger<CdcMessageHandler>.Instance)
        {
            InitialRetryDelay = TimeSpan.FromMilliseconds(10),
        };
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        // When the worker shuts down, then handling is cancelled (so the offset is never stored)
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => handler.HandleAsync(Record(VehiclesTopic, ValidVehicle), cts.Token));
        Assert.Empty(store.Applied);
    }
}
