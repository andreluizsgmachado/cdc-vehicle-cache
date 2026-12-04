using System.Text.Json;
using VehicleCache.Core;
using VehicleCache.Core.Valkey;

namespace VehicleCache.Tests;

/// <summary>
/// Contract test against events captured from the real stack (Debezium 3.7.1 + PostgreSQL 17, JSON converter
/// without schemas). If a Debezium upgrade changes the envelope, these break before production does.
/// Captured sequence: snapshot (vehicle A + its position), then streaming: update A, insert B, position B, delete B.
/// </summary>
[Collection(nameof(ValkeyCollection))]
public class RealDebeziumEventsTests(ValkeyFixture valkey)
{
    private static readonly Guid A = Guid.Parse("aaaaaaaa-0000-4000-8000-000000000001");
    private static readonly Guid B = Guid.Parse("bbbbbbbb-0000-4000-8000-000000000002");
    private readonly DebeziumParser _parser = new(TimeSpan.FromMinutes(5));

    private static List<(string Table, string Value)> Fixture() =>
        File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", "debezium-3.7.1-postgres17.jsonl"))
            .Where(l => l.Length > 0)
            .Select(l => JsonDocument.Parse(l).RootElement)
            .Select(e => (e.GetProperty("table").GetString()!, e.GetProperty("value").GetRawText()))
            .ToList();

    private List<CdcChange> Parse(string table) =>
        Fixture().Where(f => f.Table == table)
            .Select(f => table == "vehicles" ? _parser.ParseVehicle(f.Value) : _parser.ParsePosition(f.Value))
            .ToList();

    [Fact]
    public void Vehicle_events_parse_as_expected()
    {
        var v = Parse("vehicles");

        Assert.Collection(v,
            e => Assert.Equal(new VehicleStateChanged(A, "ACTIVE", "2026-01-01T10:00:00.123456Z", Versions.State(true, 26826824)), e),
            e => Assert.Equal(new VehicleStateChanged(A, "IDLE", "2026-01-01T10:05:00.000000Z", Versions.State(false, 26826920)), e),
            e => Assert.Equal(new VehicleStateChanged(B, "REGISTERED", "2026-01-01T11:00:00.000000Z", Versions.State(false, 26827240)), e),
            // Debezium fills NOT NULL columns of the delete's before-image with placeholders ("" / epoch);
            // the parser must rely on the primary key only.
            e => Assert.Equal(new VehicleDeleted(B), e));
    }

    [Fact]
    public void Position_events_parse_as_expected()
    {
        var p = Parse("positions");

        Assert.Collection(p,
            e =>
            {
                var pos = Assert.IsType<PositionRecorded>(e);
                Assert.Equal((A, "-23.5505", "-46.6333", "2026-01-01T10:00:01.000000Z"), (pos.VehicleId, pos.Lat, pos.Lng, pos.RecordedAt));
                Assert.EndsWith(":" + 26826824L.ToString("D20"), pos.Version); // snapshot LSN as tiebreaker
            },
            e =>
            {
                var pos = Assert.IsType<PositionRecorded>(e);
                Assert.Equal((B, "-22.9068", "-43.1729", "2026-01-01T11:00:02.500000Z"), (pos.VehicleId, pos.Lat, pos.Lng, pos.RecordedAt));
            });
    }

    [Fact]
    public async Task Real_events_in_reverse_order_still_produce_the_correct_view()
    {
        await valkey.FlushAsync();
        var store = new ValkeyVehicleViewStore(valkey.Connection);
        var all = Parse("vehicles").Concat(Parse("positions")).Reverse();

        foreach (var change in all) await store.ApplyAsync(change);

        var view = await ViewDump.ReadAsync(valkey.Connection);
        var a = view[ViewSchema.Key(A)];
        Assert.Equal("IDLE", a[ViewSchema.State]);                      // streaming update beats snapshot
        Assert.Equal("-23.5505", a[ViewSchema.Lat]);
        Assert.Equal(new SortedDictionary<string, string> { ["deleted"] = "1" }, view[ViewSchema.Key(B)]);
    }
}
