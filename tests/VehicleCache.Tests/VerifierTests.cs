using VehicleCache.Core;
using VehicleCache.Core.Valkey;
using VehicleCache.Scenario;
using VehicleCache.Verifier;

namespace VehicleCache.Tests;

[Collection(nameof(ValkeyCollection))]
public class VerifierTests(ValkeyFixture valkey)
{
    private static readonly ScenarioOptions Options = new(Seed: 11);

    private async Task<IReadOnlyList<Mismatch>> ProjectAndCompareAsync(IEnumerable<CdcChange> changes, IReadOnlyList<WriteOp> ops)
    {
        await valkey.FlushAsync();
        var store = new ValkeyVehicleViewStore(valkey.Connection);
        foreach (var change in changes) await store.ApplyAsync(change);
        return ViewVerifier.Compare(ExpectedView.Build(ops), await ViewDump.ReadAsync(valkey.Connection));
    }

    [Fact]
    public async Task Full_scenario_projected_in_random_order_with_redelivery_matches_the_oracle()
    {
        var ops = ScenarioGenerator.Generate(Options);
        var changes = SimulatedCdc.FromOps(ops);
        var deliveries = changes.Concat(changes).ToArray();
        new Random(1).Shuffle(deliveries);

        var mismatches = await ProjectAndCompareAsync(deliveries, ops);

        Assert.Empty(mismatches);
    }

    [Fact]
    public async Task Losing_an_event_is_detected()
    {
        var ops = ScenarioGenerator.Generate(Options);
        var changes = SimulatedCdc.FromOps(ops);
        // Drop every state event of one live vehicle: its state must then be reported missing.
        var victim = ExpectedView.Build(ops).First(e => !e.Value.Deleted && e.Value.State is not null).Key;
        changes.RemoveAll(c => c is VehicleStateChanged s && s.VehicleId == victim);

        var mismatches = await ProjectAndCompareAsync(changes, ops);

        Assert.Single(mismatches);
    }

    [Fact]
    public async Task Missing_vehicle_is_detected()
    {
        var ops = ScenarioGenerator.Generate(Options);
        var mismatches = await ProjectAndCompareAsync([], ops);

        Assert.Equal(ExpectedView.Build(ops).Count, mismatches.Count);
        Assert.All(mismatches, m => Assert.Null(m.Actual));
    }

    [Fact]
    public void Expected_fields_follow_the_reader_contract()
    {
        var t = new DateTimeOffset(2026, 1, 1, 0, 0, 5, TimeSpan.Zero);

        Assert.Equal(new SortedDictionary<string, string> { ["deleted"] = "1" },
            ViewVerifier.ExpectedFields(new ExpectedVehicle(true, null, null, null, null, null)));

        Assert.Equal(new SortedDictionary<string, string>
            {
                ["lat"] = "-23.5", ["lng"] = "-46.6", ["recorded_at"] = "2026-01-01T00:00:05.000000Z",
            },
            ViewVerifier.ExpectedFields(new ExpectedVehicle(false, null, null, -23.5, -46.6, t)));
    }
}
