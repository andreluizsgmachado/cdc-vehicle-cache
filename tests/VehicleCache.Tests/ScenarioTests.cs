using VehicleCache.Scenario;

namespace VehicleCache.Tests;

public class ScenarioTests
{
    private static readonly ScenarioOptions Options = new();

    [Fact]
    public void Same_seed_produces_identical_ops()
    {
        Assert.Equal(ScenarioGenerator.Generate(Options), ScenarioGenerator.Generate(Options));
    }

    [Fact]
    public void Different_seed_produces_different_vehicle_ids()
    {
        var a = ScenarioGenerator.Generate(Options).OfType<InsertVehicle>().Select(v => v.Id);
        var b = ScenarioGenerator.Generate(Options with { Seed = 43 }).OfType<InsertVehicle>().Select(v => v.Id);
        Assert.Empty(a.Intersect(b));
    }

    [Fact]
    public void Scenario_covers_every_hard_case()
    {
        var ops = ScenarioGenerator.Generate(Options);
        var positions = ops.OfType<InsertPosition>().ToList();

        // duplicate inserts and duplicate updates
        Assert.True(positions.Count > positions.Distinct().Count(), "no duplicate position inserts");
        var updates = ops.OfType<UpdateVehicle>().ToList();
        Assert.True(updates.Count > updates.Distinct().Count(), "no duplicate vehicle updates");

        // out-of-order positions: some insert is recorded earlier than a previous one of the same vehicle
        Assert.True(positions.GroupBy(p => p.VehicleId).Any(g =>
            g.Zip(g.Skip(1)).Any(pair => pair.Second.RecordedAt < pair.First.RecordedAt)), "no out-of-order positions");

        // out-of-order updates: business time goes backwards across consecutive committed updates
        Assert.True(ops.Where(o => o is InsertVehicle or UpdateVehicle)
            .GroupBy(o => o is InsertVehicle i ? i.Id : ((UpdateVehicle)o).Id)
            .Any(g => g.Select(o => o is InsertVehicle i ? i.UpdatedAt : ((UpdateVehicle)o).UpdatedAt)
                .Zip(g.Skip(1).Select(o => ((UpdateVehicle)o).UpdatedAt))
                .Any(pair => pair.Second < pair.First)), "no out-of-order updates");

        // position before vehicle insert
        var insertedAt = ops.Select((op, i) => (op, i)).Where(x => x.op is InsertVehicle)
            .ToDictionary(x => ((InsertVehicle)x.op).Id, x => x.i);
        Assert.Contains(ops.Select((op, i) => (op, i)), x =>
            x.op is InsertPosition p && insertedAt.TryGetValue(p.VehicleId, out var at) && x.i < at);

        // late position after delete
        var deletedAt = ops.Select((op, i) => (op, i)).Where(x => x.op is DeleteVehicle)
            .ToDictionary(x => ((DeleteVehicle)x.op).Id, x => x.i);
        Assert.NotEmpty(deletedAt);
        Assert.Contains(ops.Select((op, i) => (op, i)), x =>
            x.op is InsertPosition p && deletedAt.TryGetValue(p.VehicleId, out var at) && x.i > at);

        // vehicle never registered
        Assert.Contains(positions, p => !insertedAt.ContainsKey(p.VehicleId));
    }

    [Fact]
    public void Expected_view_follows_commit_order_for_state_not_business_time()
    {
        var id = Guid.NewGuid();
        var t0 = ScenarioGenerator.BaseTime;
        var view = ExpectedView.Build(
        [
            new InsertVehicle(id, "AAA0A00", "REGISTERED", t0),
            new UpdateVehicle(id, "ACTIVE", t0.AddMinutes(10)),
            new UpdateVehicle(id, "IDLE", t0.AddMinutes(5)), // older business time, committed last -> wins
        ]);

        Assert.Equal("IDLE", view[id].State);
        Assert.Equal(t0.AddMinutes(5), view[id].StateUpdatedAt);
    }

    [Fact]
    public void Expected_view_keeps_latest_recorded_position_and_breaks_ties_by_commit_order()
    {
        var id = Guid.NewGuid();
        var t0 = ScenarioGenerator.BaseTime;
        var view = ExpectedView.Build(
        [
            new InsertPosition(id, 1, 1, t0.AddSeconds(10)),
            new InsertPosition(id, 2, 2, t0.AddSeconds(5)),  // late -> ignored
            new InsertPosition(id, 3, 3, t0.AddSeconds(10)), // tie -> later commit wins
        ]);

        Assert.Equal(3, view[id].Lat);
        Assert.Null(view[id].State); // position-only vehicle
    }

    [Fact]
    public void Expected_view_delete_is_terminal()
    {
        var id = Guid.NewGuid();
        var t0 = ScenarioGenerator.BaseTime;
        var view = ExpectedView.Build(
        [
            new InsertVehicle(id, "AAA0A00", "ACTIVE", t0),
            new InsertPosition(id, 1, 1, t0),
            new DeleteVehicle(id),
            new InsertPosition(id, 2, 2, t0.AddHours(1)),
        ]);

        Assert.Equal(new ExpectedVehicle(true, null, null, null, null, null), view[id]);
    }
}
