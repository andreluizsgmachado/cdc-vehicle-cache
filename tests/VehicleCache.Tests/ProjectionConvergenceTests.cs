using VehicleCache.Core;
using VehicleCache.Core.Valkey;
using F = VehicleCache.Core.Valkey.ViewSchema;

namespace VehicleCache.Tests;

/// <summary>
/// The core correctness claim: the view is a pure, order-independent function of the set of CDC events.
/// Each scenario is applied in many random orders (every event delivered twice) and must always
/// produce exactly the expected view. Arbitrary permutation is stronger than Kafka's guarantees
/// (per-partition order), so passing here covers cross-partition and cross-topic races too.
/// </summary>
[Collection(nameof(ValkeyCollection))]
public class ProjectionConvergenceTests(ValkeyFixture valkey)
{
    private const int Permutations = 200;

    private static Guid V(int n) => Guid.Parse($"00000000-0000-4000-8000-{n:D12}");
    private static string T(string hhmmss) => $"2026-12-03T{hhmmss}.000000Z";

    private static VehicleStateChanged State(int v, string state, long lsn, bool snapshot = false, string at = "10:00:00") =>
        new(V(v), state, T(at), Versions.State(snapshot, lsn));

    private static PositionRecorded Pos(int v, double lat, double lng, string at, long lsn) =>
        new(V(v), Timestamps.Coordinate(lat), Timestamps.Coordinate(lng), T(at),
            Versions.Position(Timestamps.ToUnixMicros(Timestamps.Parse(T(at))), lsn));

    private static readonly CdcChange[] Events =
    [
        // 1: state transitions + out-of-order positions + same-timestamp tie
        State(1, "REGISTERED", 100, snapshot: true),
        State(1, "ACTIVE", 200),
        State(1, "IDLE", 300, at: "10:05:00"),
        Pos(1, 1, 1, "10:00:00", 210),
        Pos(1, 2, 2, "10:00:05", 220),
        Pos(1, 3, 3, "10:00:03", 230), // inserted later, recorded earlier -> must lose
        Pos(1, 4, 4, "10:00:05", 240), // same recordedAt as lsn 220 -> higher LSN wins

        // 2: position committed before the vehicle row exists
        Pos(2, 5, 5, "10:01:00", 150),
        State(2, "ACTIVE", 160),

        // 3: delete is terminal; a late position must not resurrect the vehicle
        State(3, "ACTIVE", 100),
        Pos(3, 6, 6, "10:00:00", 110),
        new VehicleDeleted(V(3)),
        Pos(3, 7, 7, "10:09:00", 115),

        // 4: positions for a vehicle never seen on the vehicles topic
        Pos(4, 8, 8, "10:02:00", 170),

        // 5: streaming change with LSN below the snapshot's consistent point still wins
        State(5, "ACTIVE", 500, snapshot: true),
        State(5, "MAINTENANCE", 450),
    ];

    private static SortedDictionary<string, SortedDictionary<string, string>> Expected()
    {
        static SortedDictionary<string, string> H(params (string k, string v)[] f) =>
            new(f.ToDictionary(x => x.k, x => x.v), StringComparer.Ordinal);

        var pos1 = Pos(1, 4, 4, "10:00:05", 240);
        var pos2 = Pos(2, 5, 5, "10:01:00", 150);
        var pos4 = Pos(4, 8, 8, "10:02:00", 170);

        return new(StringComparer.Ordinal)
        {
            [F.Key(V(1))] = H((F.State, "IDLE"), (F.StateUpdatedAt, T("10:05:00")), (F.StateVersion, Versions.State(false, 300)),
                              (F.Lat, "4"), (F.Lng, "4"), (F.RecordedAt, T("10:00:05")), (F.PositionVersion, pos1.Version)),
            [F.Key(V(2))] = H((F.State, "ACTIVE"), (F.StateUpdatedAt, T("10:00:00")), (F.StateVersion, Versions.State(false, 160)),
                              (F.Lat, "5"), (F.Lng, "5"), (F.RecordedAt, T("10:01:00")), (F.PositionVersion, pos2.Version)),
            [F.Key(V(3))] = H((F.Deleted, "1")),
            [F.Key(V(4))] = H((F.Lat, "8"), (F.Lng, "8"), (F.RecordedAt, T("10:02:00")), (F.PositionVersion, pos4.Version)),
            [F.Key(V(5))] = H((F.State, "MAINTENANCE"), (F.StateUpdatedAt, T("10:00:00")), (F.StateVersion, Versions.State(false, 450))),
        };
    }

    [Fact]
    public async Task Any_order_with_redelivery_converges_to_the_expected_view()
    {
        var expected = ViewDump.ToCanonicalJson(Expected());
        var store = new ValkeyVehicleViewStore(valkey.Connection);
        var deliveries = Events.Concat(Events).ToArray(); // at-least-once: everything delivered twice

        for (var seed = 0; seed < Permutations; seed++)
        {
            await valkey.FlushAsync();
            var order = deliveries.ToArray();
            new Random(seed).Shuffle(order);

            foreach (var change in order)
                await store.ApplyAsync(change);

            var actual = ViewDump.ToCanonicalJson(await ViewDump.ReadAsync(valkey.Connection));
            Assert.True(expected == actual, $"seed {seed} diverged.\nexpected: {expected}\nactual:   {actual}");
        }
    }

    [Fact]
    public async Task Duplicate_event_is_a_noop()
    {
        await valkey.FlushAsync();
        var store = new ValkeyVehicleViewStore(valkey.Connection);
        var change = State(9, "ACTIVE", 10);

        Assert.Equal(ApplyOutcome.Applied, await store.ApplyAsync(change));
        Assert.Equal(ApplyOutcome.NoOp, await store.ApplyAsync(change));
    }

    [Fact]
    public async Task Stale_state_is_rejected()
    {
        await valkey.FlushAsync();
        var store = new ValkeyVehicleViewStore(valkey.Connection);

        await store.ApplyAsync(State(9, "IDLE", 20));
        Assert.Equal(ApplyOutcome.NoOp, await store.ApplyAsync(State(9, "ACTIVE", 10)));

        var view = await ViewDump.ReadAsync(valkey.Connection);
        Assert.Equal("IDLE", view[F.Key(V(9))][F.State]);
    }
}
