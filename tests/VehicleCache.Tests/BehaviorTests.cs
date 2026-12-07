using VehicleCache.Core;
using VehicleCache.Core.Valkey;
using F = VehicleCache.Core.Valkey.ViewSchema;

namespace VehicleCache.Tests;

/// <summary>
/// One test per behavior in docs/test-behaviors.md (B1–B8), written as Given/When/Then against real Valkey.
/// B7 and B8 are also exercised end to end by `just e2e` (real Kafka, SIGKILLed worker, offset reset).
/// </summary>
[Collection(nameof(ValkeyCollection))]
public class BehaviorTests(ValkeyFixture valkey)
{
    private static readonly Guid Id = Guid.Parse("00000000-0000-4000-8000-0000000000b1");
    private static string T(string hhmmss) => $"2026-01-01T{hhmmss}.000000Z";

    private static VehicleStateChanged State(string state, long lsn, bool snapshot = false, string at = "10:00:00") =>
        new(Id, state, T(at), Versions.State(snapshot, lsn));

    private static PositionRecorded Pos(double lat, string at, long lsn) =>
        new(Id, Timestamps.Coordinate(lat), Timestamps.Coordinate(lat), T(at),
            Versions.Position(Timestamps.ToUnixMicros(Timestamps.Parse(T(at))), lsn));

    private async Task<ValkeyVehicleViewStore> EmptyCacheAsync()
    {
        await valkey.FlushAsync();
        return new ValkeyVehicleViewStore(valkey.Connection);
    }

    private async Task<SortedDictionary<string, string>?> ReadAsync()
    {
        var view = await ViewDump.ReadAsync(valkey.Connection);
        return view.GetValueOrDefault(F.Key(Id));
    }

    private async Task ApplyAllAsync(ValkeyVehicleViewStore store, IEnumerable<CdcChange> changes)
    {
        foreach (var c in changes) await store.ApplyAsync(c);
    }

    [Fact]
    public async Task B1_vehicle_state_update_is_reflected()
    {
        // Given a vehicle cached as ACTIVE
        var store = await EmptyCacheAsync();
        await store.ApplyAsync(State("ACTIVE", 100));
        // When an update to MAINTENANCE arrives
        var outcome = await store.ApplyAsync(State("MAINTENANCE", 200, at: "10:05:00"));
        // Then the cache shows MAINTENANCE with its timestamp
        var v = await ReadAsync();
        Assert.Equal(ApplyOutcome.Applied, outcome);
        Assert.Equal("MAINTENANCE", v![F.State]);
        Assert.Equal(T("10:05:00"), v[F.StateUpdatedAt]);
    }

    [Fact]
    public async Task B2_new_position_is_reflected()
    {
        // Given a vehicle with a position recorded at 10:00:00
        var store = await EmptyCacheAsync();
        await store.ApplyAsync(Pos(1, "10:00:00", 100));
        // When a position recorded at 10:00:05 arrives
        await store.ApplyAsync(Pos(2, "10:00:05", 110));
        // Then the cache shows the new position
        var v = await ReadAsync();
        Assert.Equal(("2", T("10:00:05")), (v![F.Lat], v[F.RecordedAt]));
    }

    [Fact]
    public async Task B3_stale_position_and_stale_state_are_ignored()
    {
        // Given the cache holds state IDLE (lsn 300) and a position recorded at 10:00:05
        var store = await EmptyCacheAsync();
        await store.ApplyAsync(State("IDLE", 300));
        await store.ApplyAsync(Pos(5, "10:00:05", 120));
        // When an older state (lsn 200) and a position recorded earlier (but inserted later, lsn 130) arrive
        var staleState = await store.ApplyAsync(State("ACTIVE", 200));
        var stalePos = await store.ApplyAsync(Pos(3, "10:00:03", 130));
        // Then both are no-ops and the cache is unchanged
        var v = await ReadAsync();
        Assert.Equal((ApplyOutcome.NoOp, ApplyOutcome.NoOp), (staleState, stalePos));
        Assert.Equal(("IDLE", "5"), (v![F.State], v[F.Lat]));
    }

    [Fact]
    public async Task B4_duplicate_cdc_event_is_a_noop()
    {
        // Given a state and a position already applied
        var store = await EmptyCacheAsync();
        var state = State("ACTIVE", 100);
        var pos = Pos(1, "10:00:00", 110);
        await ApplyAllAsync(store, [state, pos]);
        var before = await ReadAsync();
        // When the very same events are re-delivered
        var outcomes = new[] { await store.ApplyAsync(state), await store.ApplyAsync(pos) };
        // Then nothing is written and the hash is byte-identical
        Assert.All(outcomes, o => Assert.Equal(ApplyOutcome.NoOp, o));
        Assert.Equal(before, await ReadAsync());
    }

    [Fact]
    public async Task B5_delete_flags_the_vehicle_and_late_events_do_not_resurrect_it()
    {
        // Given a cached vehicle with state and position
        var store = await EmptyCacheAsync();
        await ApplyAllAsync(store, [State("ACTIVE", 100), Pos(1, "10:00:00", 110)]);
        // When it is deleted, and then a late position and a late state arrive
        await store.ApplyAsync(new VehicleDeleted(Id));
        await ApplyAllAsync(store, [Pos(9, "11:00:00", 90), State("IDLE", 95)]);
        // Then only the tombstone remains
        Assert.Equal(new SortedDictionary<string, string> { [F.Deleted] = "1" }, await ReadAsync());
    }

    [Fact]
    public async Task B6_position_before_vehicle_exists_is_kept_and_state_fills_in_later()
    {
        // Given the vehicle is unknown to the cache
        var store = await EmptyCacheAsync();
        // When its position arrives first
        await store.ApplyAsync(Pos(1, "10:00:00", 150));
        var positionOnly = await ReadAsync();
        // Then the position is cached without a state…
        Assert.Equal("1", positionOnly![F.Lat]);
        Assert.False(positionOnly.ContainsKey(F.State));
        // …and when the vehicle event arrives, both are present
        await store.ApplyAsync(State("ACTIVE", 140));
        var v = await ReadAsync();
        Assert.Equal(("ACTIVE", "1"), (v![F.State], v[F.Lat]));
    }

    [Fact]
    public async Task B7_restart_mid_stream_loses_nothing()
    {
        // Given a stream of 6 events, of which the worker applied 4 but committed offsets only for the first 2
        var stream = new CdcChange[]
        {
            State("REGISTERED", 100, snapshot: true), Pos(1, "10:00:00", 110), State("ACTIVE", 120),
            Pos(2, "10:00:05", 130), State("IDLE", 140, at: "10:06:00"), Pos(3, "10:00:10", 150),
        };
        var store = await EmptyCacheAsync();
        await ApplyAllAsync(store, stream.Take(4));
        // When the worker crashes and resumes from the last committed offset (events 3..6 re-delivered)
        await ApplyAllAsync(store, stream.Skip(2));
        var afterRestart = await ReadAsync();
        // Then the cache equals a crash-free run
        var clean = await EmptyCacheAsync();
        await ApplyAllAsync(clean, stream);
        Assert.Equal(await ReadAsync(), afterRestart);
        Assert.Equal(("IDLE", "3"), (afterRestart![F.State], afterRestart[F.Lat]));
    }

    [Fact]
    public async Task B8_full_replay_rebuilds_the_identical_cache()
    {
        // Given a cache built from a stream with disorder and duplicates
        var stream = new CdcChange[]
        {
            Pos(2, "10:00:05", 130), State("ACTIVE", 120), Pos(1, "10:00:00", 110),
            State("ACTIVE", 120), State("REGISTERED", 100, snapshot: true), Pos(2, "10:00:05", 130),
        };
        var store = await EmptyCacheAsync();
        await ApplyAllAsync(store, stream);
        var original = ViewDump.ToCanonicalJson(await ViewDump.ReadAsync(valkey.Connection));
        // When the cache is flushed and the whole stream is replayed from the beginning
        await valkey.FlushAsync();
        await ApplyAllAsync(store, stream);
        // Then the canonical dump (versions included) is byte-identical
        Assert.Equal(original, ViewDump.ToCanonicalJson(await ViewDump.ReadAsync(valkey.Connection)));
    }
}
