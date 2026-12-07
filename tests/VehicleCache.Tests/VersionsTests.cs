using VehicleCache.Core;

namespace VehicleCache.Tests;

public class VersionsTests
{
    [Fact]
    public void Streaming_change_beats_snapshot_even_with_lower_lsn()
    {
        var snapshot = Versions.State(isSnapshot: true, lsn: 500);
        var streaming = Versions.State(isSnapshot: false, lsn: 450);

        Assert.True(string.CompareOrdinal(streaming, snapshot) > 0);
    }

    [Fact]
    public void Padding_makes_lexicographic_order_match_numeric_order()
    {
        Assert.True(string.CompareOrdinal(Versions.State(false, 10), Versions.State(false, 9)) > 0);
        Assert.True(string.CompareOrdinal(Versions.State(false, long.MaxValue), Versions.State(false, 1)) > 0);
    }

    [Fact]
    public void Position_orders_by_recorded_at_first_then_lsn()
    {
        var newerTimeOlderLsn = Versions.Position(recordedAtMicros: 2_000, lsn: 1);
        var olderTimeNewerLsn = Versions.Position(recordedAtMicros: 1_000, lsn: 99);
        var sameTimeHigherLsn = Versions.Position(recordedAtMicros: 2_000, lsn: 2);

        Assert.True(string.CompareOrdinal(newerTimeOlderLsn, olderTimeNewerLsn) > 0);
        Assert.True(string.CompareOrdinal(sameTimeHigherLsn, newerTimeOlderLsn) > 0);
    }

    [Fact]
    public void Negative_inputs_are_rejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Versions.State(false, -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => Versions.Position(-1, 1));
    }
}
