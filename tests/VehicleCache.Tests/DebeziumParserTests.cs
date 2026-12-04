using VehicleCache.Core;

namespace VehicleCache.Tests;

public class DebeziumParserTests
{
    private const string VehicleId = "7f1c2a9e-0000-4000-8000-000000000001";
    private readonly DebeziumParser _parser = new(TimeSpan.FromMinutes(5));

    private static string VehicleEnvelope(string op, long lsn, string state = "ACTIVE")
    {
        var keyOnly = "{\"id\":\"" + VehicleId + "\",\"state\":null,\"updated_at\":null}";
        var full = "{\"id\":\"" + VehicleId + "\",\"state\":\"" + state + "\",\"updated_at\":\"2026-12-03T10:00:00.123456Z\"}";
        var before = op == "d" ? keyOnly : "null";
        var after = op == "d" ? "null" : full;
        var snapshot = op == "r" ? "true" : "false";

        return $$"""
            {
              "before": {{before}},
              "after": {{after}},
              "source": { "lsn": {{lsn}}, "ts_ms": 1796292000000, "snapshot": "{{snapshot}}" },
              "op": "{{op}}",
              "ts_ms": 1796292000100
            }
            """;
    }

    private static string PositionEnvelope(string op, long lsn, string recordedAt, long commitTsMs) => $$"""
        {
          "before": null,
          "after": { "id": 42, "vehicle_id": "{{VehicleId}}", "lat": -23.5505, "lng": -46.6333, "recorded_at": "{{recordedAt}}" },
          "source": { "lsn": {{lsn}}, "ts_ms": {{commitTsMs}}, "snapshot": "false" },
          "op": "{{op}}"
        }
        """;

    [Theory]
    [InlineData("c", false)]
    [InlineData("u", false)]
    [InlineData("r", true)]
    public void Vehicle_upserts_carry_phase_and_lsn(string op, bool isSnapshot)
    {
        var change = Assert.IsType<VehicleStateChanged>(_parser.ParseVehicle(VehicleEnvelope(op, 123)));

        Assert.Equal(Guid.Parse(VehicleId), change.VehicleId);
        Assert.Equal("ACTIVE", change.State);
        Assert.Equal("2026-12-03T10:00:00.123456Z", change.StateUpdatedAt);
        Assert.Equal(Versions.State(isSnapshot, 123), change.Version);
    }

    [Fact]
    public void Vehicle_delete_uses_before_image()
    {
        var change = Assert.IsType<VehicleDeleted>(_parser.ParseVehicle(VehicleEnvelope("d", 200)));
        Assert.Equal(Guid.Parse(VehicleId), change.VehicleId);
    }

    [Fact]
    public void Tombstones_are_ignored()
    {
        Assert.IsType<IgnoredChange>(_parser.ParseVehicle(null));
        Assert.IsType<IgnoredChange>(_parser.ParsePosition(null));
    }

    [Fact]
    public void Position_insert_is_parsed_with_time_then_lsn_version()
    {
        var commit = DateTimeOffset.Parse("2026-12-03T10:00:01Z");
        var change = Assert.IsType<PositionRecorded>(
            _parser.ParsePosition(PositionEnvelope("c", 77, "2026-12-03T10:00:00.5Z", commit.ToUnixTimeMilliseconds())));

        Assert.Equal("-23.5505", change.Lat);
        Assert.Equal("-46.6333", change.Lng);
        Assert.Equal("2026-12-03T10:00:00.500000Z", change.RecordedAt);
        var micros = Timestamps.ToUnixMicros(DateTimeOffset.Parse("2026-12-03T10:00:00.5Z"));
        Assert.Equal(Versions.Position(micros, 77), change.Version);
    }

    [Fact]
    public void Position_far_in_the_future_relative_to_commit_is_ignored()
    {
        var commit = DateTimeOffset.Parse("2026-12-03T10:00:00Z");
        var change = _parser.ParsePosition(PositionEnvelope("c", 1, "2026-12-03T11:00:00Z", commit.ToUnixTimeMilliseconds()));

        Assert.IsType<IgnoredChange>(change);
    }

    [Theory]
    [InlineData("u")]
    [InlineData("d")]
    public void Positions_are_append_only(string op)
    {
        var change = _parser.ParsePosition(PositionEnvelope(op, 1, "2026-12-03T10:00:00Z", 1796292000000));
        Assert.IsType<IgnoredChange>(change);
    }

    [Fact]
    public void Malformed_json_raises_format_exception()
    {
        Assert.Throws<CdcFormatException>(() => _parser.ParseVehicle("{not json"));
    }
}
