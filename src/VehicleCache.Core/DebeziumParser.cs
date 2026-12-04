using System.Text.Json;

namespace VehicleCache.Core;

/// <summary>
/// Parses Debezium PostgreSQL change events (full envelope, JSON converter with schemas.enable=false)
/// into <see cref="CdcChange"/>. Pure function of the message: no I/O, no clock.
/// </summary>
public sealed class DebeziumParser(TimeSpan maxFutureSkew)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
    };

    public CdcChange ParseVehicle(string? value)
    {
        if (value is null) return new IgnoredChange("tombstone");

        var env = Deserialize<VehicleRow>(value);
        var lsn = RequireLsn(env);

        switch (env.Op)
        {
            case "c" or "u" or "r":
                var row = env.After ?? throw new CdcFormatException($"op '{env.Op}' without 'after'");
                return new VehicleStateChanged(
                    row.Id ?? throw new CdcFormatException("vehicle.id missing"),
                    row.State ?? throw new CdcFormatException("vehicle.state missing"),
                    Timestamps.Normalize(Timestamps.Parse(row.UpdatedAt ?? throw new CdcFormatException("vehicle.updated_at missing"))),
                    Versions.State(isSnapshot: env.Op == "r", lsn));
            case "d":
                var before = env.Before ?? throw new CdcFormatException("delete without 'before'");
                return new VehicleDeleted(before.Id ?? throw new CdcFormatException("vehicle.id missing on delete"));
            default:
                return new IgnoredChange($"unsupported op '{env.Op}' on vehicles");
        }
    }

    public CdcChange ParsePosition(string? value)
    {
        if (value is null) return new IgnoredChange("tombstone");

        var env = Deserialize<PositionRow>(value);
        if (env.Op is not ("c" or "r"))
            return new IgnoredChange($"op '{env.Op}' ignored: positions are append-only");

        var lsn = RequireLsn(env);
        var row = env.After ?? throw new CdcFormatException($"op '{env.Op}' without 'after'");
        var recordedAt = Timestamps.Parse(row.RecordedAt ?? throw new CdcFormatException("position.recorded_at missing"));

        // Guard against device clocks in the future pinning the "latest" position forever.
        // Compared against the commit time carried by the event itself, so it stays deterministic on replay.
        if (env.Source?.TsMs is long commitMs &&
            recordedAt > DateTimeOffset.FromUnixTimeMilliseconds(commitMs) + maxFutureSkew)
            return new IgnoredChange("recorded_at too far ahead of commit time");

        return new PositionRecorded(
            row.VehicleId ?? throw new CdcFormatException("position.vehicle_id missing"),
            Timestamps.Coordinate(row.Lat ?? throw new CdcFormatException("position.lat missing")),
            Timestamps.Coordinate(row.Lng ?? throw new CdcFormatException("position.lng missing")),
            Timestamps.Normalize(recordedAt),
            Versions.Position(Timestamps.ToUnixMicros(recordedAt), lsn));
    }

    private static Envelope<T> Deserialize<T>(string value)
    {
        try
        {
            return JsonSerializer.Deserialize<Envelope<T>>(value, Json)
                   ?? throw new CdcFormatException("empty envelope");
        }
        catch (JsonException e)
        {
            throw new CdcFormatException($"invalid JSON envelope: {e.Message}");
        }
    }

    private static long RequireLsn<T>(Envelope<T> env) =>
        env.Source?.Lsn ?? throw new CdcFormatException("source.lsn missing");

    private sealed record Envelope<T>(T? Before, T? After, SourceInfo? Source, string? Op);

    private sealed record SourceInfo(long? Lsn, long? TsMs, string? Snapshot);

    private sealed record VehicleRow(Guid? Id, string? State, string? UpdatedAt);

    private sealed record PositionRow(long? Id, Guid? VehicleId, double? Lat, double? Lng, string? RecordedAt);
}
