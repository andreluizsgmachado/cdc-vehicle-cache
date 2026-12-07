using System.Globalization;

namespace VehicleCache.Core;

/// <summary>
/// Debezium (JSON converter, default time.precision.mode) emits PostgreSQL timestamptz
/// as an ISO-8601 string (io.debezium.time.ZonedTimestamp). Everything stored in the view is
/// derived from event data only — never from the worker's clock — so replay is deterministic.
/// </summary>
public static class Timestamps
{
    private const string CanonicalFormat = "yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'";

    public static DateTimeOffset Parse(string iso) =>
        DateTimeOffset.Parse(iso, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    public static long ToUnixMicros(DateTimeOffset value) =>
        (value.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / TimeSpan.TicksPerMicrosecond;

    /// <summary>Canonical UTC representation with microsecond precision.</summary>
    public static string Normalize(DateTimeOffset value) =>
        value.ToUniversalTime().ToString(CanonicalFormat, CultureInfo.InvariantCulture);

    public static string Coordinate(double value) => value.ToString("R", CultureInfo.InvariantCulture);
}
