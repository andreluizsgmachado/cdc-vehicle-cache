using System.Globalization;

namespace VehicleCache.Core;

/// <summary>
/// Encodes the ordering keys of the view as fixed-width, zero-padded strings.
/// Valkey Lua compares them lexicographically, which avoids the precision loss of
/// Lua numbers (doubles) on 64-bit LSNs and microsecond timestamps.
/// </summary>
public static class Versions
{
    /// <summary>
    /// State version = (phase, lsn). Snapshot reads (op=r) get phase 0, streaming changes phase 1,
    /// so any streaming change beats any snapshot read, even when its change LSN is lower than the
    /// snapshot's consistent point (a transaction that wrote before the snapshot and committed after it).
    /// Within streaming, row locks guarantee per-row LSNs follow commit order.
    /// </summary>
    public static string State(bool isSnapshot, long lsn)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(lsn);
        return string.Create(CultureInfo.InvariantCulture, $"{(isSnapshot ? 0 : 1)}:{lsn:D20}");
    }

    /// <summary>
    /// Position version = (recordedAt in µs since epoch, lsn). recordedAt defines "latest";
    /// the LSN is a total-order tiebreaker so equal timestamps resolve identically in any arrival order.
    /// </summary>
    public static string Position(long recordedAtMicros, long lsn)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(recordedAtMicros);
        ArgumentOutOfRangeException.ThrowIfNegative(lsn);
        return string.Create(CultureInfo.InvariantCulture, $"{recordedAtMicros:D20}:{lsn:D20}");
    }
}
