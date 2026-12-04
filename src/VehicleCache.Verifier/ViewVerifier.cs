using System.Globalization;
using VehicleCache.Core.Valkey;
using VehicleCache.Scenario;

namespace VehicleCache.Verifier;

public sealed record Mismatch(
    string Key,
    IReadOnlyDictionary<string, string> Expected,
    IReadOnlyDictionary<string, string>? Actual);

/// <summary>
/// Compares what readers see in Valkey with the oracle. Version fields are implementation detail and excluded.
/// Expected values are formatted here, independently of the worker's own formatting code, so a
/// representation bug in the worker (timestamp precision, coordinate rounding...) is caught too.
/// </summary>
public static class ViewVerifier
{
    private static readonly HashSet<string> InternalFields = [ViewSchema.StateVersion, ViewSchema.PositionVersion];

    public static SortedDictionary<string, string> ExpectedFields(ExpectedVehicle v)
    {
        var f = new SortedDictionary<string, string>(StringComparer.Ordinal);
        if (v.Deleted)
        {
            f[ViewSchema.Deleted] = "1";
            return f;
        }
        if (v.State is not null) f[ViewSchema.State] = v.State;
        if (v.StateUpdatedAt is { } su) f[ViewSchema.StateUpdatedAt] = Iso(su);
        if (v.Lat is { } lat) f[ViewSchema.Lat] = lat.ToString("R", CultureInfo.InvariantCulture);
        if (v.Lng is { } lng) f[ViewSchema.Lng] = lng.ToString("R", CultureInfo.InvariantCulture);
        if (v.RecordedAt is { } ra) f[ViewSchema.RecordedAt] = Iso(ra);
        return f;
    }

    /// <summary>
    /// Checks only the vehicles of this scenario (ids are unique per seed), so the check is valid
    /// even on an environment that already holds earlier runs.
    /// </summary>
    public static IReadOnlyList<Mismatch> Compare(
        IReadOnlyDictionary<Guid, ExpectedVehicle> expected,
        IReadOnlyDictionary<string, SortedDictionary<string, string>> view)
    {
        var mismatches = new List<Mismatch>();
        foreach (var (id, vehicle) in expected.OrderBy(e => e.Key))
        {
            var key = ViewSchema.Key(id);
            var want = ExpectedFields(vehicle);
            var got = view.TryGetValue(key, out var fields)
                ? new SortedDictionary<string, string>(
                    fields.Where(kv => !InternalFields.Contains(kv.Key)).ToDictionary(), StringComparer.Ordinal)
                : null;

            if (got is null || !want.SequenceEqual(got))
                mismatches.Add(new Mismatch(key, want, got));
        }
        return mismatches;
    }

    private static string Iso(DateTimeOffset value) =>
        value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);
}
