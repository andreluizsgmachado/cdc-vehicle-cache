namespace VehicleCache.Core.Valkey;

/// <summary>Valkey key/field layout of the vehicle view: one hash per vehicle.</summary>
public static class ViewSchema
{
    public const string KeyPattern = "vehicle:*";

    public static string Key(Guid vehicleId) => $"vehicle:{vehicleId:D}";

    public const string State = "state";
    public const string StateUpdatedAt = "state_updated_at";
    public const string StateVersion = "state_ver";
    public const string Lat = "lat";
    public const string Lng = "lng";
    public const string RecordedAt = "recorded_at";
    public const string PositionVersion = "pos_ver";
    public const string Deleted = "deleted";
}
