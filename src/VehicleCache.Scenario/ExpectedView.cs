namespace VehicleCache.Scenario;

/// <summary>What a reader must see for one vehicle (version fields are an implementation detail and excluded).</summary>
public sealed record ExpectedVehicle(
    bool Deleted,
    string? State,
    DateTimeOffset? StateUpdatedAt,
    double? Lat,
    double? Lng,
    DateTimeOffset? RecordedAt);

/// <summary>
/// Independent oracle: replays the ops in commit order with the business rules stated in the ADR,
/// written separately from the worker's Lua so a shared bug can't hide.
///   * state  = last committed insert/update (commit order, NOT updated_at)
///   * position = max recorded_at; ties broken by commit order
///   * delete is terminal: wipes everything, later ops on that vehicle are ignored
/// </summary>
public static class ExpectedView
{
    public static IReadOnlyDictionary<Guid, ExpectedVehicle> Build(IEnumerable<WriteOp> ops)
    {
        var view = new Dictionary<Guid, ExpectedVehicle>();
        ExpectedVehicle Get(Guid id) => view.GetValueOrDefault(id) ?? new ExpectedVehicle(false, null, null, null, null, null);

        foreach (var op in ops)
        {
            switch (op)
            {
                case InsertVehicle v when !Get(v.Id).Deleted:
                    view[v.Id] = Get(v.Id) with { State = v.State, StateUpdatedAt = v.UpdatedAt };
                    break;
                case UpdateVehicle v when !Get(v.Id).Deleted:
                    view[v.Id] = Get(v.Id) with { State = v.State, StateUpdatedAt = v.UpdatedAt };
                    break;
                case DeleteVehicle d:
                    view[d.Id] = new ExpectedVehicle(true, null, null, null, null, null);
                    break;
                case InsertPosition p when !Get(p.VehicleId).Deleted:
                    var cur = Get(p.VehicleId);
                    // >= : on equal recorded_at the later commit wins.
                    if (cur.RecordedAt is null || p.RecordedAt >= cur.RecordedAt)
                        view[p.VehicleId] = cur with { Lat = p.Lat, Lng = p.Lng, RecordedAt = p.RecordedAt };
                    break;
            }
        }
        return view;
    }
}
