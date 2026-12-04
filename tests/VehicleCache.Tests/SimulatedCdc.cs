using VehicleCache.Core;
using VehicleCache.Scenario;

namespace VehicleCache.Tests;

/// <summary>
/// In-memory stand-in for Debezium: turns committed write ops into CDC changes.
/// The op index plays the role of the LSN (ops are committed sequentially, one transaction each).
/// </summary>
public static class SimulatedCdc
{
    public static List<CdcChange> FromOps(IReadOnlyList<WriteOp> ops)
    {
        var changes = new List<CdcChange>(ops.Count);
        for (var i = 0; i < ops.Count; i++)
        {
            long lsn = 1_000 + i;
            changes.Add(ops[i] switch
            {
                InsertVehicle v => new VehicleStateChanged(v.Id, v.State, Timestamps.Normalize(v.UpdatedAt), Versions.State(false, lsn)),
                UpdateVehicle v => new VehicleStateChanged(v.Id, v.State, Timestamps.Normalize(v.UpdatedAt), Versions.State(false, lsn)),
                DeleteVehicle d => new VehicleDeleted(d.Id),
                InsertPosition p => new PositionRecorded(p.VehicleId,
                    Timestamps.Coordinate(p.Lat), Timestamps.Coordinate(p.Lng), Timestamps.Normalize(p.RecordedAt),
                    Versions.Position(Timestamps.ToUnixMicros(p.RecordedAt), lsn)),
                _ => throw new InvalidOperationException(),
            });
        }
        return changes;
    }
}
