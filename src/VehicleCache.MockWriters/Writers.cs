using Npgsql;
using VehicleCache.Scenario;

namespace VehicleCache.MockWriters;

/// <summary>Writes vehicle rows (insert / state update / delete). PostgreSQL only — never Kafka or Valkey.</summary>
public sealed class VehicleWriter(NpgsqlDataSource db)
{
    public async Task InsertAsync(InsertVehicle op, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "INSERT INTO vehicles (id, plate, state, updated_at) VALUES ($1, $2, $3, $4)");
        cmd.Parameters.AddWithValue(op.Id);
        cmd.Parameters.AddWithValue(op.Plate);
        cmd.Parameters.AddWithValue(op.State);
        cmd.Parameters.AddWithValue(op.UpdatedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task UpdateAsync(UpdateVehicle op, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("UPDATE vehicles SET state = $2, updated_at = $3 WHERE id = $1");
        cmd.Parameters.AddWithValue(op.Id);
        cmd.Parameters.AddWithValue(op.State);
        cmd.Parameters.AddWithValue(op.UpdatedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task DeleteAsync(DeleteVehicle op, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("DELETE FROM vehicles WHERE id = $1");
        cmd.Parameters.AddWithValue(op.Id);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>Appends position rows. Insert-only, as in production.</summary>
public sealed class PositionWriter(NpgsqlDataSource db)
{
    public async Task InsertAsync(InsertPosition op, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "INSERT INTO positions (vehicle_id, lat, lng, recorded_at) VALUES ($1, $2, $3, $4)");
        cmd.Parameters.AddWithValue(op.VehicleId);
        cmd.Parameters.AddWithValue(op.Lat);
        cmd.Parameters.AddWithValue(op.Lng);
        cmd.Parameters.AddWithValue(op.RecordedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
