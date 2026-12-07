namespace VehicleCache.Scenario;

/// <summary>One write against the source database. Each op is its own transaction, so op order = commit order.</summary>
public abstract record WriteOp;

public sealed record InsertVehicle(Guid Id, string Plate, string State, DateTimeOffset UpdatedAt) : WriteOp;

public sealed record UpdateVehicle(Guid Id, string State, DateTimeOffset UpdatedAt) : WriteOp;

public sealed record DeleteVehicle(Guid Id) : WriteOp;

public sealed record InsertPosition(Guid VehicleId, double Lat, double Lng, DateTimeOffset RecordedAt) : WriteOp;
