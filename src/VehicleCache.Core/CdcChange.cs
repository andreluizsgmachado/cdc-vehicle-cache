namespace VehicleCache.Core;

/// <summary>A CDC event normalized into what the projection needs. Versions are pre-encoded (see <see cref="Versions"/>).</summary>
public abstract record CdcChange;

public sealed record VehicleStateChanged(Guid VehicleId, string State, string StateUpdatedAt, string Version) : CdcChange;

/// <summary>Delete is terminal: vehicle ids are never reused (documented assumption in the ADR).</summary>
public sealed record VehicleDeleted(Guid VehicleId) : CdcChange;

public sealed record PositionRecorded(Guid VehicleId, string Lat, string Lng, string RecordedAt, string Version) : CdcChange;

/// <summary>An event that is valid but has no effect on the view (tombstone, truncate, update on append-only table...).</summary>
public sealed record IgnoredChange(string Reason) : CdcChange;

public sealed class CdcFormatException(string message) : Exception(message);
