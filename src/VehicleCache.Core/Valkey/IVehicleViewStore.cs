namespace VehicleCache.Core.Valkey;

public enum ApplyOutcome
{
    Applied,
    /// <summary>Stale, duplicate, or the vehicle is already deleted.</summary>
    NoOp,
    Ignored,
}

public interface IVehicleViewStore
{
    Task<ApplyOutcome> ApplyAsync(CdcChange change);
}
