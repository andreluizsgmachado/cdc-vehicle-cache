using StackExchange.Redis;

namespace VehicleCache.Core.Valkey;

public sealed class ValkeyVehicleViewStore(IConnectionMultiplexer valkey, int database = -1) : IVehicleViewStore
{
    public async Task<ApplyOutcome> ApplyAsync(CdcChange change)
    {
        var db = valkey.GetDatabase(database);

        RedisResult result;
        switch (change)
        {
            case VehicleStateChanged s:
                result = await db.ScriptEvaluateAsync(LuaScripts.ApplyState,
                    new RedisKey[] { ViewSchema.Key(s.VehicleId) },
                    new RedisValue[] { s.Version, s.State, s.StateUpdatedAt });
                break;
            case PositionRecorded p:
                result = await db.ScriptEvaluateAsync(LuaScripts.ApplyPosition,
                    new RedisKey[] { ViewSchema.Key(p.VehicleId) },
                    new RedisValue[] { p.Version, p.Lat, p.Lng, p.RecordedAt });
                break;
            case VehicleDeleted d:
                result = await db.ScriptEvaluateAsync(LuaScripts.ApplyDelete,
                    new RedisKey[] { ViewSchema.Key(d.VehicleId) },
                    Array.Empty<RedisValue>());
                break;
            case IgnoredChange:
                return ApplyOutcome.Ignored;
            default:
                throw new ArgumentOutOfRangeException(nameof(change), change.GetType().Name, "unknown change type");
        }

        return (int)result == 1 ? ApplyOutcome.Applied : ApplyOutcome.NoOp;
    }
}
