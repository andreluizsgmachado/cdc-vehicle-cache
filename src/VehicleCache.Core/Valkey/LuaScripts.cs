namespace VehicleCache.Core.Valkey;

/// <summary>
/// Conditional writes, executed atomically by Valkey. Each script touches a single key (cluster-safe).
/// Every field group is a last-writer-wins register keyed by a totally-ordered version, so the final
/// view is the same for any arrival order and any number of redeliveries.
/// Return value: 1 = applied, 0 = no-op (stale, duplicate or vehicle deleted).
/// </summary>
public static class LuaScripts
{
    // KEYS[1] = vehicle key; ARGV = state_ver, state, state_updated_at
    public const string ApplyState = """
        if redis.call('HGET', KEYS[1], 'deleted') == '1' then return 0 end
        local cur = redis.call('HGET', KEYS[1], 'state_ver')
        if cur and ARGV[1] <= cur then return 0 end
        redis.call('HSET', KEYS[1], 'state_ver', ARGV[1], 'state', ARGV[2], 'state_updated_at', ARGV[3])
        return 1
        """;

    // KEYS[1] = vehicle key; ARGV = pos_ver, lat, lng, recorded_at
    public const string ApplyPosition = """
        if redis.call('HGET', KEYS[1], 'deleted') == '1' then return 0 end
        local cur = redis.call('HGET', KEYS[1], 'pos_ver')
        if cur and ARGV[1] <= cur then return 0 end
        redis.call('HSET', KEYS[1], 'pos_ver', ARGV[1], 'lat', ARGV[2], 'lng', ARGV[3], 'recorded_at', ARGV[4])
        return 1
        """;

    // KEYS[1] = vehicle key. Delete is terminal: wipe every field, keep only the tombstone marker,
    // so "position then delete" and "delete then position" converge to the same hash.
    public const string ApplyDelete = """
        if redis.call('HGET', KEYS[1], 'deleted') == '1' then return 0 end
        redis.call('DEL', KEYS[1])
        redis.call('HSET', KEYS[1], 'deleted', '1')
        return 1
        """;
}
