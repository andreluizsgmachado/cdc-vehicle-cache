using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using StackExchange.Redis;

namespace VehicleCache.Core.Valkey;

/// <summary>
/// Reads the whole view in a canonical (ordinally sorted) form. Used by tests and by the
/// e2e replay check: two caches are "identical" iff their canonical dumps are byte-equal.
/// </summary>
public static class ViewDump
{
    public static async Task<SortedDictionary<string, SortedDictionary<string, string>>> ReadAsync(
        IConnectionMultiplexer valkey, int database = -1)
    {
        var db = valkey.GetDatabase(database);
        var server = valkey.GetServer(valkey.GetEndPoints().Single());
        var view = new SortedDictionary<string, SortedDictionary<string, string>>(StringComparer.Ordinal);

        await foreach (var key in server.KeysAsync(db.Database, ViewSchema.KeyPattern))
        {
            var fields = new SortedDictionary<string, string>(StringComparer.Ordinal);
            foreach (var entry in await db.HashGetAllAsync(key))
                fields[entry.Name.ToString()] = entry.Value.ToString();
            view[key.ToString()] = fields;
        }

        return view;
    }

    public static string ToCanonicalJson(SortedDictionary<string, SortedDictionary<string, string>> view) =>
        JsonSerializer.Serialize(view);

    public static string Sha256(string canonicalJson) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonicalJson)));
}
