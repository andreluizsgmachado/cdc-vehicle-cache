using System.Diagnostics;
using System.Globalization;
using StackExchange.Redis;
using VehicleCache.Core.Valkey;
using VehicleCache.Scenario;
using VehicleCache.Verifier;

// Usage (stdout carries data only; progress goes to stderr):
//   verifier verify [scenario flags] [--timeout SECONDS]
//       Polls until the view matches the oracle for this scenario's vehicles. Because every field converges
//       monotonically to its final (max-version) value, a full match is stable: no later event can undo it.
//   verifier dump
//       Writes the canonical view (all vehicle:* keys, versions included) to stdout; sha256 to stderr.
//   verifier replay-check --reference FILE|- [--timeout SECONDS]
//       After a replay from offset 0, polls until the canonical view is byte-identical to the reference dump.
// Connection: VALKEY_CONNECTION env var (default localhost:6379).

if (args.Length == 0 || args[0] is not ("verify" or "dump" or "replay-check"))
{
    Console.Error.WriteLine("usage: verifier <verify|dump|replay-check> [--seed N ...] [--timeout S] [--reference FILE|-]");
    return 2;
}

var connection = Environment.GetEnvironmentVariable("VALKEY_CONNECTION") ?? "localhost:6379";
var config = ConfigurationOptions.Parse(connection);
config.AbortOnConnectFail = false;
await using var valkey = await ConnectionMultiplexer.ConnectAsync(config);
var timeout = TimeSpan.FromSeconds(double.Parse(Flag(args, "--timeout") ?? "180", CultureInfo.InvariantCulture));

switch (args[0])
{
    case "verify":
    {
        var options = ScenarioOptions.FromArgs(args);
        var expected = ExpectedView.Build(ScenarioGenerator.Generate(options));
        Log($"verifying {expected.Count} vehicles of seed {options.Seed} (timeout {timeout.TotalSeconds}s)");

        var mismatches = await PollAsync(timeout, async () =>
        {
            var m = ViewVerifier.Compare(expected, await ViewDump.ReadAsync(valkey));
            Log($"  {expected.Count - m.Count}/{expected.Count} vehicles match");
            return (m.Count == 0, m);
        });

        if (mismatches.Count == 0)
        {
            Log("OK: view matches the oracle");
            return 0;
        }
        Log($"FAIL: {mismatches.Count} vehicles differ (showing up to 10)");
        foreach (var m in mismatches.Take(10))
            Log($"  {m.Key}\n    expected: {Format(m.Expected)}\n    actual:   {(m.Actual is null ? "<missing>" : Format(m.Actual))}");
        return 1;
    }

    case "dump":
    {
        var json = ViewDump.ToCanonicalJson(await ViewDump.ReadAsync(valkey));
        Console.Out.Write(json);
        Log($"sha256 {ViewDump.Sha256(json)}");
        return 0;
    }

    default: // replay-check
    {
        var reference = Flag(args, "--reference") ?? throw new ArgumentException("--reference is required");
        var expectedJson = reference == "-" ? await Console.In.ReadToEndAsync() : await File.ReadAllTextAsync(reference);
        var expectedSha = ViewDump.Sha256(expectedJson);
        Log($"replay-check: waiting for view sha256 {expectedSha} (timeout {timeout.TotalSeconds}s)");

        var lastSha = await PollAsync(timeout, async () =>
        {
            var sha = ViewDump.Sha256(ViewDump.ToCanonicalJson(await ViewDump.ReadAsync(valkey)));
            Log($"  current sha256 {sha}");
            return (sha == expectedSha, sha);
        });

        if (lastSha == expectedSha)
        {
            Log("OK: replay rebuilt an identical cache");
            return 0;
        }
        Log("FAIL: cache after replay differs from the reference");
        return 1;
    }
}

static async Task<T> PollAsync<T>(TimeSpan timeout, Func<Task<(bool Done, T Value)>> probe)
{
    var clock = Stopwatch.StartNew();
    while (true)
    {
        var (done, value) = await probe();
        if (done || clock.Elapsed >= timeout) return value;
        await Task.Delay(TimeSpan.FromSeconds(2));
    }
}

static string? Flag(string[] args, string name)
{
    var i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
}

static string Format(IReadOnlyDictionary<string, string> fields) =>
    "{" + string.Join(", ", fields.Select(kv => $"{kv.Key}={kv.Value}")) + "}";

static void Log(string message) => Console.Error.WriteLine(message);
