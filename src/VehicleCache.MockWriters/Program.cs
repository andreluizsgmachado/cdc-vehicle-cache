using System.Diagnostics;
using System.Globalization;
using Npgsql;
using VehicleCache.MockWriters;
using VehicleCache.Scenario;

// Usage:
//   mock-writers plan  [scenario flags]                 -> prints the op sequence + summary, no DB access
//   mock-writers write [scenario flags] [--rate N]      -> applies the ops to PostgreSQL (N ops/s, 0 = max speed)
// Scenario flags: --seed --vehicles --positions-per-vehicle --state-updates --out-of-order-rate --duplicate-rate
// Connection: PG_CONNECTION env var.

if (args.Length == 0 || args[0] is not ("plan" or "write"))
{
    Console.Error.WriteLine("usage: mock-writers <plan|write> [--seed N] [--vehicles N] [--positions-per-vehicle N] " +
                            "[--state-updates N] [--out-of-order-rate R] [--duplicate-rate R] [--rate OPS_PER_SEC]");
    return 2;
}

var options = ScenarioOptions.FromArgs(args);
var ops = ScenarioGenerator.Generate(options);
var rate = ReadRate(args);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

if (args[0] == "plan")
{
    foreach (var op in ops) Console.WriteLine(op);
    PrintSummary(options, ops);
    return 0;
}

var connection = Environment.GetEnvironmentVariable("PG_CONNECTION")
                 ?? throw new InvalidOperationException("PG_CONNECTION is not set");
await using var db = NpgsqlDataSource.Create(connection);
await WaitForDatabaseAsync(db, cts.Token);

var vehicles = new VehicleWriter(db);
var positions = new PositionWriter(db);
var clock = Stopwatch.StartNew();

// Strictly sequential, one autocommit transaction per op: commit order (hence LSN order) == op order,
// which is exactly what the ExpectedView oracle assumes.
for (var i = 0; i < ops.Count; i++)
{
    var task = ops[i] switch
    {
        InsertVehicle op => vehicles.InsertAsync(op, cts.Token),
        UpdateVehicle op => vehicles.UpdateAsync(op, cts.Token),
        DeleteVehicle op => vehicles.DeleteAsync(op, cts.Token),
        InsertPosition op => positions.InsertAsync(op, cts.Token),
        var op => throw new InvalidOperationException($"unknown op {op}"),
    };
    await task;

    if (rate > 0)
    {
        var due = TimeSpan.FromSeconds((i + 1) / rate);
        if (due > clock.Elapsed) await Task.Delay(due - clock.Elapsed, cts.Token);
    }
}

Console.WriteLine($"wrote {ops.Count} ops in {clock.Elapsed.TotalSeconds:F1}s");
PrintSummary(options, ops);
return 0;

static double ReadRate(string[] args)
{
    var i = Array.IndexOf(args, "--rate");
    return i >= 0 && i + 1 < args.Length ? double.Parse(args[i + 1], CultureInfo.InvariantCulture) : 0;
}

static async Task WaitForDatabaseAsync(NpgsqlDataSource db, CancellationToken ct)
{
    var deadline = DateTime.UtcNow.AddSeconds(90);
    while (true)
    {
        try
        {
            await using var conn = await db.OpenConnectionAsync(ct);
            return;
        }
        catch (NpgsqlException) when (DateTime.UtcNow < deadline)
        {
            Console.WriteLine("waiting for PostgreSQL...");
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
        }
    }
}

static void PrintSummary(ScenarioOptions options, IReadOnlyList<WriteOp> ops)
{
    var expected = ExpectedView.Build(ops);
    Console.WriteLine($"""
        scenario: {options}
          ops: {ops.Count} (vehicle inserts {ops.OfType<InsertVehicle>().Count()}, updates {ops.OfType<UpdateVehicle>().Count()}, deletes {ops.OfType<DeleteVehicle>().Count()}, positions {ops.OfType<InsertPosition>().Count()})
          expected view: {expected.Count} vehicles, {expected.Values.Count(v => v.Deleted)} deleted, {expected.Values.Count(v => !v.Deleted && v.State is null)} without state (position-only)
        """);
}
