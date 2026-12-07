using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Npgsql;
using VehicleCache.MockWriters;
using VehicleCache.Scenario;

namespace VehicleCache.Tests;

/// <summary>
/// Runs the real writers against PostgreSQL with the real schema and checks the resulting rows
/// match the oracle. This validates the SQL and the uuid/timestamptz/double mappings.
/// </summary>
public sealed class MockWritersPostgresTests : IAsyncLifetime
{
    private const int Port = 5432;

    private readonly IContainer _postgres = new ContainerBuilder("postgres:17")
        .WithEnvironment("POSTGRES_USER", "fleet")
        .WithEnvironment("POSTGRES_PASSWORD", "fleet")
        .WithEnvironment("POSTGRES_DB", "fleet")
        .WithPortBinding(Port, assignRandomHostPort: true)
        // -h 127.0.0.1: during the image's init phase the server listens on the unix socket only,
        // so this only succeeds once the final server accepts TCP connections.
        .WithWaitStrategy(Wait.ForUnixContainer().UntilCommandIsCompleted("pg_isready", "-h", "127.0.0.1", "-U", "fleet", "-d", "fleet"))
        .Build();

    private NpgsqlDataSource _db = null!;

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        _db = NpgsqlDataSource.Create(
            $"Host={_postgres.Hostname};Port={_postgres.GetMappedPublicPort(Port)};Username=fleet;Password=fleet;Database=fleet");

        var schema = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "schema.sql"));
        await using var cmd = _db.CreateCommand(schema);
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task DisposeAsync()
    {
        await _db.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    [Fact]
    public async Task Writers_leave_the_database_consistent_with_the_oracle()
    {
        var ops = ScenarioGenerator.Generate(new ScenarioOptions(Seed: 7, Vehicles: 8, PositionsPerVehicle: 10));
        var vehicles = new VehicleWriter(_db);
        var positions = new PositionWriter(_db);

        foreach (var op in ops)
        {
            await (op switch
            {
                InsertVehicle v => vehicles.InsertAsync(v, default),
                UpdateVehicle v => vehicles.UpdateAsync(v, default),
                DeleteVehicle v => vehicles.DeleteAsync(v, default),
                InsertPosition p => positions.InsertAsync(p, default),
                _ => throw new InvalidOperationException(),
            });
        }

        var expected = ExpectedView.Build(ops);

        // Live vehicle rows == oracle's non-deleted vehicles that have a state, with the same state and updated_at.
        var rows = new Dictionary<Guid, (string State, DateTimeOffset UpdatedAt)>();
        await using (var cmd = _db.CreateCommand("SELECT id, state, updated_at FROM vehicles"))
        await using (var reader = await cmd.ExecuteReaderAsync())
            while (await reader.ReadAsync())
                rows[reader.GetGuid(0)] = (reader.GetString(1), reader.GetFieldValue<DateTimeOffset>(2));

        var expectedLive = expected.Where(e => !e.Value.Deleted && e.Value.State is not null).ToDictionary();
        Assert.Equal(expectedLive.Keys.Order(), rows.Keys.Order());
        foreach (var (id, e) in expectedLive)
        {
            Assert.Equal(e.State, rows[id].State);
            Assert.Equal(e.StateUpdatedAt, rows[id].UpdatedAt);
        }

        // Every position insert (duplicates included) became a row.
        await using var count = _db.CreateCommand("SELECT count(*) FROM positions");
        Assert.Equal((long)ops.OfType<InsertPosition>().Count(), (long)(await count.ExecuteScalarAsync())!);
    }
}
