using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using StackExchange.Redis;

namespace VehicleCache.Tests;

/// <summary>Real Valkey in a container: the Lua scripts are the thing under test, so no fakes.</summary>
public sealed class ValkeyFixture : IAsyncLifetime
{
    private const int Port = 6379;

    private readonly IContainer _container = new ContainerBuilder("valkey/valkey:8.1")
        .WithPortBinding(Port, assignRandomHostPort: true)
        .WithWaitStrategy(Wait.ForUnixContainer().UntilCommandIsCompleted("valkey-cli", "ping"))
        .Build();

    public IConnectionMultiplexer Connection { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await _container.StartAsync();
        Connection = await ConnectionMultiplexer.ConnectAsync(
            $"{_container.Hostname}:{_container.GetMappedPublicPort(Port)},allowAdmin=true");
    }

    public async Task FlushAsync() =>
        await Connection.GetServer(Connection.GetEndPoints().Single()).FlushDatabaseAsync();

    public async Task DisposeAsync()
    {
        await Connection.DisposeAsync();
        await _container.DisposeAsync();
    }
}

[CollectionDefinition(nameof(ValkeyCollection))]
public sealed class ValkeyCollection : ICollectionFixture<ValkeyFixture>;
