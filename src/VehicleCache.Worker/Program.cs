using Microsoft.Extensions.Options;
using StackExchange.Redis;
using VehicleCache.Core;
using VehicleCache.Core.Valkey;
using VehicleCache.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<WorkerOptions>(builder.Configuration.GetSection(WorkerOptions.Section));

builder.Services.AddSingleton<IConnectionMultiplexer>(sp =>
{
    var o = sp.GetRequiredService<IOptions<WorkerOptions>>().Value;
    var config = ConfigurationOptions.Parse(o.ValkeyConnection);
    config.AbortOnConnectFail = false; // keep retrying if Valkey is not ready yet
    return ConnectionMultiplexer.Connect(config);
});
builder.Services.AddSingleton<IVehicleViewStore>(sp =>
    new ValkeyVehicleViewStore(sp.GetRequiredService<IConnectionMultiplexer>()));
builder.Services.AddSingleton(sp =>
    new DebeziumParser(TimeSpan.FromSeconds(sp.GetRequiredService<IOptions<WorkerOptions>>().Value.MaxFutureSkewSeconds)));
builder.Services.AddSingleton<IDeadLetterSink, KafkaDeadLetterSink>();
builder.Services.AddSingleton<CdcMessageHandler>();
builder.Services.AddHostedService<CdcProjectionWorker>();

builder.Build().Run();
