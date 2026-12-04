using System.Globalization;

namespace VehicleCache.Scenario;

public sealed record ScenarioOptions(
    int Seed = 42,
    int Vehicles = 24,
    int PositionsPerVehicle = 30,
    int StateUpdatesPerVehicle = 6,
    double OutOfOrderRate = 0.15,
    double DuplicateRate = 0.10)
{
    public void Validate()
    {
        // Every vehicle kind (see ScenarioGenerator.KindOf) needs at least one vehicle.
        if (Vehicles < 4) throw new ArgumentException("--vehicles must be >= 4 to cover every edge case");
        if (PositionsPerVehicle < 4) throw new ArgumentException("--positions-per-vehicle must be >= 4");
        if (StateUpdatesPerVehicle < 1) throw new ArgumentException("--state-updates must be >= 1");
        if (OutOfOrderRate is < 0 or > 1) throw new ArgumentException("--out-of-order-rate must be in [0,1]");
        if (DuplicateRate is < 0 or > 1) throw new ArgumentException("--duplicate-rate must be in [0,1]");
    }

    /// <summary>Parses --seed, --vehicles, --positions-per-vehicle, --state-updates, --out-of-order-rate, --duplicate-rate.
    /// Unknown flags are left for the caller.</summary>
    public static ScenarioOptions FromArgs(IReadOnlyList<string> args)
    {
        var o = new ScenarioOptions();
        for (var i = 0; i < args.Count - 1; i++)
        {
            var v = args[i + 1];
            o = args[i] switch
            {
                "--seed" => o with { Seed = int.Parse(v, CultureInfo.InvariantCulture) },
                "--vehicles" => o with { Vehicles = int.Parse(v, CultureInfo.InvariantCulture) },
                "--positions-per-vehicle" => o with { PositionsPerVehicle = int.Parse(v, CultureInfo.InvariantCulture) },
                "--state-updates" => o with { StateUpdatesPerVehicle = int.Parse(v, CultureInfo.InvariantCulture) },
                "--out-of-order-rate" => o with { OutOfOrderRate = double.Parse(v, CultureInfo.InvariantCulture) },
                "--duplicate-rate" => o with { DuplicateRate = double.Parse(v, CultureInfo.InvariantCulture) },
                _ => o,
            };
        }
        o.Validate();
        return o;
    }
}
