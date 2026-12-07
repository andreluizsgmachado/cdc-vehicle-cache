namespace VehicleCache.Scenario;

/// <summary>Which hard case a vehicle exercises. Assigned by index so every scenario covers all of them.</summary>
public enum VehicleKind
{
    Normal,
    /// <summary>First positions are written before the vehicle row exists.</summary>
    PositionsBeforeVehicle,
    /// <summary>Positions only; the vehicle row is never written.</summary>
    NeverRegistered,
    /// <summary>Deleted at the end of its lifecycle, then receives late positions.</summary>
    Deleted,
}

/// <summary>
/// Deterministic scenario: same options (incl. seed) ⇒ same ops, same ids, same values.
/// Out-of-order and duplicates are injected at the source, so they reach the worker through real CDC.
/// </summary>
public static class ScenarioGenerator
{
    /// <summary>Fixed, in-the-past base time: deterministic and never "in the future" w.r.t. commit time.</summary>
    public static readonly DateTimeOffset BaseTime = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private const int LatePositionsAfterDelete = 2;
    private const int PositionsBeforeInsert = 2;

    public static VehicleKind KindOf(int index) => (index % 8) switch
    {
        1 => VehicleKind.PositionsBeforeVehicle,
        2 => VehicleKind.NeverRegistered,
        3 => VehicleKind.Deleted,
        _ => VehicleKind.Normal,
    };

    public static IReadOnlyList<WriteOp> Generate(ScenarioOptions o)
    {
        o.Validate();
        var rng = new Random(o.Seed);
        var perVehicle = new List<Queue<WriteOp>>(o.Vehicles);

        for (var i = 0; i < o.Vehicles; i++)
        {
            var id = NewGuid(rng);
            var lifecycle = VehicleLifecycle(rng, id, i, o);
            var positions = Positions(rng, id, i, o);

            List<WriteOp> ops = KindOf(i) switch
            {
                VehicleKind.NeverRegistered => positions,
                VehicleKind.PositionsBeforeVehicle =>
                [
                    .. positions.Take(PositionsBeforeInsert),
                    lifecycle[0],
                    .. Interleave(rng, lifecycle.Skip(1).ToList(), positions.Skip(PositionsBeforeInsert).ToList()),
                ],
                VehicleKind.Deleted =>
                [
                    lifecycle[0],
                    .. Interleave(rng, lifecycle.Skip(1).ToList(), positions.SkipLast(LatePositionsAfterDelete).ToList()),
                    new DeleteVehicle(id),
                    .. positions.TakeLast(LatePositionsAfterDelete),
                ],
                _ => [lifecycle[0], .. Interleave(rng, lifecycle.Skip(1).ToList(), positions)],
            };
            perVehicle.Add(new Queue<WriteOp>(ops));
        }

        // Merge vehicles randomly, preserving each vehicle's own op order.
        var result = new List<WriteOp>();
        var active = perVehicle.Where(q => q.Count > 0).ToList();
        while (active.Count > 0)
        {
            var k = rng.Next(active.Count);
            result.Add(active[k].Dequeue());
            if (active[k].Count == 0) active.RemoveAt(k);
        }
        return result;
    }

    private static List<WriteOp> VehicleLifecycle(Random rng, Guid id, int index, ScenarioOptions o)
    {
        var t = BaseTime.AddMinutes(index);
        var state = "REGISTERED";
        var ops = new List<WriteOp> { new InsertVehicle(id, Plate(rng), state, t) };

        for (var u = 1; u <= o.StateUpdatesPerVehicle; u++)
        {
            state = NextState(rng, state, isLast: u == o.StateUpdatesPerVehicle);
            // Out-of-order update: business time goes backwards, but the DB still commits it last.
            t = rng.NextDouble() < o.OutOfOrderRate
                ? t.AddSeconds(-rng.Next(1, 60))
                : t.AddSeconds(rng.Next(30, 300));
            var update = new UpdateVehicle(id, state, t);
            ops.Add(update);
            if (rng.NextDouble() < o.DuplicateRate) ops.Add(update); // same values written again
        }
        return ops;
    }

    private static List<WriteOp> Positions(Random rng, Guid id, int index, ScenarioOptions o)
    {
        var maxT = BaseTime.AddMinutes(index);
        double lat = -23.55 + rng.NextDouble() * 0.1, lng = -46.63 + rng.NextDouble() * 0.1;
        var ops = new List<WriteOp>();

        for (var j = 0; j < o.PositionsPerVehicle; j++)
        {
            DateTimeOffset recordedAt;
            if (j > 0 && rng.NextDouble() < o.OutOfOrderRate)
            {
                recordedAt = maxT.AddSeconds(-rng.Next(1, 20)); // inserted now, recorded earlier
            }
            else
            {
                maxT = maxT.AddSeconds(5);
                recordedAt = maxT;
            }

            lat += (rng.NextDouble() - 0.5) * 0.001;
            lng += (rng.NextDouble() - 0.5) * 0.001;
            var op = new InsertPosition(id, Math.Round(lat, 6), Math.Round(lng, 6), recordedAt);
            ops.Add(op);
            if (rng.NextDouble() < o.DuplicateRate) ops.Add(op); // duplicate insert (new row, same values)
        }
        return ops;
    }

    private static string NextState(Random rng, string current, bool isLast)
    {
        if (isLast && rng.NextDouble() < 0.2) return "DECOMMISSIONED";
        string[] options = current switch
        {
            "REGISTERED" => ["ACTIVE"],
            "ACTIVE" => ["IDLE", "MAINTENANCE"],
            "IDLE" => ["ACTIVE", "MAINTENANCE"],
            "MAINTENANCE" => ["ACTIVE", "IDLE"],
            _ => throw new InvalidOperationException($"no transition from {current}"),
        };
        return options[rng.Next(options.Length)];
    }

    private static List<WriteOp> Interleave(Random rng, List<WriteOp> a, List<WriteOp> b)
    {
        var result = new List<WriteOp>(a.Count + b.Count);
        int i = 0, j = 0;
        while (i < a.Count || j < b.Count)
        {
            var takeA = j >= b.Count || (i < a.Count && rng.Next(a.Count - i + b.Count - j) < a.Count - i);
            result.Add(takeA ? a[i++] : b[j++]);
        }
        return result;
    }

    private static Guid NewGuid(Random rng)
    {
        Span<byte> bytes = stackalloc byte[16];
        rng.NextBytes(bytes);
        bytes[7] = (byte)((bytes[7] & 0x0F) | 0x40); // version 4 (byte order of Guid(ReadOnlySpan<byte>))
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80); // RFC 4122 variant
        return new Guid(bytes);
    }

    private static string Plate(Random rng)
    {
        const string letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        return string.Concat(
            letters[rng.Next(26)], letters[rng.Next(26)], letters[rng.Next(26)],
            (char)('0' + rng.Next(10)), letters[rng.Next(26)],
            (char)('0' + rng.Next(10)), (char)('0' + rng.Next(10)));
    }
}
