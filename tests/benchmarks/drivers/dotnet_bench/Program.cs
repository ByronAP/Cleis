// Cleis .NET benchmark driver — reads JSON config, runs SET/GET/mixed/txn benchmarks,
// writes JSON results to stdout.
using System.Diagnostics;
using System.Text.Json;
using Cleis.Client;

const int PerOpTimeoutMs = 10_000;  // 10s per operation max
const int MaxConsecutiveErrors = 50; // abort benchmark after 50 consecutive errors

var configPath = args.Length > 0 ? args[0] : null;
string configJson;
if (configPath != null)
    configJson = File.ReadAllText(configPath);
else
    configJson = Console.In.ReadToEnd();

var config = JsonSerializer.Deserialize<BenchConfig>(configJson)!;

var client = CleisClient.CreateBuilder()
    .UseCleisBin()
    .WithEndpoint($"https://{config.host}:{config.port}")
    .WithInsecureTls()
    .Build();

await client.ConnectAsync();
var pong = await client.Kv.PingAsync();
Console.Error.WriteLine($"[bench] Connected to {config.host}:{config.port} (ping: {pong})");

var value = new byte[config.value_size];
new Random(42).NextBytes(value);

var results = new Dictionary<string, object>();

foreach (var bench in config.benchmarks)
{
    var latencies = new List<double>(config.operations);
    int errors = 0;
    int consecutiveErrors = 0;

    switch (bench)
    {
        case "set":
            for (int i = 0; i < config.operations; i++)
            {
                if (consecutiveErrors >= MaxConsecutiveErrors) break;
                var key = $"bench:dotnet:set:{i}";
                var sw = Stopwatch.StartNew();
                try
                {
                    using var cts = new CancellationTokenSource(PerOpTimeoutMs);
                    await client.Kv.SetAsync(key, value, cancellationToken: cts.Token);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                    consecutiveErrors = 0;
                }
                catch (Exception e)
                {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] SET error #{errors}: {e.Message}");
                }
            }
            break;

        case "get":
            var preloadGet = Math.Min(config.operations, 10000);
            for (int i = 0; i < preloadGet; i++)
            {
                try { await client.Kv.SetAsync($"bench:dotnet:get:{i}", value); }
                catch (Exception ex) when (i == 0)
                {
                    Console.Error.WriteLine($"[bench] Preload SET error: {ex}");
                    throw;
                }
            }
            for (int i = 0; i < config.operations; i++)
            {
                if (consecutiveErrors >= MaxConsecutiveErrors) break;
                var key = $"bench:dotnet:get:{i % preloadGet}";
                var sw = Stopwatch.StartNew();
                try
                {
                    using var cts = new CancellationTokenSource(PerOpTimeoutMs);
                    await client.Kv.GetAsync(key, cancellationToken: cts.Token);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                    consecutiveErrors = 0;
                }
                catch (Exception e)
                {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] GET error #{errors}: {e.Message}");
                }
            }
            break;

        case "mixed":
            var preloadMix = Math.Min(config.operations, 10000);
            for (int i = 0; i < preloadMix; i++)
            {
                try { await client.Kv.SetAsync($"bench:dotnet:mix:{i}", value); }
                catch (Exception ex) when (i == 0)
                {
                    Console.Error.WriteLine($"[bench] Preload MIXED SET error: {ex}");
                    throw;
                }
            }
            for (int i = 0; i < config.operations; i++)
            {
                if (consecutiveErrors >= MaxConsecutiveErrors) break;
                var key = $"bench:dotnet:mix:{i % preloadMix}";
                var sw = Stopwatch.StartNew();
                try
                {
                    using var cts = new CancellationTokenSource(PerOpTimeoutMs);
                    if (i % 2 == 0)
                        await client.Kv.SetAsync(key, value, cancellationToken: cts.Token);
                    else
                        await client.Kv.GetAsync(key, cancellationToken: cts.Token);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                    consecutiveErrors = 0;
                }
                catch (Exception e)
                {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] MIXED error #{errors}: {e.Message}");
                }
            }
            break;

        case "txn_commit":
            for (int i = 0; i < config.operations; i++)
            {
                if (consecutiveErrors >= MaxConsecutiveErrors) break;
                var sw = Stopwatch.StartNew();
                try
                {
                    using var cts = new CancellationTokenSource(PerOpTimeoutMs);
                    var txn = await client.Txn.BeginAsync(cancellationToken: cts.Token);
                    await txn.SetAsync($"bench:dotnet:txn:{i}", value, cancellationToken: cts.Token);
                    await txn.CommitAsync(cts.Token);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                    consecutiveErrors = 0;
                }
                catch (Exception e)
                {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] TXN error #{errors}: {e.Message}");
                }
            }
            break;

        case "txn_exec":
            for (int i = 0; i < config.operations; i++)
            {
                if (consecutiveErrors >= MaxConsecutiveErrors) break;
                var sw = Stopwatch.StartNew();
                try
                {
                    using var cts = new CancellationTokenSource(PerOpTimeoutMs);
                    var op = new TxnExecOp
                    {
                        Op = "set",
                        Key = $"bench:dotnet:exec:{i}",
                        Value = value
                    };
                    var resp = await client.Txn.ExecAsync(new[] { op }, cancellationToken: cts.Token);
                    if (!resp.Ok) throw new Exception("TXN_EXEC response not ok");
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                    consecutiveErrors = 0;
                }
                catch (Exception e)
                {
                    errors++;
                    consecutiveErrors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] TXN_EXEC error #{errors}: {e.Message}");
                }
            }
            break;
    }

    if (consecutiveErrors >= MaxConsecutiveErrors)
        Console.Error.WriteLine($"[bench] {bench} ABORTED after {MaxConsecutiveErrors} consecutive errors");

    Console.Error.WriteLine($"[bench] {bench} done: {latencies.Count} ok, {errors} errors");

    latencies.Sort();
    double sum = latencies.Sum();
    double totalS = sum / 1_000_000.0;
    double avg = latencies.Count > 0 ? sum / latencies.Count : 0;

    int Pctl(double p) => latencies.Count > 0
        ? (int)Math.Min(Math.Floor(latencies.Count * p), latencies.Count - 1)
        : 0;

    results[bench] = new
    {
        ops_per_sec = totalS > 0 ? (int)(latencies.Count / totalS) : 0,
        avg_us = Math.Round(avg, 1),
        p50_us = latencies.Count > 0 ? Math.Round(latencies[Pctl(0.50)], 1) : 0,
        p99_us = latencies.Count > 0 ? Math.Round(latencies[Pctl(0.99)], 1) : 0,
        p999_us = latencies.Count > 0 ? Math.Round(latencies[Pctl(0.999)], 1) : 0,
        min_us = latencies.Count > 0 ? Math.Round(latencies[0], 1) : 0,
        max_us = latencies.Count > 0 ? Math.Round(latencies[^1], 1) : 0,
        total_ops = latencies.Count,
        errors
    };
}

Console.WriteLine(JsonSerializer.Serialize(new { benchmarks = results }));
client.Dispose();

record BenchConfig(string host, int port, string transport, bool tls, int operations, int warmup_ops, int value_size, string[] benchmarks);
