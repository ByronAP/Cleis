// Redis .NET benchmark driver — uses StackExchange.Redis with TLS.
// Reads JSON config from file arg or stdin, runs SET/GET/mixed benchmarks,
// writes JSON results to stdout in the same format as Cleis drivers.
// NOTE: No TXN_COMMIT — Redis doesn't have MVCC transactions.
using System.Diagnostics;
using System.Net.Security;
using System.Text.Json;
using StackExchange.Redis;

var configPath = args.Length > 0 ? args[0] : null;
string configJson;
if (configPath != null)
    configJson = File.ReadAllText(configPath);
else
    configJson = Console.In.ReadToEnd();

var config = JsonSerializer.Deserialize<BenchConfig>(configJson)!;

// Redis is on port 6379, TLS enabled, self-signed cert
var redisHost = config.host;
var redisPort = config.redis_port > 0 ? config.redis_port : 6379;

var options = new ConfigurationOptions
{
    EndPoints = { { redisHost, redisPort } },
    Ssl = true,
    SslClientAuthenticationOptions = _ => new SslClientAuthenticationOptions
    {
        RemoteCertificateValidationCallback = (_, _, _, _) => true
    },
    AbortOnConnectFail = false,
    ConnectTimeout = 30000,
    SyncTimeout = 30000,
};

var conn = ConnectionMultiplexer.Connect(options);
var db = conn.GetDatabase();

// Verify connection
var pong = db.Ping();
Console.Error.WriteLine($"[bench] Connected to Redis at {redisHost}:{redisPort} (ping: {pong.TotalMilliseconds:F1}ms)");

var value = new byte[config.value_size];
new Random(42).NextBytes(value);
RedisValue redisValue = value;

// Redis only runs SET, GET, MIXED (no txn_commit)
var benchmarks = config.benchmarks.Where(b => b != "txn_commit").ToArray();

var results = new Dictionary<string, object>();

foreach (var bench in benchmarks)
{
    var latencies = new List<double>(config.operations);
    int errors = 0;

    switch (bench)
    {
        case "set":
            for (int i = 0; i < config.operations; i++)
            {
                var key = $"bench:redis:set:{i}";
                var sw = Stopwatch.StartNew();
                try
                {
                    db.StringSet(key, redisValue);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                }
                catch (Exception e)
                {
                    errors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] SET error #{errors}: {e.Message}");
                }
            }
            break;

        case "get":
            var preloadGet = Math.Min(config.operations, 10000);
            for (int i = 0; i < preloadGet; i++)
                db.StringSet($"bench:redis:get:{i}", redisValue);
            for (int i = 0; i < config.operations; i++)
            {
                var key = $"bench:redis:get:{i % preloadGet}";
                var sw = Stopwatch.StartNew();
                try
                {
                    db.StringGet(key);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                }
                catch (Exception e)
                {
                    errors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] GET error #{errors}: {e.Message}");
                }
            }
            break;

        case "mixed":
            var preloadMix = Math.Min(config.operations, 10000);
            for (int i = 0; i < preloadMix; i++)
                db.StringSet($"bench:redis:mix:{i}", redisValue);
            for (int i = 0; i < config.operations; i++)
            {
                var key = $"bench:redis:mix:{i % preloadMix}";
                var sw = Stopwatch.StartNew();
                try
                {
                    if (i % 2 == 0)
                        db.StringSet(key, redisValue);
                    else
                        db.StringGet(key);
                    latencies.Add(sw.Elapsed.TotalMicroseconds);
                }
                catch (Exception e)
                {
                    errors++;
                    if (errors <= 3) Console.Error.WriteLine($"[bench] MIXED error #{errors}: {e.Message}");
                }
            }
            break;
    }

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
conn.Close();

record BenchConfig(string host, int port, int redis_port, string transport, bool tls, int operations, int warmup_ops, int value_size, string[] benchmarks);
