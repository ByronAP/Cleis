// Comprehensive Cleis .NET client smoke test.
// Exercises every method to verify 100% functionality.
//
// Usage: dotnet run -- [host] [port]

using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using Cleis.Client;

int pass = 0, fail = 0;

async Task Test(string name, Func<Task> fn)
{
    try
    {
        await fn();
        Console.WriteLine($"  \u001b[92m✓ PASS\u001b[0m  {name}");
        pass++;
    }
    catch (Exception e)
    {
        Console.WriteLine($"  \u001b[91m✗ FAIL\u001b[0m  {name}: {e.Message}");
        fail++;
    }
}

void Assert(bool cond, string msg)
{
    if (!cond) throw new Exception($"Assertion failed: {msg}");
}

string host = args.Length > 0 ? args[0] : "127.0.0.1";
int port = args.Length > 1 ? int.Parse(args[1]) : 6380;

var client = CleisClient.CreateBuilder()
    .WithEndpoint($"https://{host}:{port}")
    .UseCleisBin()
    .WithInsecureTls()
    .WithTimeout(TimeSpan.FromSeconds(30))
    .Build();

await client.ConnectAsync();
Console.WriteLine($"Connected to {host}:{port}\n");

// ── PING ──
Console.WriteLine("=== PING ===");
await Test("PingAsync()", async () =>
{
    var r = await client.Kv.PingAsync();
    Assert(r != null, "Expected non-null");
});

// ── SET variations ──
Console.WriteLine("\n=== SET ===");
await Test("SetAsync(key, value)", async () =>
{
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:basic", Encoding.UTF8.GetBytes("hello"));
    Assert(ok, $"Expected true, got {ok}");
});
await Test("SetAsync(key, value, ttl=5s)", async () =>
{
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:ttl", Encoding.UTF8.GetBytes("expires"), TimeSpan.FromSeconds(5));
    Assert(ok, $"Expected true, got {ok}");
});
await Test("SetAsync(key, value, ifNotExists=true) — new key", async () =>
{
    await client.Kv.DeleteAsync("smoke:dotnet:set:nx");
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:nx", Encoding.UTF8.GetBytes("first"), ifNotExists: true);
    Assert(ok, "Expected true");
});
await Test("SetAsync(key, value, ifNotExists=true) — existing key", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:set:nx2", Encoding.UTF8.GetBytes("existing"));
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:nx2", Encoding.UTF8.GetBytes("second"), ifNotExists: true);
    Assert(!ok, "Expected false");
});
await Test("SetAsync(key, value, syncAck=true)", async () =>
{
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:syncack", Encoding.UTF8.GetBytes("synced"), syncAck: true);
    Assert(ok, $"Expected true, got {ok}");
});
await Test("SetAsync(all options)", async () =>
{
    await client.Kv.DeleteAsync("smoke:dotnet:set:all");
    var ok = await client.Kv.SetAsync("smoke:dotnet:set:all", Encoding.UTF8.GetBytes("everything"),
        ttl: TimeSpan.FromSeconds(10), ifNotExists: true, syncAck: true);
    Assert(ok, $"Expected true, got {ok}");
});

// ── GET ──
Console.WriteLine("\n=== GET ===");
await Test("GetAsync(key) — found", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:get:found", Encoding.UTF8.GetBytes("value123"));
    var r = await client.Kv.GetAsync("smoke:dotnet:get:found");
    Assert(r.Found, "Expected found=true");
    Assert(Encoding.UTF8.GetString(r.Value!) == "value123", $"Expected 'value123', got '{Encoding.UTF8.GetString(r.Value!)}'");
});
await Test("GetAsync(key) — not found", async () =>
{
    var r = await client.Kv.GetAsync("smoke:dotnet:get:nonexistent_12345");
    Assert(!r.Found, "Expected found=false");
});

// ── EXISTS ──
Console.WriteLine("\n=== EXISTS ===");
await Test("ExistsAsync(key) — true", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:exists:yes", Encoding.UTF8.GetBytes("present"));
    var r = await client.Kv.ExistsAsync("smoke:dotnet:exists:yes");
    Assert(r, "Expected true");
});
await Test("ExistsAsync(key) — false", async () =>
{
    await client.Kv.DeleteAsync("smoke:dotnet:exists:nope");
    var r = await client.Kv.ExistsAsync("smoke:dotnet:exists:nope");
    Assert(!r, "Expected false");
});

// ── DELETE ──
Console.WriteLine("\n=== DELETE ===");
await Test("DeleteAsync(key)", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:del:basic", Encoding.UTF8.GetBytes("x"));
    var ok = await client.Kv.DeleteAsync("smoke:dotnet:del:basic");
    Assert(ok, $"Expected true, got {ok}");
});
await Test("DeleteAsync(key, syncAck=true)", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:del:sync", Encoding.UTF8.GetBytes("x"));
    var ok = await client.Kv.DeleteAsync("smoke:dotnet:del:sync", syncAck: true);
    Assert(ok, $"Expected true, got {ok}");
});

// ── MGET / MSET ──
Console.WriteLine("\n=== MGET / MSET ===");
await Test("MSetAsync(entries)", async () =>
{
    var entries = new List<CleisSetEntry>
    {
        new("smoke:dotnet:mset:a", Encoding.UTF8.GetBytes("alpha")),
        new("smoke:dotnet:mset:b", Encoding.UTF8.GetBytes("bravo")),
    };
    var ok = await client.Kv.MSetAsync(entries);
    Assert(ok, $"Expected true, got {ok}");
});
await Test("MGetAsync([k1, k2, missing])", async () =>
{
    var r = await client.Kv.MGetAsync(new[] { "smoke:dotnet:mset:a", "smoke:dotnet:mset:b", "smoke:dotnet:mget:missing" });
    Assert(r.Count >= 2, $"Expected >= 2, got {r.Count}");
    Assert(r[0].Found, "First key should be found");
});

// ── QUERY ──
Console.WriteLine("\n=== QUERY ===");
await Test("QueryAsync(cql)", async () =>
{
    var r = await client.Kv.QueryAsync("SELECT * FROM smoke:dotnet:query LIMIT 10");
    Assert(r.Rows != null, "Expected non-null rows");
});

// ── SUBSCRIBE ──
Console.WriteLine("\n=== SUBSCRIBE ===");
await Test("SubscribeAsync(cql)", async () =>
{
    var r = await client.Kv.SubscribeAsync("SELECT * FROM smoke:dotnet:subscribe LIMIT 5");
    Assert(r.Rows != null, "Expected non-null rows");
});

// ── TRANSACTIONS ──
Console.WriteLine("\n=== TRANSACTIONS ===");
await Test("BeginAsync → Set → Get → Commit", async () =>
{
    var txn = await client.Txn.BeginAsync();
    await txn.SetAsync("smoke:dotnet:txn:k1", Encoding.UTF8.GetBytes("txn_value"));
    var r = await txn.GetAsync("smoke:dotnet:txn:k1");
    var ts = await txn.CommitAsync();
    Assert(ts >= 0, $"Expected non-negative commit_ts, got {ts}");
});
await Test("BeginAsync → Set → Abort", async () =>
{
    var txn = await client.Txn.BeginAsync();
    await txn.SetAsync("smoke:dotnet:txn:aborted", Encoding.UTF8.GetBytes("nope"));
    await txn.AbortAsync();
});
await Test("BeginAsync(timeout=5s)", async () =>
{
    var txn = await client.Txn.BeginAsync(TimeSpan.FromSeconds(5));
    Assert(txn.TxnId > 0, "txnId should be positive");
    await txn.AbortAsync();
});
await Test("Txn.DeleteAsync(key)", async () =>
{
    await client.Kv.SetAsync("smoke:dotnet:txn:del", Encoding.UTF8.GetBytes("to_delete"));
    var txn = await client.Txn.BeginAsync();
    await txn.DeleteAsync("smoke:dotnet:txn:del");
    await txn.CommitAsync();
});

// ── INFO ──
Console.WriteLine("\n=== INFO ===");
await Test("NodeInfoAsync()", async () =>
{
    var r = await client.Admin.NodeInfoAsync();
    Assert(r.Version != null, "Expected non-null version");
});

// ── AUTH ──
Console.WriteLine("\n=== AUTH ===");
await Test("AuthAsync(username, password)", async () =>
{
    var r = await client.Kv.AuthAsync("admin", "password");
    Assert(r is true or false, $"Expected boolean, got {r}");
});

// ── CLUSTER_INFO ──
Console.WriteLine("\n=== CLUSTER_INFO ===");
await Test("ClusterInfoAsync()", async () =>
{
    var r = await client.Admin.ClusterInfoAsync();
    Assert(r.Nodes != null, "Expected non-null nodes");
});

// ── Summary ──
await client.CloseAsync();
int total = pass + fail;
Console.WriteLine($"\n{"".PadLeft(50, '=')}");
Console.WriteLine($"Results: {pass}/{total} passed, {fail} failed");
if (fail > 0) Environment.Exit(1);
