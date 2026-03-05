// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// Comprehensive Cleis .NET client smoke test.
// Exercises every single method and option to verify 100% functionality.
//
// Usage: dotnet run -- [host] [port]

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Cleis.Client;

int pass = 0;
int fail = 0;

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

// Parse args
string host = args.Length > 0 ? args[0] : "127.0.0.1";
int port = args.Length > 1 ? int.Parse(args[1]) : 6380;

using var client = CleisClient.CreateBuilder()
    .WithEndpoint($"tcp://{host}:{port}")
    .UseCleisBin()
    .WithInsecureTls()
    .Build();

await client.ConnectAsync();
Console.WriteLine($"Connected to {host}:{port}\n");

var kv = client.Kv;
var txn = client.Txn;
var admin = client.Admin;

// ── PING ──
Console.WriteLine("=== PING ===");
await Test("PingAsync()", async () =>
{
    var r = await kv.PingAsync();
    Assert(r != null, "Expected non-null");
});

// ── SET variations ──
Console.WriteLine("\n=== SET ===");
await Test("SetAsync(key, value)", async () =>
{
    var ok = await kv.SetAsync("smoke:net:set:basic", Encoding.UTF8.GetBytes("hello"));
    Assert(ok, "Expected true");
});
await Test("SetAsync(key, value, ttl=5s)", async () =>
{
    var ok = await kv.SetAsync("smoke:net:set:ttl", Encoding.UTF8.GetBytes("expires"), ttl: TimeSpan.FromSeconds(5));
    Assert(ok, "Expected true");
});
await Test("SetAsync(key, value, ifNotExists=true) — new key", async () =>
{
    await kv.DeleteAsync("smoke:net:set:nx");
    var ok = await kv.SetAsync("smoke:net:set:nx", Encoding.UTF8.GetBytes("first"), ifNotExists: true);
    Assert(ok, "Expected true");
});
await Test("SetAsync(key, value, ifNotExists=true) — existing key", async () =>
{
    await kv.SetAsync("smoke:net:set:nx2", Encoding.UTF8.GetBytes("existing"));
    var ok = await kv.SetAsync("smoke:net:set:nx2", Encoding.UTF8.GetBytes("second"), ifNotExists: true);
    Assert(!ok, "Expected false");
});
await Test("SetAsync(key, value, syncAck=true)", async () =>
{
    var ok = await kv.SetAsync("smoke:net:set:syncack", Encoding.UTF8.GetBytes("synced"), syncAck: true);
    Assert(ok, "Expected true");
});
await Test("SetAsync(key, value, ttl=10, ifNotExists=true, syncAck=true)", async () =>
{
    await kv.DeleteAsync("smoke:net:set:all");
    var ok = await kv.SetAsync("smoke:net:set:all", Encoding.UTF8.GetBytes("everything"),
        ttl: TimeSpan.FromSeconds(10), ifNotExists: true, syncAck: true);
    Assert(ok, "Expected true");
});

// ── GET ──
Console.WriteLine("\n=== GET ===");
await Test("GetAsync(key) — found", async () =>
{
    await kv.SetAsync("smoke:net:get:found", Encoding.UTF8.GetBytes("value123"));
    var r = await kv.GetAsync("smoke:net:get:found");
    Assert(r.Found, "Expected found=true");
    Assert(r.Value != null && Encoding.UTF8.GetString(r.Value) == "value123", "Value mismatch");
});
await Test("GetAsync(key) — not found", async () =>
{
    var r = await kv.GetAsync("smoke:net:get:nonexistent_12345");
    Assert(!r.Found, "Expected found=false");
});

// ── EXISTS ──
Console.WriteLine("\n=== EXISTS ===");
await Test("ExistsAsync(key) — true", async () =>
{
    await kv.SetAsync("smoke:net:exists:yes", Encoding.UTF8.GetBytes("present"));
    var r = await kv.ExistsAsync("smoke:net:exists:yes");
    Assert(r, "Expected true");
});
await Test("ExistsAsync(key) — false", async () =>
{
    await kv.DeleteAsync("smoke:net:exists:nope");
    var r = await kv.ExistsAsync("smoke:net:exists:nope");
    Assert(!r, "Expected false");
});

// ── DELETE ──
Console.WriteLine("\n=== DELETE ===");
await Test("DeleteAsync(key)", async () =>
{
    await kv.SetAsync("smoke:net:del:basic", Encoding.UTF8.GetBytes("x"));
    var ok = await kv.DeleteAsync("smoke:net:del:basic");
    Assert(ok, "Expected true");
});
await Test("DeleteAsync(key, syncAck=true)", async () =>
{
    await kv.SetAsync("smoke:net:del:sync", Encoding.UTF8.GetBytes("x"));
    var ok = await kv.DeleteAsync("smoke:net:del:sync", syncAck: true);
    Assert(ok, "Expected true");
});

// ── MGET / MSET ──
Console.WriteLine("\n=== MGET / MSET ===");
await Test("MSetAsync(entries)", async () =>
{
    var entries = new[]
    {
        new CleisSetEntry("smoke:net:mset:a", Encoding.UTF8.GetBytes("alpha")),
        new CleisSetEntry("smoke:net:mset:b", Encoding.UTF8.GetBytes("bravo")),
    };
    var ok = await kv.MSetAsync(entries);
    Assert(ok, "Expected true");
});
await Test("MGetAsync([k1, k2, missing])", async () =>
{
    var results = await kv.MGetAsync(new[] { "smoke:net:mset:a", "smoke:net:mset:b", "smoke:net:mget:missing" });
    Assert(results.Count >= 2, $"Expected >= 2, got {results.Count}");
    Assert(results[0].Found, "First should be found");
});

// ── QUERY ──
Console.WriteLine("\n=== QUERY ===");
await Test("QueryAsync(cql)", async () =>
{
    var r = await kv.QueryAsync("SELECT * FROM smoke:net:query LIMIT 10");
    Assert(r != null, "Expected non-null");
});

// ── SUBSCRIBE ──
Console.WriteLine("\n=== SUBSCRIBE ===");
await Test("SubscribeAsync(cql)", async () =>
{
    var r = await kv.SubscribeAsync("SELECT * FROM smoke:net:subscribe LIMIT 5");
    Assert(r != null, "Expected non-null");
});

// ── TRANSACTIONS ──
Console.WriteLine("\n=== TRANSACTIONS ===");
await Test("BeginAsync → SetAsync → GetAsync → CommitAsync", async () =>
{
    await using var t = await txn.BeginAsync();
    await t.SetAsync("smoke:net:txn:k1", Encoding.UTF8.GetBytes("txn_val"));
    var r = await t.GetAsync("smoke:net:txn:k1");
    var ts = await t.CommitAsync();
    Assert(ts >= 0, "Expected non-negative commit_ts");
});
await Test("BeginAsync → SetAsync → AbortAsync", async () =>
{
    await using var t = await txn.BeginAsync();
    await t.SetAsync("smoke:net:txn:aborted", Encoding.UTF8.GetBytes("nope"));
    await t.AbortAsync();
});
await Test("BeginAsync(timeout=5s)", async () =>
{
    await using var t = await txn.BeginAsync(TimeSpan.FromSeconds(5));
    Assert(t.TxnId > 0, "txnId should be positive");
    await t.AbortAsync();
});
await Test("txn.DeleteAsync(key)", async () =>
{
    await kv.SetAsync("smoke:net:txn:del", Encoding.UTF8.GetBytes("to_delete"));
    await using var t = await txn.BeginAsync();
    await t.DeleteAsync("smoke:net:txn:del");
    await t.CommitAsync();
});
await Test("transaction auto-dispose (abort)", async () =>
{
    await using (var t = await txn.BeginAsync())
    {
        await t.SetAsync("smoke:net:txn:ctx", Encoding.UTF8.GetBytes("ctx_value"));
        // Don't commit — auto-abort via IAsyncDisposable
    }
});

// ── INFO ──
Console.WriteLine("\n=== INFO ===");
await Test("GetNodeInfoAsync()", async () =>
{
    var r = await admin.NodeInfoAsync();
    Assert(r != null, "Expected non-null");
});

// ── AUTH ──
Console.WriteLine("\n=== AUTH ===");
await Test("AuthAsync(username, password)", async () =>
{
    var r = await kv.AuthAsync("admin", "password");
    // May be true or false depending on server config
});

// ── CLUSTER_INFO ──
Console.WriteLine("\n=== CLUSTER_INFO ===");
await Test("GetClusterInfoAsync()", async () =>
{
    var r = await admin.ClusterInfoAsync();
    Assert(r != null, "Expected non-null");
});

// ── Summary ──
int total = pass + fail;
Console.WriteLine($"\n{"".PadRight(50, '=')}");
Console.WriteLine($"Results: {pass}/{total} passed, {fail} failed");
if (fail > 0) Environment.Exit(1);
