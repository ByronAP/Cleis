// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Cleis.Client;

namespace Cleis.Client.StressTest;

class Program
{
    private static readonly int[] NodePorts = { 6381, 7381, 8381, 9381, 10381, 11381 };
    private static readonly List<ICleisConnection> Clients = new();
    private static readonly Random Rnd = new();
    private static CancellationTokenSource? _logMonitorCts;

    static async Task Main(string[] args)
    {
        Console.WriteLine("Cleis Client Stress Test");
        Console.WriteLine("========================");

        await ConnectToClusterAsync();

        if (Clients.Count == 0)
        {
            Console.WriteLine("Failed to connect to any nodes. Exiting.");
            return;
        }

        Console.WriteLine($"\nSuccessfully connected to {Clients.Count} nodes.");
        
        // Start Background Log Monitor
        _logMonitorCts = new CancellationTokenSource();
        var monitorTask = StartDockerLogMonitorAsync(_logMonitorCts.Token);

        try
        {
            await RunConcurrentKeyContentionTestAsync(durationSeconds: 10);
            await RunHighThroughputRandomLoadAsync(durationSeconds: 15, threadCount: 30);
            await RunTransactionConcurrencyTestAsync(durationSeconds: 10);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"\n[FATAL ERROR] {ex.Message}");
            Console.WriteLine(ex.StackTrace);
        }
        finally
        {
            Console.WriteLine("\nStopping log monitor...");
            _logMonitorCts?.Cancel();
            try { await monitorTask; } catch { }

            Console.WriteLine("Cleaning up connections...");
            foreach (var client in Clients)
            {
                await client.CloseAsync();
            }
            Console.WriteLine("Done.");
        }
    }

    private static async Task ConnectToClusterAsync()
    {
        Console.WriteLine("Connecting to Swarm Nodes...");
        foreach (var port in NodePorts)
        {
            var url = $"http://127.0.0.1:{port}";
            Console.Write($" -> Connecting to {url} ... ");
            try
            {
                var client = CleisClient.CreateBuilder()
                    .WithEndpoint(url)
                    .WithoutTls()
                    .WithTimeout(TimeSpan.FromSeconds(5)) // short timeout for fast fail on dead nodes
                    .UseGrpc()
                    .Build();

                await client.ConnectAsync();
                
                // Verify connection state with a fast ping (Admin ClusterInfo)
                await client.Admin.ClusterInfoAsync();
                Clients.Add(client);
                Console.WriteLine("OK");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"FAIL: {ex.Message}");
            }
        }
    }
    
    private static ICleisConnection GetRandomClient()
    {
        lock (Rnd)
        {
            return Clients[Rnd.Next(Clients.Count)];
        }
    }

    private static async Task StartDockerLogMonitorAsync(CancellationToken token)
    {
        try
        {
            var psi = new ProcessStartInfo
            {
                FileName = "docker",
                Arguments = "compose -f docker-compose.swarm.acid.yml logs -f --tail 0",
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
                WorkingDirectory = "..\\" // Needs to be f:\Cleis (parent of Cleis.Client.StressTest)
            };

            using var process = Process.Start(psi);
            if (process == null) return;

            var tcs = new TaskCompletionSource();
            using var reg = token.Register(() => {
                try { process.Kill(); } catch { }
                tcs.TrySetResult();
            });

            process.OutputDataReceived += (sender, e) => ProcessDockerLogLine(e.Data);
            process.ErrorDataReceived += (sender, e) => ProcessDockerLogLine(e.Data);
            
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            await tcs.Task;
            await process.WaitForExitAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[LOG MONITOR EXCEPTION] Could not start docker logs: {ex.Message}");
        }
    }

    private static void ProcessDockerLogLine(string? line)
    {
        if (string.IsNullOrWhiteSpace(line)) return;

        var lowerLine = line.ToLowerInvariant();
        if (lowerLine.Contains("error") || lowerLine.Contains("panic") || lowerLine.Contains("exception") || lowerLine.Contains("crash"))
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine($"\n[DOCKER ALERT] {line}");
            Console.ResetColor();
        }
    }

    private static async Task RunConcurrentKeyContentionTestAsync(int durationSeconds)
    {
        Console.WriteLine($"\n[TEST] Concurrent Multi-Node Key Contention ({durationSeconds} seconds)");
        Console.WriteLine("   -> Hammering a single key simultaneously across all clients.");

        string contentionKey = "stress_contention_key";
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        int totalRequests = 0;
        int successfulSets = 0;
        int failures = 0;
        
        var sw = Stopwatch.StartNew();
        
        // One task per connected client node doing continuous SET loops
        var tasks = Clients.Select(async (client, index) =>
        {
            while (!cts.Token.IsCancellationRequested)
            {
                Interlocked.Increment(ref totalRequests);
                try
                {
                    string value = $"writer_node{index}_{totalRequests}";
                    var bytes = Encoding.UTF8.GetBytes(value);
                    bool ok = await client.Kv.SetAsync(contentionKey, bytes, null, false, cts.Token);
                    if (ok) Interlocked.Increment(ref successfulSets);
                }
                catch (OperationCanceledException) { /* End of test */ }
                catch (Exception)
                {
                    Interlocked.Increment(ref failures);
                }
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();

        Console.WriteLine("   -> Test Finished.");
        Console.WriteLine($"   -> Operations: {totalRequests} total, {successfulSets} successes, {failures} failures.");
        Console.WriteLine($"   -> TPS: {successfulSets / sw.Elapsed.TotalSeconds:F2} successful sets/sec");

        // Validate final state divergence
        Console.WriteLine("   -> Validating eventual consistency across nodes...");
        await Task.Delay(1000); // Allow brief replication grace period

        var finalValues = new Dictionary<string, int>();
        foreach (var client in Clients)
        {
            try
            {
                var val = await client.Kv.GetAsync(contentionKey);
                var strVal = val.Found && val.Value != null ? Encoding.UTF8.GetString(val.Value) : "NOT_FOUND";
                if (!finalValues.ContainsKey(strVal)) finalValues[strVal] = 0;
                finalValues[strVal]++;
            }
            catch { }
        }

        foreach (var kvp in finalValues)
        {
            Console.WriteLine($"      Value '{kvp.Key}' observed on {kvp.Value} nodes.");
        }
    }

    private static async Task RunHighThroughputRandomLoadAsync(int durationSeconds, int threadCount)
    {
        Console.WriteLine($"\n[TEST] High Throughput Random Bash ({durationSeconds} sec, {threadCount} threads)");
        Console.WriteLine("   -> Random reads and writes across entirely random clients.");
        
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long sets = 0, gets = 0, fails = 0;

        var sw = Stopwatch.StartNew();

        var tasks = Enumerable.Range(0, threadCount).Select(async _ =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            
            while (!cts.Token.IsCancellationRequested)
            {
                var client = GetRandomClient();
                bool isSet = localRnd.Next(10) < 6; // 60% writes, 40% reads
                var key = "rand_key_" + localRnd.Next(1000);

                try
                {
                    if (isSet)
                    {
                        var data = Encoding.UTF8.GetBytes("Data_" + Guid.NewGuid());
                        await client.Kv.SetAsync(key, data, null, false, cts.Token);
                        Interlocked.Increment(ref sets);
                    }
                    else
                    {
                        await client.Kv.GetAsync(key, cts.Token);
                        Interlocked.Increment(ref gets);
                    }
                }
                catch (OperationCanceledException) { }
                catch (Exception)
                {
                    Interlocked.Increment(ref fails);
                }
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();

        long totalOps = sets + gets;
        Console.WriteLine("   -> Test Finished.");
        Console.WriteLine($"   -> Sets: {sets} | Gets: {gets} | Fails: {fails}");
        Console.WriteLine($"   -> Operations/sec: {totalOps / sw.Elapsed.TotalSeconds:F2}");
    }

    private static async Task RunTransactionConcurrencyTestAsync(int durationSeconds)
    {
        Console.WriteLine($"\n[TEST] Active Transaction Concurrency ({durationSeconds} seconds)");
        Console.WriteLine("   -> Spinning up massive parallel transactions with random commits/aborts.");
        
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long txsStarted = 0, txsCommitted = 0, txsFailed = 0;

        var sw = Stopwatch.StartNew();

        var tasks = Enumerable.Range(0, 50).Select(async threadId =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            
            while (!cts.Token.IsCancellationRequested)
            {
                var client = GetRandomClient();
                try
                {
                    Interlocked.Increment(ref txsStarted);
                    await using var txn = await client.Txn.BeginAsync(TimeSpan.FromSeconds(2), cts.Token);
                    
                    var tk1 = $"tx_key_{localRnd.Next(100)}";
                    var tk2 = $"tx_key_{localRnd.Next(100)}";

                    await txn.SetAsync(tk1, Encoding.UTF8.GetBytes("abc"), null, cts.Token);
                    await txn.GetAsync(tk2, cts.Token);
                    
                    // 90% commit, 10% explicit abort
                    if (localRnd.Next(10) < 9)
                    {
                        await txn.CommitAsync(cts.Token);
                        Interlocked.Increment(ref txsCommitted);
                    }
                    else
                    {
                        await txn.AbortAsync(cts.Token);
                    }
                }
                catch (OperationCanceledException) { }
                catch (Exception)
                {
                    Interlocked.Increment(ref txsFailed);
                }
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();

        Console.WriteLine("   -> Test Finished.");
        Console.WriteLine($"   -> Started: {txsStarted} | Committed: {txsCommitted} | Fails/Conflicts: {txsFailed}");
        Console.WriteLine($"   -> Txn/sec: {txsStarted / sw.Elapsed.TotalSeconds:F2}");
    }
}
