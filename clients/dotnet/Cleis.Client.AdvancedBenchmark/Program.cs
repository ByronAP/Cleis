// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using MessagePack;
using StackExchange.Redis;

namespace Cleis.Client.Benchmark;

[MessagePackObject]
public class SetRequest
{
    [Key("key")]
    public string Key { get; set; } = null!;
    [Key("value")]
    public byte[] Value { get; set; } = null!;
    [Key("ttl_seconds")]
    public ulong? TtlSeconds { get; set; }
}

[MessagePackObject]
public class GetRequest
{
    [Key("key")]
    public string Key { get; set; } = null!;
}

class Program
{
    private static ConnectionMultiplexer? RedisConn;
    private static IDatabase? RedisDb;
    private static readonly Random Rnd = new();
    private static readonly IPEndPoint QuicEndpoint = new(IPAddress.Parse("127.0.0.1"), 6383);

    static async Task Main(string[] args)
    {
        Console.WriteLine("Cleis QUIC vs TCP vs Redis Benchmark");
        Console.WriteLine("====================================");

        if (!QuicConnection.IsSupported)
        {
            Console.WriteLine("QUIC is not supported on this machine.");
            return;
        }

        try
        {
            await using var testConn = await ConnectQuicAsync();
            Console.WriteLine("Connecting to Cleis (QUIC)... OK.");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Failed to connect to Cleis QUIC: {ex.Message}");
            return;
        }
        
        try
        {
            using var testTcp = await ConnectTcpTlsAsync();
            Console.WriteLine("Connecting to Cleis (TCP/TLS)... OK.");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Failed to connect to Cleis TCP: {ex.Message}");
            return;
        }

        await ConnectToRedisAsync();
        if (RedisDb == null) return;

        Console.WriteLine("\nStarting Benchmarks...\n");

        await RunThroughputBenchmarkAsync(durationSeconds: 15, threadCount: 30);
        await RunContentionBenchmarkAsync(durationSeconds: 10, threadCount: 30);

        Console.WriteLine("\nCleaning up connections...");
        if (RedisConn != null) await RedisConn.CloseAsync();
        Console.WriteLine("Done.");
    }

    private static async Task<SslStream> ConnectTcpTlsAsync()
    {
        var client = new System.Net.Sockets.TcpClient();
        await client.ConnectAsync("127.0.0.1", 6380);
        var sslStream = new SslStream(client.GetStream(), false);
        await sslStream.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            RemoteCertificateValidationCallback = (sender, cert, chain, errors) => true
        });
        return sslStream;
    }

    private static async Task<System.IO.Stream> ConnectTcpPlaintextAsync()
    {
        var client = new System.Net.Sockets.TcpClient();
        await client.ConnectAsync("127.0.0.1", 6384);
        return client.GetStream();
    }

    private static async Task<QuicConnection> ConnectQuicAsync()
    {
        return await QuicConnection.ConnectAsync(new QuicClientConnectionOptions
        {
            RemoteEndPoint = QuicEndpoint,
            DefaultStreamErrorCode = 0x0100, // No error
            DefaultCloseErrorCode = 0x0100,
            MaxInboundUnidirectionalStreams = 0,
            MaxInboundBidirectionalStreams = 1000,
            ClientAuthenticationOptions = new SslClientAuthenticationOptions
            {
                ApplicationProtocols = new List<SslApplicationProtocol>
                {
                    new SslApplicationProtocol("cleisbin/1")
                },
                RemoteCertificateValidationCallback = (sender, cert, chain, errors) => true
            }
        });
    }

    private static async Task ConnectToRedisAsync()
    {
        Console.Write("Connecting to Redis (127.0.0.1:6379)... ");
        try
        {
            var opts = ConfigurationOptions.Parse("127.0.0.1:6379");
            opts.Ssl = true;
            opts.CertificateValidation += (sender, certificate, chain, sslPolicyErrors) => true;
            opts.SyncTimeout = 5000;
            opts.AsyncTimeout = 5000;
            RedisConn = await ConnectionMultiplexer.ConnectAsync(opts);
            RedisDb = RedisConn.GetDatabase();
            await RedisDb.PingAsync();
            Console.WriteLine("OK (TLS Enabled).");
        }
        catch (Exception ex) { Console.WriteLine($"FAIL: {ex.Message}"); }
    }

    private static byte[] CreateCleisBinFrame(ushort commandCode, byte[] payload)
    {
        var frame = new byte[20 + payload.Length];
        frame[0] = 0xE1;
        frame[1] = 0xC1;
        frame[2] = 0x01; // Version
        frame[3] = 0x00; // Flags

        // Correlation ID = 1
        BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(4), 1);
        // Code
        BinaryPrimitives.WriteUInt16LittleEndian(frame.AsSpan(12), commandCode);
        // Reserved
        BinaryPrimitives.WriteUInt16LittleEndian(frame.AsSpan(14), 0);
        // Length
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(16), (uint)payload.Length);

        Buffer.BlockCopy(payload, 0, frame, 20, payload.Length);
        return frame;
    }

    private static async Task RunThroughputBenchmarkAsync(int durationSeconds, int threadCount)
    {
        Console.WriteLine($"[TEST 1] High Throughput Random Bash ({durationSeconds} sec, {threadCount} threads)");
        
        var cleisResult = await RunCleisThroughputAsync(durationSeconds, threadCount);

        var tcpTlsConns = new List<System.IO.Stream>();
        for (int i=0; i<threadCount; i++) tcpTlsConns.Add(await ConnectTcpTlsAsync());
        var cleisTcpTlsResult = await RunCleisTcpThroughput(tcpTlsConns, threadCount, new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds)));

        var tcpPlainConns = new List<System.IO.Stream>();
        for (int i=0; i<threadCount; i++) tcpPlainConns.Add(await ConnectTcpPlaintextAsync());
        var cleisTcpPlainResult = await RunCleisTcpThroughput(tcpPlainConns, threadCount, new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds)));

        var redisResult = await RunRedisThroughputAsync(durationSeconds, threadCount);

        PrintComparison("High Throughput Random Bash", cleisResult, cleisTcpTlsResult, cleisTcpPlainResult, redisResult);
    }

    private static async Task RunContentionBenchmarkAsync(int durationSeconds, int threadCount)
    {
        Console.WriteLine($"\n[TEST 2] High Contention Single Key updates ({durationSeconds} sec, {threadCount} threads)");
        
        var cleisResult = await RunCleisContentionAsync(durationSeconds, threadCount);

        var tcpTlsConns = new List<System.IO.Stream>();
        for (int i=0; i<threadCount; i++) tcpTlsConns.Add(await ConnectTcpTlsAsync());
        var cleisTcpTlsResult = await RunCleisTcpContention(tcpTlsConns, "c_key", threadCount, new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds)));

        var tcpPlainConns = new List<System.IO.Stream>();
        for (int i=0; i<threadCount; i++) tcpPlainConns.Add(await ConnectTcpPlaintextAsync());
        var cleisTcpPlainResult = await RunCleisTcpContention(tcpPlainConns, "c_key", threadCount, new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds)));

        var redisResult = await RunRedisContentionAsync(durationSeconds, threadCount);

        PrintComparison("High Contention Single Key", cleisResult, cleisTcpTlsResult, cleisTcpPlainResult, redisResult);
    }

    private static async Task<BenchmarkResult> RunCleisThroughputAsync(int durationSeconds, int threadCount)
    {
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();

        var connections = new QuicConnection[threadCount];
        for (int i=0; i<threadCount; i++) connections[i] = await ConnectQuicAsync();

        var tasks = Enumerable.Range(0, threadCount).Select(async i =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            var conn = connections[i];
            
            try
            {
                await using var stream = await conn.OpenOutboundStreamAsync(QuicStreamType.Bidirectional);
                var respBuffer = new byte[8192];
                while (!cts.Token.IsCancellationRequested)
                {
                    bool isSet = localRnd.Next(10) < 5;
                    var key = "t_key_" + localRnd.Next(10000);
                    byte[] requestBytes;
                    if (isSet)
                    {
                        var req = new SetRequest { Key = key, Value = Encoding.UTF8.GetBytes("Data_" + Guid.NewGuid()) };
                        requestBytes = CreateCleisBinFrame(0x0002, MessagePackSerializer.Serialize(req));
                    }
                    else
                    {
                        var req = new GetRequest { Key = key };
                        requestBytes = CreateCleisBinFrame(0x0001, MessagePackSerializer.Serialize(req));
                    }

                    await stream.WriteAsync(requestBytes, cts.Token);
                    
                    int read = await stream.ReadAsync(respBuffer, cts.Token);
                    if (read >= 20) Interlocked.Increment(ref ops);
                    else Interlocked.Increment(ref fails);
                }
                stream.CompleteWrites();
            }
            catch (OperationCanceledException) { }
            catch { Interlocked.Increment(ref fails); }
        });

        await Task.WhenAll(tasks);
        foreach (var conn in connections) await conn.CloseAsync(0x0100);
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    private static async Task<BenchmarkResult> RunCleisContentionAsync(int durationSeconds, int threadCount)
    {
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();
        string key = "c_contention_key";

        var connections = new QuicConnection[threadCount];
        for (int i=0; i<threadCount; i++) connections[i] = await ConnectQuicAsync();

        var tasks = Enumerable.Range(0, threadCount).Select(async i =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            var conn = connections[i];

            try
            {
                await using var stream = await conn.OpenOutboundStreamAsync(QuicStreamType.Bidirectional);
                var respBuffer = new byte[8192];
                while (!cts.Token.IsCancellationRequested)
                {
                    var req = new SetRequest { Key = key, Value = Encoding.UTF8.GetBytes("Data_" + localRnd.Next()) };
                    var requestBytes = CreateCleisBinFrame(0x0002, MessagePackSerializer.Serialize(req));

                    await stream.WriteAsync(requestBytes, cts.Token);
                    
                    int read = await stream.ReadAsync(respBuffer, cts.Token);
                    if (read >= 20) Interlocked.Increment(ref ops);
                    else Interlocked.Increment(ref fails);
                }
                stream.CompleteWrites();
            }
            catch (OperationCanceledException) { }
            catch { Interlocked.Increment(ref fails); }
        });

        await Task.WhenAll(tasks);
        foreach (var conn in connections) await conn.CloseAsync(0x0100);
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    private static async Task<BenchmarkResult> RunCleisTcpThroughput(List<System.IO.Stream> connections, int threadCount, CancellationTokenSource cts)
    {
        int ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();
        var tasks = Enumerable.Range(0, threadCount).Select(async i =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            var stream = connections[i];
            
            try
            {
                // Pipeline: split into concurrent writer and reader on each connection
                var pipeline = new System.Collections.Concurrent.ConcurrentQueue<byte>();
                var writerCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                
                // Writer task: fire requests as fast as possible
                var writer = Task.Run(async () =>
                {
                    try
                    {
                        while (!writerCts.Token.IsCancellationRequested)
                        {
                            bool isSet = localRnd.Next(10) < 5;
                            var key = "t_key_" + localRnd.Next(10000);
                            byte[] requestBytes;
                            if (isSet)
                            {
                                var req = new SetRequest { Key = key, Value = Encoding.UTF8.GetBytes("Data_" + Guid.NewGuid()) };
                                requestBytes = CreateCleisBinFrame(0x0002, MessagePackSerializer.Serialize(req));
                            }
                            else
                            {
                                var req = new GetRequest { Key = key };
                                requestBytes = CreateCleisBinFrame(0x0001, MessagePackSerializer.Serialize(req));
                            }
                            await stream.WriteAsync(requestBytes, writerCts.Token);
                            await stream.FlushAsync(writerCts.Token);
                        }
                    }
                    catch (OperationCanceledException) { }
                    catch { }
                });

                // Reader task: read responses as fast as possible
                var reader = Task.Run(async () =>
                {
                    var header = new byte[20];
                    try
                    {
                        while (!cts.Token.IsCancellationRequested)
                        {
                            // Read the 20-byte frame header
                            int totalRead = 0;
                            while (totalRead < 20)
                            {
                                int n = await stream.ReadAsync(header.AsMemory(totalRead, 20 - totalRead), cts.Token);
                                if (n == 0) return; // Connection closed
                                totalRead += n;
                            }
                            // Parse payload length from header bytes 16..20
                            uint payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(16));
                            // Skip payload bytes
                            if (payloadLen > 0)
                            {
                                var skip = new byte[Math.Min(payloadLen, 8192)];
                                uint remaining = payloadLen;
                                while (remaining > 0)
                                {
                                    int toRead = (int)Math.Min(remaining, (uint)skip.Length);
                                    int n = await stream.ReadAsync(skip.AsMemory(0, toRead), cts.Token);
                                    if (n == 0) return;
                                    remaining -= (uint)n;
                                }
                            }
                            Interlocked.Increment(ref ops);
                        }
                    }
                    catch (OperationCanceledException) { }
                    catch { Interlocked.Increment(ref fails); }
                });

                await Task.WhenAll(writer, reader);
            }
            catch (OperationCanceledException) { }
            catch { Interlocked.Increment(ref fails); }
        });

        await Task.WhenAll(tasks);
        foreach (var conn in connections) { conn.Close(); conn.Dispose(); }
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    private static async Task<BenchmarkResult> RunCleisTcpContention(List<System.IO.Stream> connections, string key, int threadCount, CancellationTokenSource cts)
    {
        int ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();
        var tasks = Enumerable.Range(0, threadCount).Select(async i =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            var stream = connections[i];

            try
            {
                var writerCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);

                // Writer task: fire SET requests as fast as possible
                var writer = Task.Run(async () =>
                {
                    try
                    {
                        while (!writerCts.Token.IsCancellationRequested)
                        {
                            var req = new SetRequest { Key = key, Value = Encoding.UTF8.GetBytes("Data_" + localRnd.Next()) };
                            var requestBytes = CreateCleisBinFrame(0x0002, MessagePackSerializer.Serialize(req));
                            await stream.WriteAsync(requestBytes, writerCts.Token);
                            await stream.FlushAsync(writerCts.Token);
                        }
                    }
                    catch (OperationCanceledException) { }
                    catch { }
                });

                // Reader task: read responses
                var reader = Task.Run(async () =>
                {
                    var header = new byte[20];
                    try
                    {
                        while (!cts.Token.IsCancellationRequested)
                        {
                            int totalRead = 0;
                            while (totalRead < 20)
                            {
                                int n = await stream.ReadAsync(header.AsMemory(totalRead, 20 - totalRead), cts.Token);
                                if (n == 0) return;
                                totalRead += n;
                            }
                            uint payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(16));
                            if (payloadLen > 0)
                            {
                                var skip = new byte[Math.Min(payloadLen, 8192)];
                                uint remaining = payloadLen;
                                while (remaining > 0)
                                {
                                    int toRead = (int)Math.Min(remaining, (uint)skip.Length);
                                    int n = await stream.ReadAsync(skip.AsMemory(0, toRead), cts.Token);
                                    if (n == 0) return;
                                    remaining -= (uint)n;
                                }
                            }
                            Interlocked.Increment(ref ops);
                        }
                    }
                    catch (OperationCanceledException) { }
                    catch { Interlocked.Increment(ref fails); }
                });

                await Task.WhenAll(writer, reader);
            }
            catch (OperationCanceledException) { }
            catch { Interlocked.Increment(ref fails); }
        });

        await Task.WhenAll(tasks);
        foreach (var conn in connections) { conn.Close(); conn.Dispose(); }
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    // --- REDIS BENCHMARKS ---

    private static async Task<BenchmarkResult> RunRedisThroughputAsync(int durationSeconds, int threadCount)
    {
        if (RedisDb == null) return new BenchmarkResult();
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();

        var tasks = Enumerable.Range(0, threadCount).Select(async _ =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            while (!cts.Token.IsCancellationRequested)
            {
                bool isSet = localRnd.Next(10) < 5;
                var key = "t_key_" + localRnd.Next(10000);
                try
                {
                    if (isSet) await RedisDb.StringSetAsync(key, "Data_" + Guid.NewGuid());
                    else await RedisDb.StringGetAsync(key);
                    Interlocked.Increment(ref ops);
                }
                catch (Exception) { Interlocked.Increment(ref fails); }
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    private static async Task<BenchmarkResult> RunRedisContentionAsync(int durationSeconds, int threadCount)
    {
        if (RedisDb == null) return new BenchmarkResult();
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
        long ops = 0, fails = 0;
        var sw = Stopwatch.StartNew();
        string key = "r_contention_key";

        var tasks = Enumerable.Range(0, threadCount).Select(async _ =>
        {
            var localRnd = new Random(Guid.NewGuid().GetHashCode());
            while (!cts.Token.IsCancellationRequested)
            {
                try
                {
                    await RedisDb.StringSetAsync(key, "Data_" + localRnd.Next());
                    Interlocked.Increment(ref ops);
                }
                catch (Exception) { Interlocked.Increment(ref fails); }
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();
        return new BenchmarkResult { Ops = ops, Fails = fails, Elapsed = sw.Elapsed };
    }

    private static void PrintComparison(string testName, BenchmarkResult cleisQuic, BenchmarkResult cleisTcpTls, BenchmarkResult cleisTcpPlain, BenchmarkResult redis)
    {
        double quicTps = cleisQuic.Ops / cleisQuic.Elapsed.TotalSeconds;
        double tcpTlsTps = cleisTcpTls.Ops / cleisTcpTls.Elapsed.TotalSeconds;
        double tcpPlainTps = cleisTcpPlain.Ops / cleisTcpPlain.Elapsed.TotalSeconds;
        double redisTps = redis.Ops / redis.Elapsed.TotalSeconds;

        Console.WriteLine($"\n--- Results: {testName} ---");
        Console.WriteLine($"| Metric      | Cleis QUIC (TLS) | Cleis TCP (TLS) | Cleis TCP (Plain) | Redis TCP (TLS) |");
        Console.WriteLine($"|-------------|------------------|-----------------|-------------------|-----------------|");
        Console.WriteLine($"| Total Ops   | {cleisQuic.Ops,-16} | {cleisTcpTls.Ops,-15} | {cleisTcpPlain.Ops,-17} | {redis.Ops,-15} |");
        Console.WriteLine($"| Fails       | {cleisQuic.Fails,-16} | {cleisTcpTls.Fails,-15} | {cleisTcpPlain.Fails,-17} | {redis.Fails,-15} |");
        Console.WriteLine($"| TPS (req/s) | {quicTps,-16:F2} | {tcpTlsTps,-15:F2} | {tcpPlainTps,-17:F2} | {redisTps,-15:F2} |");
        Console.WriteLine();
    }
}

class BenchmarkResult
{
    public long Ops { get; set; }
    public long Fails { get; set; }
    public TimeSpan Elapsed { get; set; }
}
