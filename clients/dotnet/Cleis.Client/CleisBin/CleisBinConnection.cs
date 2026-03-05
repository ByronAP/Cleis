// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client.CleisBin;

/// <summary>
/// Manages a multiplexed CleisBin TCP connection with correlation ID-based
/// request/response dispatching. Supports TLS.
/// </summary>
internal class CleisBinConnection : IAsyncDisposable
{
    private readonly CleisClientOptions _options;
    private TcpClient? _tcp;
    private Stream? _stream;
    private Task? _readLoop;
    private CancellationTokenSource? _cts;
    private long _nextCorrelationId;

    // Pending requests awaiting responses, keyed by correlation ID.
    private readonly ConcurrentDictionary<ulong, TaskCompletionSource<Frame>> _pending = new();

    public CleisBinConnection(CleisClientOptions options)
    {
        _options = options;
    }

    /// <summary>
    /// Connect to the Cleis server via TCP, optionally wrapping in TLS.
    /// </summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        if (_stream != null) return;

        _tcp = new TcpClient { NoDelay = true };
        await _tcp.ConnectAsync(_options.Endpoint.Host, _options.Endpoint.Port, ct);

        Stream stream = _tcp.GetStream();

        if (_options.UseTls)
        {
            var sslStream = new SslStream(stream, leaveInnerStreamOpen: false, (_, _, _, _) => true);
            await sslStream.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = _options.Endpoint.Host,
            }, ct);
            stream = sslStream;
        }

        _stream = stream;
        _cts = new CancellationTokenSource();
        _readLoop = Task.Run(() => ReadLoopAsync(_cts.Token));
    }

    /// <summary>
    /// Send a request frame and await the matching response.
    /// </summary>
    public async Task<Frame> SendAsync(Frame request, CancellationToken ct = default)
    {
        if (_stream == null)
            throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

        var tcs = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);

        using var reg = ct.Register(() => tcs.TrySetCanceled(ct));
        _pending[request.CorrelationId] = tcs;

        try
        {
            await request.WriteAsync(_stream, ct);
            return await tcs.Task;
        }
        finally
        {
            _pending.TryRemove(request.CorrelationId, out _);
        }
    }

    /// <summary>
    /// Send a request with auto-generated correlation ID and MessagePack payload.
    /// </summary>
    public async Task<Frame> RequestAsync(ushort commandCode, byte[] payload, ulong? txnId = null, FrameFlags flags = FrameFlags.None, CancellationToken ct = default)
    {
        var corrId = (ulong)Interlocked.Increment(ref _nextCorrelationId);
        var frame = new Frame
        {
            CorrelationId = corrId,
            Flags = flags,
            Code = commandCode,
            TxnId = txnId,
            Payload = payload,
        };
        return await SendAsync(frame, ct);
    }

    /// <summary>
    /// Background loop that reads response frames and dispatches them.
    /// </summary>
    private async Task ReadLoopAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested && _stream != null)
            {
                var frame = await Frame.ReadAsync(_stream, ct);

                if (_pending.TryRemove(frame.CorrelationId, out var tcs))
                {
                    tcs.TrySetResult(frame);
                }
                // Unsolicited frames (e.g., subscription events) are dropped for now.
                // TODO: Add subscription event handler callback.
            }
        }
        catch (OperationCanceledException) { /* Expected on shutdown */ }
        catch (Exception ex)
        {
            // Connection broken — fail all pending requests.
            foreach (var kvp in _pending)
            {
                kvp.Value.TrySetException(new CleisProtocolException("Connection lost", ex));
            }
            _pending.Clear();
        }
    }

    public ulong NextCorrelationId() =>
        (ulong)Interlocked.Increment(ref _nextCorrelationId);

    public async ValueTask DisposeAsync()
    {
        _cts?.Cancel();

        if (_readLoop != null)
        {
            try { await _readLoop; } catch { /* ignore */ }
        }

        _stream?.Dispose();
        _tcp?.Dispose();
        _cts?.Dispose();

        // Fail any remaining pending requests.
        foreach (var kvp in _pending)
        {
            kvp.Value.TrySetCanceled();
        }
        _pending.Clear();
    }
}
