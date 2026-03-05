// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using Cleis.Client.CleisBin;
using Grpc.Net.Client;
using Cleis.V1;
using Cleis.Admin.V1;
using System.Net.Http;

namespace Cleis.Client;

/// <summary>
/// Main entry point for interacting with a Cleis cluster.
/// Supports both gRPC and CleisBin transports.
/// </summary>
public class CleisClient : ICleisConnection
{
    private readonly CleisClientOptions _options;
    private GrpcChannel? _grpcChannel;
    private CleisBinConnection? _cleisBinConnection;
    private ICleisKvOperations? _kvOperations;
    private ICleisTxnOperations? _txnOperations;
    private ICleisAdminOperations? _adminOperations;
    private bool _disposed;

    public ICleisKvOperations Kv => _kvOperations ?? throw new InvalidOperationException("Client must be connected first.");
    public ICleisTxnOperations Txn => _txnOperations ?? throw new InvalidOperationException("Client must be connected first.");
    public ICleisAdminOperations Admin => _adminOperations ?? throw new InvalidOperationException("Client must be connected first.");

    internal CleisClient(CleisClientOptions options)
    {
        _options = options;
    }

    /// <summary>
    /// Creates a new configuration builder for the CleisClient.
    /// </summary>
    public static CleisClientBuilder CreateBuilder() => new CleisClientBuilder();

    /// <summary>
    /// Establishes the connection to the Cleis cluster.
    /// </summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        if (_kvOperations != null)
            return; // Already connected

        if (_options.Transport.Equals("CleisBin", StringComparison.OrdinalIgnoreCase))
        {
            await ConnectCleisBinAsync(cancellationToken);
        }
        else
        {
            await ConnectGrpcAsync(cancellationToken);
        }
    }

    private async Task ConnectCleisBinAsync(CancellationToken cancellationToken)
    {
        var conn = new CleisBinConnection(_options);
        await conn.ConnectAsync(cancellationToken);
        _cleisBinConnection = conn;

        _kvOperations = new CleisBinKvOperations(conn);
        _txnOperations = new CleisBinTxnOperations(conn);
        _adminOperations = new CleisBinAdminOperations(conn);
    }

    private Task ConnectGrpcAsync(CancellationToken cancellationToken)
    {
        var httpHandler = new SocketsHttpHandler
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(5),
            EnableMultipleHttp2Connections = true
        };

        var uriBuilder = new UriBuilder(_options.Endpoint);

        if (!_options.UseTls)
        {
            AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);
            uriBuilder.Scheme = "http";
            if (uriBuilder.Port == 443) uriBuilder.Port = 80;
        }

        var channelOptions = new GrpcChannelOptions
        {
            HttpHandler = httpHandler,
            DisposeHttpClient = true,
        };

        if (_options.Transport.Equals("QUIC", StringComparison.OrdinalIgnoreCase))
        {
#if NET9_0_OR_GREATER
#pragma warning disable CA1416
            httpHandler.EnableMultipleHttp3Connections = true;
#pragma warning restore CA1416
#endif
            channelOptions.HttpHandler = new QuicProtocolHandler(httpHandler);
        }

        _grpcChannel = GrpcChannel.ForAddress(uriBuilder.Uri, channelOptions);

        var cleisServiceClient = new V1.Cleis.CleisClient(_grpcChannel);
        var adminServiceClient = new Cleis.Admin.V1.Admin.AdminClient(_grpcChannel);

        _kvOperations = new KvOperations(cleisServiceClient, _options);
        _txnOperations = new TxnOperations(cleisServiceClient, _options);
        _adminOperations = new AdminOperations(adminServiceClient, _options);

        return Task.CompletedTask;
    }

    public Task CloseAsync()
    {
        Dispose();
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        if (_disposed) return;

        _grpcChannel?.Dispose();
        _cleisBinConnection?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _disposed = true;

        GC.SuppressFinalize(this);
    }

    // Helper class to enforce HTTP/3 for QUIC
    private class QuicProtocolHandler : DelegatingHandler
    {
        public QuicProtocolHandler(HttpMessageHandler innerHandler) : base(innerHandler) { }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            request.Version = new Version(3, 0);
            request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;
            return base.SendAsync(request, cancellationToken);
        }
    }
}
