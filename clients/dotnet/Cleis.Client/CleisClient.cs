// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using Cleis.Client.CleisBin;

namespace Cleis.Client;

/// <summary>
/// Main entry point for interacting with a Cleis cluster.
/// Uses the CleisBin binary protocol for high-performance operations.
/// </summary>
public class CleisClient : ICleisConnection
{
    private readonly CleisClientOptions _options;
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

        var conn = new CleisBinConnection(_options);
        await conn.ConnectAsync(cancellationToken);
        _cleisBinConnection = conn;

        _kvOperations = new CleisBinKvOperations(conn);
        _txnOperations = new CleisBinTxnOperations(conn);
        _adminOperations = new CleisBinAdminOperations(conn);
    }

    public Task CloseAsync()
    {
        Dispose();
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        if (_disposed) return;

        _cleisBinConnection?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _disposed = true;

        GC.SuppressFinalize(this);
    }
}
