// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client;

/// <summary>
/// Represents an active transaction on the Cleis cluster.
/// Disposing this object without calling CommitAsync will automatically attempt to abort the transaction.
/// This is the transport-agnostic base class; gRPC and CleisBin provide concrete implementations.
/// </summary>
public abstract class CleisTransaction : IAsyncDisposable
{
    private bool _isCompleted;

    protected CleisTransaction(ulong txnId)
    {
        TxnId = txnId;
    }

    public ulong TxnId { get; }
    public ulong TransactionId => TxnId;

    public async Task<CleisGetResponse> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        EnsureNotCompleted();
        return await DoGetAsync(key, cancellationToken);
    }

    public async Task<bool> SetAsync(string key, byte[] value, TimeSpan? ttl = null, CancellationToken cancellationToken = default)
    {
        EnsureNotCompleted();
        return await DoSetAsync(key, value, ttl, cancellationToken);
    }

    public async Task<bool> DeleteAsync(string key, CancellationToken cancellationToken = default)
    {
        EnsureNotCompleted();
        return await DoDeleteAsync(key, cancellationToken);
    }

    public async Task<ulong> CommitAsync(CancellationToken cancellationToken = default)
    {
        EnsureNotCompleted();
        var result = await DoCommitAsync(cancellationToken);
        _isCompleted = true;
        return result;
    }

    public async Task<bool> AbortAsync(CancellationToken cancellationToken = default)
    {
        EnsureNotCompleted();
        var result = await DoAbortAsync(cancellationToken);
        _isCompleted = true;
        return result;
    }

    // ── Abstract transport methods ──────────────────────────────────
    protected abstract Task<CleisGetResponse> DoGetAsync(string key, CancellationToken ct);
    protected abstract Task<bool> DoSetAsync(string key, byte[] value, TimeSpan? ttl, CancellationToken ct);
    protected abstract Task<bool> DoDeleteAsync(string key, CancellationToken ct);
    protected abstract Task<ulong> DoCommitAsync(CancellationToken ct);
    protected abstract Task<bool> DoAbortAsync(CancellationToken ct);

    private void EnsureNotCompleted()
    {
        if (_isCompleted)
            throw new InvalidOperationException("Transaction has already been committed or aborted.");
    }

    public async ValueTask DisposeAsync()
    {
        if (!_isCompleted)
        {
            try { await AbortAsync(); }
            catch { /* Ignore exceptions during implicit abort on dispose */ }
        }
        GC.SuppressFinalize(this);
    }
}
