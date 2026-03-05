// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using Cleis.V1;
using Grpc.Core;

namespace Cleis.Client;

/// <summary>
/// gRPC-backed transaction implementation.
/// </summary>
internal class GrpcTransaction : CleisTransaction
{
    private readonly V1.Cleis.CleisClient _client;
    private readonly CleisClientOptions _options;

    internal GrpcTransaction(ulong txnId, V1.Cleis.CleisClient client, CleisClientOptions options)
        : base(txnId)
    {
        _client = client;
        _options = options;
    }

    private CallOptions CreateOptions(CancellationToken ct) =>
        new(deadline: DateTime.UtcNow.Add(_options.Timeout), cancellationToken: ct);

    protected override async Task<CleisGetResponse> DoGetAsync(string key, CancellationToken ct)
    {
        var request = new TxnGetRequest { TxnId = TxnId, Key = key };
        var response = await _client.TxnGetAsync(request, CreateOptions(ct));
        return new CleisGetResponse(response.Found, response.Found ? response.Value.ToByteArray() : null, 0);
    }

    protected override async Task<bool> DoSetAsync(string key, byte[] value, TimeSpan? ttl, CancellationToken ct)
    {
        var request = new TxnSetRequest { TxnId = TxnId, Key = key, Value = ByteString.CopyFrom(value) };
        if (ttl.HasValue) request.TtlSeconds = (ulong)ttl.Value.TotalSeconds;
        var response = await _client.TxnSetAsync(request, CreateOptions(ct));
        return response.Ok;
    }

    protected override async Task<bool> DoDeleteAsync(string key, CancellationToken ct)
    {
        var request = new TxnDeleteRequest { TxnId = TxnId, Key = key };
        var response = await _client.TxnDeleteAsync(request, CreateOptions(ct));
        return response.Deleted;
    }

    protected override async Task<ulong> DoCommitAsync(CancellationToken ct)
    {
        var request = new TxnCommitRequest { TxnId = TxnId };
        var response = await _client.TxnCommitAsync(request, CreateOptions(ct));
        return response.CommitTs;
    }

    protected override async Task<bool> DoAbortAsync(CancellationToken ct)
    {
        var request = new TxnAbortRequest { TxnId = TxnId };
        var response = await _client.TxnAbortAsync(request, CreateOptions(ct));
        return response.Ok;
    }
}
