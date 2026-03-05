// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Cleis.V1;
using Grpc.Core;

namespace Cleis.Client;

internal class TxnOperations : ICleisTxnOperations
{
    private readonly V1.Cleis.CleisClient _client;
    private readonly CleisClientOptions _options;

    public TxnOperations(V1.Cleis.CleisClient client, CleisClientOptions options)
    {
        _client = client;
        _options = options;
    }

    public async Task<CleisTransaction> BeginAsync(TimeSpan? timeout = null, CancellationToken cancellationToken = default)
    {
        var request = new TxnBeginRequest();
        if (timeout.HasValue)
        {
            request.TimeoutMs = (ulong)timeout.Value.TotalMilliseconds;
        }

        var callOptions = new CallOptions(deadline: DateTime.UtcNow.Add(_options.Timeout), cancellationToken: cancellationToken);
        var response = await _client.TxnBeginAsync(request, callOptions);

        return new GrpcTransaction(response.TxnId, _client, _options);
    }

    public Task<TxnExecResponse> ExecAsync(IEnumerable<TxnExecOp> ops, string? onError = null, CancellationToken cancellationToken = default)
    {
        throw new NotSupportedException("TXN_EXEC is not currently supported over gRPC. Use the CleisBin transport.");
    }
}
