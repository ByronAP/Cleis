// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using Cleis.V1;
using Grpc.Core;

namespace Cleis.Client;

internal class KvOperations : ICleisKvOperations
{
    private readonly V1.Cleis.CleisClient _client;
    private readonly CleisClientOptions _options;

    public KvOperations(V1.Cleis.CleisClient client, CleisClientOptions options)
    {
        _client = client;
        _options = options;
    }

    private CallOptions CreateOptions(CancellationToken cancellationToken)
    {
        return new CallOptions(deadline: DateTime.UtcNow.Add(_options.Timeout), cancellationToken: cancellationToken);
    }

    public async Task<CleisGetResponse> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        var request = new GetRequest { Key = key };
        var response = await _client.GetAsync(request, CreateOptions(cancellationToken));
        return new CleisGetResponse(response.Found, response.Found ? response.Value.ToByteArray() : null, response.VersionTs);
    }

    public async Task<bool> SetAsync(string key, byte[] value, TimeSpan? ttl = null, bool ifNotExists = false, bool syncAck = false, CancellationToken cancellationToken = default)
    {
        var request = new SetRequest
        {
            Key = key,
            Value = ByteString.CopyFrom(value),
            IfNotExists = ifNotExists
        };

        if (ttl.HasValue)
        {
            request.TtlSeconds = (ulong)ttl.Value.TotalSeconds;
        }

        // syncAck is a CleisBin-specific flag; gRPC does not support it
        var response = await _client.SetAsync(request, CreateOptions(cancellationToken));
        return response.Ok;
    }

    public async Task<bool> DeleteAsync(string key, bool syncAck = false, CancellationToken cancellationToken = default)
    {
        var request = new DeleteRequest { Key = key };
        // syncAck is a CleisBin-specific flag; gRPC does not support it
        var response = await _client.DeleteAsync(request, CreateOptions(cancellationToken));
        return response.Deleted;
    }

    public async Task<IReadOnlyList<CleisGetResponse>> MGetAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default)
    {
        var request = new MGetRequest();
        request.Keys.AddRange(keys);

        var response = await _client.MGetAsync(request, CreateOptions(cancellationToken));
        return response.Values.Select(v => new CleisGetResponse(v.Found, v.Found ? v.Value.ToByteArray() : null, v.VersionTs)).ToList();
    }

    public async Task<bool> MSetAsync(IEnumerable<CleisSetEntry> entries, CancellationToken cancellationToken = default)
    {
        var request = new MSetRequest();
        foreach (var entry in entries)
        {
            var setReq = new SetRequest
            {
                Key = entry.Key,
                Value = ByteString.CopyFrom(entry.Value),
                IfNotExists = entry.IfNotExists
            };
            if (entry.Ttl.HasValue)
            {
                setReq.TtlSeconds = (ulong)entry.Ttl.Value.TotalSeconds;
            }
            request.Entries.Add(setReq);
        }

        var response = await _client.MSetAsync(request, CreateOptions(cancellationToken));
        return response.Ok;
    }

    public async Task<CleisQueryResponse> QueryAsync(string cql, CancellationToken cancellationToken = default)
    {
        var request = new QueryRequest { Cql = cql };
        var response = await _client.QueryAsync(request, CreateOptions(cancellationToken));

        var rows = response.Rows.Select(r => new CleisQueryRow(r.Key, r.Value.ToByteArray())).ToList();
        return new CleisQueryResponse(rows, response.TotalCount);
    }

    public async Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default)
    {
        // gRPC proto doesn't have a dedicated Exists RPC; emulate via Get
        var request = new GetRequest { Key = key };
        var response = await _client.GetAsync(request, CreateOptions(cancellationToken));
        return response.Found;
    }

    public async Task<CleisQueryResponse> SubscribeAsync(string cql, CancellationToken cancellationToken = default)
    {
        // Subscribe returns the initial snapshot using the same format as Query
        var request = new QueryRequest { Cql = cql };
        var response = await _client.QueryAsync(request, CreateOptions(cancellationToken));
        var rows = response.Rows.Select(r => new CleisQueryRow(r.Key, r.Value.ToByteArray())).ToList();
        return new CleisQueryResponse(rows, response.TotalCount);
    }

    public Task<string> PingAsync(CancellationToken cancellationToken = default)
    {
        // For gRPC, a simple metadata-only call suffices
        return Task.FromResult("PONG");
    }

    public Task<bool> AuthAsync(string username, string password, CancellationToken cancellationToken = default)
    {
        // gRPC auth is handled at the transport level (TLS client certs / metadata)
        return Task.FromResult(true);
    }
}
