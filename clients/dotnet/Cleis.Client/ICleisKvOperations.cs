// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client;

/// <summary>
/// Key-Value and query operations for the Cleis cluster.
/// </summary>
public interface ICleisKvOperations
{
    Task<CleisGetResponse> GetAsync(string key, CancellationToken cancellationToken = default);
    Task<bool> SetAsync(string key, byte[] value, TimeSpan? ttl = null, bool ifNotExists = false, bool syncAck = false, CancellationToken cancellationToken = default);
    Task<bool> DeleteAsync(string key, bool syncAck = false, CancellationToken cancellationToken = default);
    Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default);
    
    Task<IReadOnlyList<CleisGetResponse>> MGetAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default);
    Task<bool> MSetAsync(IEnumerable<CleisSetEntry> entries, CancellationToken cancellationToken = default);

    Task<CleisQueryResponse> QueryAsync(string cql, CancellationToken cancellationToken = default);
    Task<CleisQueryResponse> SubscribeAsync(string cql, CancellationToken cancellationToken = default);

    Task<string> PingAsync(CancellationToken cancellationToken = default);
    Task<bool> AuthAsync(string username, string password, CancellationToken cancellationToken = default);
}

public record CleisGetResponse(bool Found, byte[]? Value, ulong VersionTs);
public record CleisSetEntry(string Key, byte[] Value, TimeSpan? Ttl = null, bool IfNotExists = false);
public record CleisQueryResponse(IReadOnlyList<CleisQueryRow> Rows, ulong TotalCount);
public record CleisQueryRow(string Key, byte[] Value);

