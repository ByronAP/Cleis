// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client;

/// <summary>
/// Administration and informational operations for the Cleis cluster.
/// </summary>
public interface ICleisAdminOperations
{
    Task<CleisNodeInfo> NodeInfoAsync(CancellationToken cancellationToken = default);
    Task<CleisClusterInfo> ClusterInfoAsync(CancellationToken cancellationToken = default);
    Task<CleisShardMap> ShardMapAsync(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<CleisSlowLogEntry>> SlowLogAsync(uint count = 10, CancellationToken cancellationToken = default);
    Task<bool> TriggerSnapshotAsync(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<CleisIndexInfo>> IndexListAsync(string collection, CancellationToken cancellationToken = default);
}

public record CleisNodeInfo(ulong NodeId, string Version, ulong UptimeSeconds, ulong ConnectedClients, ulong UsedMemoryBytes, ulong MaxMemoryBytes, ulong TotalKeys, ulong TotalCommandsProcessed);
public record CleisClusterInfo(ulong NodeCount, ulong ShardMapVersion, IReadOnlyList<CleisClusterNodeInfo> Nodes);
public record CleisClusterNodeInfo(ulong NodeId, string Address, string State);
public record CleisShardMap(ulong Version, IReadOnlyList<CleisShardAssignment> Assignments);
public record CleisShardAssignment(uint ShardId, ulong PrimaryNode, IReadOnlyList<ulong> ReplicaNodes);
public record CleisSlowLogEntry(ulong Id, ulong Timestamp, ulong DurationUs, string Command);
public record CleisIndexInfo(string Name, string Collection, string FieldPath, string IndexType, ulong EstimatedKeys);
