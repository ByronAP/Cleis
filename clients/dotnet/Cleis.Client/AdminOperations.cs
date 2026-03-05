// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Cleis.Admin.V1;
using Grpc.Core;

namespace Cleis.Client;

internal class AdminOperations : ICleisAdminOperations
{
    private readonly Cleis.Admin.V1.Admin.AdminClient _client;
    private readonly CleisClientOptions _options;

    public AdminOperations(Cleis.Admin.V1.Admin.AdminClient client, CleisClientOptions options)
    {
        _client = client;
        _options = options;
    }

    private CallOptions CreateOptions(CancellationToken cancellationToken)
    {
        return new CallOptions(deadline: DateTime.UtcNow.Add(_options.Timeout), cancellationToken: cancellationToken);
    }

    public async Task<CleisNodeInfo> NodeInfoAsync(CancellationToken cancellationToken = default)
    {
        var response = await _client.NodeInfoAsync(new NodeInfoRequest(), CreateOptions(cancellationToken));
        return new CleisNodeInfo(
            response.NodeId, response.Version, response.UptimeSeconds, response.ConnectedClients,
            response.UsedMemoryBytes, response.MaxMemoryBytes, response.TotalKeys, response.TotalCommandsProcessed);
    }

    public async Task<CleisClusterInfo> ClusterInfoAsync(CancellationToken cancellationToken = default)
    {
        var response = await _client.ClusterInfoAsync(new ClusterInfoRequest(), CreateOptions(cancellationToken));
        var nodes = response.Nodes.Select(n => new CleisClusterNodeInfo(n.NodeId, n.Address, n.State)).ToList();
        return new CleisClusterInfo(response.NodeCount, response.ShardMapVersion, nodes);
    }

    public async Task<CleisShardMap> ShardMapAsync(CancellationToken cancellationToken = default)
    {
        var response = await _client.ShardMapAsync(new ShardMapRequest(), CreateOptions(cancellationToken));
        var assignments = response.Assignments.Select(a => new CleisShardAssignment(a.ShardId, a.PrimaryNode, a.ReplicaNodes.ToList())).ToList();
        return new CleisShardMap(response.Version, assignments);
    }

    public async Task<IReadOnlyList<CleisSlowLogEntry>> SlowLogAsync(uint count = 10, CancellationToken cancellationToken = default)
    {
        var request = new SlowLogRequest { Count = count };
        var response = await _client.SlowLogAsync(request, CreateOptions(cancellationToken));
        return response.Entries.Select(e => new CleisSlowLogEntry(e.Id, e.Timestamp, e.DurationUs, e.Command)).ToList();
    }

    public async Task<bool> TriggerSnapshotAsync(CancellationToken cancellationToken = default)
    {
        var response = await _client.TriggerSnapshotAsync(new TriggerSnapshotRequest(), CreateOptions(cancellationToken));
        return response.Ok;
    }

    public async Task<IReadOnlyList<CleisIndexInfo>> IndexListAsync(string collection, CancellationToken cancellationToken = default)
    {
        var request = new IndexListRequest { Collection = collection };
        var response = await _client.IndexListAsync(request, CreateOptions(cancellationToken));
        return response.Indexes.Select(i => new CleisIndexInfo(i.Name, i.Collection, i.FieldPath, i.IndexType, i.EstimatedKeys)).ToList();
    }
}
