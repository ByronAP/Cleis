// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using MessagePack;

namespace Cleis.Client.CleisBin;

/// <summary>
/// ICleisAdminOperations implementation using the CleisBin binary protocol.
/// </summary>
internal class CleisBinAdminOperations : ICleisAdminOperations
{
    private readonly CleisBinConnection _conn;

    public CleisBinAdminOperations(CleisBinConnection conn)
    {
        _conn = conn;
    }

    public async Task<CleisNodeInfo> NodeInfoAsync(CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new EmptyRequestDto(), CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Info, payload, ct: cancellationToken);
        EnsureOk(resp);
        var data = MessagePackSerializer.Deserialize<NodeInfoDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return new CleisNodeInfo(
            0, data.version ?? "", data.uptime_seconds, data.connected_clients,
            data.used_memory_bytes, data.max_memory_bytes, 0, data.total_commands_processed);
    }

    public async Task<CleisClusterInfo> ClusterInfoAsync(CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new EmptyRequestDto(), CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.ClusterInfo, payload, ct: cancellationToken);
        EnsureOk(resp);
        var data = MessagePackSerializer.Deserialize<ClusterInfoDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        var nodes = (data.nodes ?? Array.Empty<ClusterNodeDto>())
            .Select(n => new CleisClusterNodeInfo(n.node_id, n.address ?? "", n.state ?? ""))
            .ToList();
        return new CleisClusterInfo(data.node_count, 0, nodes);
    }

    public Task<CleisShardMap> ShardMapAsync(CancellationToken cancellationToken = default)
    {
        // ShardMap is only available via the admin gRPC service; CleisBin doesn't have a dedicated command.
        return Task.FromResult(new CleisShardMap(0, Array.Empty<CleisShardAssignment>()));
    }

    public Task<IReadOnlyList<CleisSlowLogEntry>> SlowLogAsync(uint count = 10, CancellationToken cancellationToken = default)
    {
        // SlowLog is only available via the admin gRPC service.
        return Task.FromResult<IReadOnlyList<CleisSlowLogEntry>>(Array.Empty<CleisSlowLogEntry>());
    }

    public Task<bool> TriggerSnapshotAsync(CancellationToken cancellationToken = default)
    {
        // TriggerSnapshot is only available via the admin gRPC service.
        return Task.FromResult(false);
    }

    public Task<IReadOnlyList<CleisIndexInfo>> IndexListAsync(string collection, CancellationToken cancellationToken = default)
    {
        // IndexList is only available via the admin gRPC service or CQL.
        return Task.FromResult<IReadOnlyList<CleisIndexInfo>>(Array.Empty<CleisIndexInfo>());
    }

    private static void EnsureOk(Frame resp)
    {
        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);
    }
}

// ── MessagePack DTOs for admin commands (snake_case for rmp_serde) ───

[MessagePackObject(true)]
internal class NodeInfoDto
{
    public string? version { get; set; }
    public ulong uptime_seconds { get; set; }
    public ulong connected_clients { get; set; }
    public ulong used_memory_bytes { get; set; }
    public ulong max_memory_bytes { get; set; }
    public ulong total_commands_processed { get; set; }
    public ulong shard_count { get; set; }
}

[MessagePackObject(true)]
internal class ClusterInfoDto
{
    public ulong node_count { get; set; }
    public ClusterNodeDto[]? nodes { get; set; }
}

[MessagePackObject(true)]
internal class ClusterNodeDto
{
    public ulong node_id { get; set; }
    public string? address { get; set; }
    public string? state { get; set; }
}
