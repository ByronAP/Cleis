// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using MessagePack;
using MessagePack.Resolvers;

namespace Cleis.Client.CleisBin;

/// <summary>
/// ICleisKvOperations implementation using the CleisBin binary protocol.
/// </summary>
internal class CleisBinKvOperations : ICleisKvOperations
{
    private readonly CleisBinConnection _conn;

    /// <summary>
    /// Standard options — DTOs use [MessagePackObject(true)] to serialize
    /// properties by name (matching rmp_serde snake_case on the server side).
    /// </summary>
    internal static readonly MessagePackSerializerOptions MsgPackOpts =
        MessagePackSerializerOptions.Standard;

    public CleisBinKvOperations(CleisBinConnection conn)
    {
        _conn = conn;
    }

    public async Task<CleisGetResponse> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new KeyRequestDto { key = key }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Get, payload, ct: cancellationToken);

        if (resp.Code == ResponseCode.NotFound)
            return new CleisGetResponse(false, null, 0);

        EnsureOk(resp);
        // Server sends raw value bytes directly as payload
        return new CleisGetResponse(true, resp.Payload.ToArray(), 0);
    }

    public async Task<bool> SetAsync(string key, byte[] value, TimeSpan? ttl = null, bool ifNotExists = false, bool syncAck = false, CancellationToken cancellationToken = default)
    {
        var request = new SetRequestDto { key = key, value = value, if_not_exists = ifNotExists };
        if (ttl.HasValue)
            request.ttl_seconds = (ulong)ttl.Value.TotalSeconds;

        var payload = MessagePackSerializer.Serialize(request, MsgPackOpts);
        var flags = syncAck ? FrameFlags.SyncAck : FrameFlags.None;
        var resp = await _conn.RequestAsync(CommandCode.Set, payload, flags: flags, ct: cancellationToken);

        if (resp.Code == ResponseCode.AlreadyExists)
            return false;

        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<OkResponseDto>(resp.Payload, MsgPackOpts);
        return result.ok;
    }

    public async Task<bool> DeleteAsync(string key, bool syncAck = false, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new KeyRequestDto { key = key }, MsgPackOpts);
        var flags = syncAck ? FrameFlags.SyncAck : FrameFlags.None;
        var resp = await _conn.RequestAsync(CommandCode.Delete, payload, flags: flags, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<DeleteResponseDto>(resp.Payload, MsgPackOpts);
        return result.deleted;
    }

    public async Task<IReadOnlyList<CleisGetResponse>> MGetAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new MGetRequestDto { keys = keys.ToArray() }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.MGet, payload, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<MGetResponseDto>(resp.Payload, MsgPackOpts);
        return result.values.Select(v => v == null || !v.found
            ? new CleisGetResponse(false, null, 0)
            : new CleisGetResponse(true, v.value, v.version_ts)).ToList();
    }

    public async Task<bool> MSetAsync(IEnumerable<CleisSetEntry> entries, CancellationToken cancellationToken = default)
    {
        var dtos = entries.Select(e => new SetRequestDto
        {
            key = e.Key,
            value = e.Value,
            if_not_exists = e.IfNotExists,
            ttl_seconds = e.Ttl.HasValue ? (ulong)e.Ttl.Value.TotalSeconds : 0
        }).ToArray();

        var payload = MessagePackSerializer.Serialize(new MSetRequestDto { entries = dtos }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.MSet, payload, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<OkResponseDto>(resp.Payload, MsgPackOpts);
        return result.ok;
    }

    public async Task<CleisQueryResponse> QueryAsync(string cql, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new CqlRequestDto { cql = cql }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Query, payload, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<QueryResponseDto>(resp.Payload, MsgPackOpts);
        var rows = result.rows?.Select(r => new CleisQueryRow(r.key, r.value)).ToList()
            ?? new List<CleisQueryRow>();
        return new CleisQueryResponse(rows, result.total_count);
    }

    public async Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new KeyRequestDto { key = key }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Exists, payload, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<ExistsResponseDto>(resp.Payload, MsgPackOpts);
        return result.exists;
    }

    public async Task<CleisQueryResponse> SubscribeAsync(string cql, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new CqlRequestDto { cql = cql }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Subscribe, payload, ct: cancellationToken);
        EnsureOk(resp);
        var result = MessagePackSerializer.Deserialize<QueryResponseDto>(resp.Payload, MsgPackOpts);
        var rows = result.rows?.Select(r => new CleisQueryRow(r.key, r.value)).ToList()
            ?? new List<CleisQueryRow>();
        return new CleisQueryResponse(rows, result.total_count);
    }

    public async Task<string> PingAsync(CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new EmptyRequestDto(), MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Ping, payload, ct: cancellationToken);
        EnsureOk(resp);
        try
        {
            var result = MessagePackSerializer.Deserialize<PingResponseDto>(resp.Payload, MsgPackOpts);
            return result.pong ?? "";
        }
        catch
        {
            return "PONG";
        }
    }

    public async Task<bool> AuthAsync(string username, string password, CancellationToken cancellationToken = default)
    {
        var payload = MessagePackSerializer.Serialize(new AuthRequestDto { username = username, password = password }, MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.Auth, payload, ct: cancellationToken);
        if (resp.Code == ResponseCode.AuthFailed) return false;
        EnsureOk(resp);
        return true;
    }

    private static void EnsureOk(Frame resp)
    {
        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);
    }
}

// ── MessagePack DTOs matching the server's rmp_serde output ──────────
// [MessagePackObject(true)] tells MessagePack to use property names as map keys.
// Property names MUST match the server's Rust field names exactly (snake_case).

// Request DTOs
[MessagePackObject(true)] internal class KeyRequestDto { public string key { get; set; } = ""; }
[MessagePackObject(true)] internal class CqlRequestDto { public string cql { get; set; } = ""; }
[MessagePackObject(true)] internal class EmptyRequestDto { }
[MessagePackObject(true)] internal class MGetRequestDto { public string[] keys { get; set; } = Array.Empty<string>(); }
[MessagePackObject(true)] internal class MSetRequestDto { public SetRequestDto[] entries { get; set; } = Array.Empty<SetRequestDto>(); }
[MessagePackObject(true)] internal class AuthRequestDto { public string username { get; set; } = ""; public string password { get; set; } = ""; }

[MessagePackObject(true)]
internal class SetRequestDto
{
    public string key { get; set; } = "";
    public byte[] value { get; set; } = Array.Empty<byte>();
    public ulong ttl_seconds { get; set; }
    public bool if_not_exists { get; set; }
}

// Response DTOs
[MessagePackObject(true)]
internal class GetResponseDto
{
    public bool found { get; set; }
    public byte[]? value { get; set; }
    public ulong version_ts { get; set; }
}

[MessagePackObject(true)] internal class OkResponseDto { public bool ok { get; set; } }
[MessagePackObject(true)] internal class DeleteResponseDto { public bool deleted { get; set; } }

[MessagePackObject(true)]
internal class MGetResponseDto
{
    public GetResponseDto?[] values { get; set; } = Array.Empty<GetResponseDto>();
}

[MessagePackObject(true)]
internal class QueryResponseDto
{
    public QueryRowDto[]? rows { get; set; }
    public ulong total_count { get; set; }
}

[MessagePackObject(true)]
internal class QueryRowDto
{
    public string key { get; set; } = "";
    public byte[] value { get; set; } = Array.Empty<byte>();
}

[MessagePackObject(true)] internal class ExistsResponseDto { public bool exists { get; set; } }
[MessagePackObject(true)] internal class PingResponseDto { public string? pong { get; set; } }
[MessagePackObject(true)] internal class ErrorResponseDto { public string? error { get; set; } }


