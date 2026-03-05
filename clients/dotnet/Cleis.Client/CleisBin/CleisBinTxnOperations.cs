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
/// ICleisTxnOperations implementation using the CleisBin binary protocol.
/// </summary>
internal class CleisBinTxnOperations : ICleisTxnOperations
{
    private readonly CleisBinConnection _conn;

    public CleisBinTxnOperations(CleisBinConnection conn)
    {
        _conn = conn;
    }

    public async Task<CleisTransaction> BeginAsync(TimeSpan? timeout = null, CancellationToken cancellationToken = default)
    {
        var request = new TxnBeginRequestDto();
        if (timeout.HasValue)
            request.timeout_ms = (ulong)timeout.Value.TotalMilliseconds;

        var payload = MessagePackSerializer.Serialize(request, CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnBegin, payload, ct: cancellationToken);

        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        var result = MessagePackSerializer.Deserialize<TxnBeginResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return new CleisBinTransaction(result.txn_id, _conn);
    }

    public async Task<TxnExecResponse> ExecAsync(IEnumerable<TxnExecOp> ops, string? onError = null, CancellationToken cancellationToken = default)
    {
        var request = new TxnExecRequestDto
        {
            ops = ops.Select(o => new TxnExecOpDto
            {
                op = o.Op,
                key = o.Key,
                value = o.Value,
                ttl_seconds = o.TtlSeconds
            }).ToList(),
            on_error = onError
        };

        var payload = MessagePackSerializer.Serialize(request, CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnExec, payload, ct: cancellationToken);

        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        var result = MessagePackSerializer.Deserialize<TxnExecResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return new TxnExecResponse
        {
            CommitTs = result.commit_ts,
            Ok = result.ok,
            Results = result.results?.Select(r => new TxnExecOpResult
            {
                Index = r.index,
                Ok = r.ok,
                Error = r.error
            }).ToList() ?? new List<TxnExecOpResult>()
        };
    }
}

/// <summary>
/// A transaction backed by the CleisBin protocol.
/// </summary>
internal class CleisBinTransaction : CleisTransaction
{
    private readonly CleisBinConnection _conn;

    internal CleisBinTransaction(ulong txnId, CleisBinConnection conn)
        : base(txnId)
    {
        _conn = conn;
    }

    protected override async Task<CleisGetResponse> DoGetAsync(string key, CancellationToken ct)
    {
        var payload = MessagePackSerializer.Serialize(new KeyRequestDto { key = key }, CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnGet, payload, TxnId, ct: ct);

        if (resp.Code == ResponseCode.NotFound)
            return new CleisGetResponse(false, null, 0);
        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        // Server sends raw value bytes directly as payload
        return new CleisGetResponse(true, resp.Payload.ToArray(), 0);
    }

    protected override async Task<bool> DoSetAsync(string key, byte[] value, TimeSpan? ttl, CancellationToken ct)
    {
        var request = new SetRequestDto { key = key, value = value };
        if (ttl.HasValue)
            request.ttl_seconds = (ulong)ttl.Value.TotalSeconds;

        var payload = MessagePackSerializer.Serialize(request, CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnSet, payload, TxnId, ct: ct);

        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        var result = MessagePackSerializer.Deserialize<OkResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return result.ok;
    }

    protected override async Task<bool> DoDeleteAsync(string key, CancellationToken ct)
    {
        var payload = MessagePackSerializer.Serialize(new KeyRequestDto { key = key }, CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnDelete, payload, TxnId, ct: ct);

        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        var result = MessagePackSerializer.Deserialize<DeleteResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return result.deleted;
    }

    protected override async Task<ulong> DoCommitAsync(CancellationToken ct)
    {
        var payload = MessagePackSerializer.Serialize(new EmptyRequestDto(), CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnCommit, payload, TxnId, ct: ct);

        if (resp.Code != ResponseCode.Ok)
        {
            string? detail = null;
            try
            {
                var err = MessagePackSerializer.Deserialize<ErrorResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
                detail = err?.error;
            }
            catch { }
            throw CleisServerException.FromCode(resp.Code, detail);
        }

        var result = MessagePackSerializer.Deserialize<TxnCommitResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return result.commit_ts;
    }

    protected override async Task<bool> DoAbortAsync(CancellationToken ct)
    {
        var payload = MessagePackSerializer.Serialize(new EmptyRequestDto(), CleisBinKvOperations.MsgPackOpts);
        var resp = await _conn.RequestAsync(CommandCode.TxnAbort, payload, TxnId, ct: ct);

        if (resp.Code != ResponseCode.Ok)
            throw CleisServerException.FromCode(resp.Code);

        var result = MessagePackSerializer.Deserialize<OkResponseDto>(resp.Payload, CleisBinKvOperations.MsgPackOpts);
        return result.ok;
    }
}

// ── MessagePack DTOs (snake_case to match rmp_serde wire format) ────

[MessagePackObject(true)]
internal class TxnBeginRequestDto
{
    public ulong? timeout_ms { get; set; }
}

[MessagePackObject(true)]
internal class TxnBeginResponseDto
{
    public ulong txn_id { get; set; }
}

[MessagePackObject(true)]
internal class TxnCommitResponseDto
{
    public ulong commit_ts { get; set; }
}

[MessagePackObject(true)]
internal class TxnExecOpDto
{
    public string op { get; set; } = "";
    public string key { get; set; } = "";
    public byte[]? value { get; set; }
    public ulong? ttl_seconds { get; set; }
}

[MessagePackObject(true)]
internal class TxnExecRequestDto
{
    public List<TxnExecOpDto> ops { get; set; } = new();
    public string? on_error { get; set; }
}

[MessagePackObject(true)]
internal class TxnExecOpResultDto
{
    public uint index { get; set; }
    public bool ok { get; set; }
    public string? error { get; set; }
}

[MessagePackObject(true)]
internal class TxnExecResponseDto
{
    public ulong commit_ts { get; set; }
    public bool ok { get; set; }
    public List<TxnExecOpResultDto> results { get; set; } = new();
}
