// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client.CleisBin;

/// <summary>
/// CleisBin wire protocol frame. Matches the 20-byte header format exactly:
///   Offset 0:  Magic (0xC1E1 LE)
///   Offset 2:  Version (0x01)
///   Offset 3:  Flags
///   Offset 4:  Correlation ID (u64 LE)
///   Offset 12: Code (u16 LE)
///   Offset 14: Reserved (0x0000)
///   Offset 16: Payload length (u32 LE)
///   Offset 20: Payload bytes
/// </summary>
internal class Frame
{
    public const ushort Magic = 0xC1E1;
    public const byte ProtocolVersion = 0x01;
    public const int HeaderSize = 20;

    public ulong CorrelationId { get; init; }
    public FrameFlags Flags { get; init; }
    public ushort Code { get; init; }
    public ulong? TxnId { get; init; }
    public byte[] Payload { get; init; } = Array.Empty<byte>();

    /// <summary>
    /// Write this frame to a stream.
    /// </summary>
    public async Task WriteAsync(Stream stream, CancellationToken ct = default)
    {
        var flags = Flags;
        using var body = new MemoryStream();

        // Prepend TxnId if present
        if (TxnId.HasValue)
        {
            flags |= FrameFlags.Txn;
            var txnBytes = new byte[8];
            BinaryPrimitives.WriteUInt64LittleEndian(txnBytes, TxnId.Value);
            body.Write(txnBytes, 0, 8);
        }

        body.Write(Payload, 0, Payload.Length);

        var payloadLen = (uint)body.Length;
        var header = new byte[HeaderSize];
        BinaryPrimitives.WriteUInt16LittleEndian(header.AsSpan(0), Magic);
        header[2] = ProtocolVersion;
        header[3] = (byte)flags;
        BinaryPrimitives.WriteUInt64LittleEndian(header.AsSpan(4), CorrelationId);
        BinaryPrimitives.WriteUInt16LittleEndian(header.AsSpan(12), Code);
        // header[14..15] reserved = 0x0000
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(16), payloadLen);

        await stream.WriteAsync(header, ct);
        body.Position = 0;
        await body.CopyToAsync(stream, ct);
        await stream.FlushAsync(ct);
    }

    /// <summary>
    /// Read a frame from a stream.
    /// </summary>
    public static async Task<Frame> ReadAsync(Stream stream, CancellationToken ct = default)
    {
        var header = new byte[HeaderSize];
        await ReadExactAsync(stream, header, ct);

        var magic = BinaryPrimitives.ReadUInt16LittleEndian(header.AsSpan(0));
        if (magic != Magic)
            throw new CleisProtocolException($"Bad magic: 0x{magic:X4}, expected 0xC1E1");

        var version = header[2];
        if (version != ProtocolVersion)
            throw new CleisProtocolException($"Unsupported protocol version: {version}");

        var flags = (FrameFlags)header[3];
        var correlationId = BinaryPrimitives.ReadUInt64LittleEndian(header.AsSpan(4));
        var code = BinaryPrimitives.ReadUInt16LittleEndian(header.AsSpan(12));
        var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(16));

        var rawPayload = new byte[payloadLen];
        if (payloadLen > 0)
            await ReadExactAsync(stream, rawPayload, ct);

        // Extract TxnId if FLAG_TXN is set
        ulong? txnId = null;
        ReadOnlyMemory<byte> payload = rawPayload;
        if (flags.HasFlag(FrameFlags.Txn) && rawPayload.Length >= 8)
        {
            txnId = BinaryPrimitives.ReadUInt64LittleEndian(rawPayload.AsSpan(0, 8));
            payload = rawPayload.AsMemory(8);
        }

        return new Frame
        {
            CorrelationId = correlationId,
            Flags = flags,
            Code = code,
            TxnId = txnId,
            Payload = payload.ToArray(),
        };
    }

    private static async Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        int offset = 0;
        while (offset < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), ct);
            if (read == 0)
                throw new CleisProtocolException("Unexpected end of stream while reading frame");
            offset += read;
        }
    }
}

[Flags]
internal enum FrameFlags : byte
{
    None     = 0x00,
    Stream   = 0x01,
    Compress = 0x02,
    Txn      = 0x04,
    Last     = 0x08,
    SyncAck  = 0x10,
}

/// <summary>
/// CleisBin command codes (request direction).
/// </summary>
internal static class CommandCode
{
    public const ushort Get          = 0x0001;
    public const ushort Set          = 0x0002;
    public const ushort Delete       = 0x0003;
    public const ushort Exists       = 0x0004;
    public const ushort MGet         = 0x0010;
    public const ushort MSet         = 0x0011;
    public const ushort TxnBegin     = 0x0020;
    public const ushort TxnCommit    = 0x0021;
    public const ushort TxnAbort     = 0x0022;
    public const ushort TxnGet       = 0x0023;
    public const ushort TxnSet       = 0x0024;
    public const ushort TxnDelete    = 0x0025;
    public const ushort TxnExec      = 0x0026;
    public const ushort Query        = 0x0030;
    public const ushort Subscribe    = 0x0031;
    public const ushort Unsubscribe  = 0x0032;
    public const ushort Ping         = 0x00F0;
    public const ushort Info         = 0x00F1;
    public const ushort Auth         = 0x00F2;
    public const ushort ClusterInfo  = 0x00F3;
}

/// <summary>
/// CleisBin response codes.
/// </summary>
internal static class ResponseCode
{
    public const ushort Ok               = 0x0000;
    public const ushort NotFound         = 0x0001;
    public const ushort TxnConflict      = 0x0002;
    public const ushort Expired          = 0x0003;
    public const ushort AlreadyExists    = 0x0004;
    public const ushort AuthRequired     = 0x0010;
    public const ushort AuthFailed       = 0x0011;
    public const ushort PermissionDenied = 0x0012;
    public const ushort BadRequest       = 0x0020;
    public const ushort SyntaxError      = 0x0021;
    public const ushort ServerBusy       = 0x00FE;
    public const ushort InternalError    = 0x00FF;
}
