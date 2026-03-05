// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;

namespace Cleis.Client.CleisBin;

/// <summary>
/// Thrown when the CleisBin protocol encounters an error (bad magic, version mismatch, etc.).
/// </summary>
public class CleisProtocolException : Exception
{
    public CleisProtocolException(string message) : base(message) { }
    public CleisProtocolException(string message, Exception inner) : base(message, inner) { }
}

/// <summary>
/// Thrown when the server returns a non-Ok response code for an operation.
/// </summary>
public class CleisServerException : Exception
{
    public ushort ResponseCode { get; }

    public CleisServerException(ushort responseCode, string message)
        : base(message)
    {
        ResponseCode = responseCode;
    }

    public static CleisServerException FromCode(ushort code, string? detail = null)
    {
        var name = code switch
        {
            CleisBin.ResponseCode.NotFound         => "NotFound",
            CleisBin.ResponseCode.TxnConflict      => "TxnConflict",
            CleisBin.ResponseCode.Expired          => "Expired",
            CleisBin.ResponseCode.AlreadyExists    => "AlreadyExists",
            CleisBin.ResponseCode.AuthRequired     => "AuthRequired",
            CleisBin.ResponseCode.AuthFailed       => "AuthFailed",
            CleisBin.ResponseCode.PermissionDenied => "PermissionDenied",
            CleisBin.ResponseCode.BadRequest       => "BadRequest",
            CleisBin.ResponseCode.SyntaxError      => "SyntaxError",
            CleisBin.ResponseCode.ServerBusy       => "ServerBusy",
            CleisBin.ResponseCode.InternalError    => "InternalError",
            _ => $"Unknown(0x{code:X4})",
        };

        var msg = detail != null ? $"{name}: {detail}" : name;
        return new CleisServerException(code, msg);
    }
}
