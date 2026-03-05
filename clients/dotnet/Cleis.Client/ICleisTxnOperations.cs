// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Cleis.Client;

public class TxnExecOp
{
    public string Op { get; set; } = string.Empty;
    public string Key { get; set; } = string.Empty;
    public byte[]? Value { get; set; }
    public ulong? TtlSeconds { get; set; }
}

public class TxnExecOpResult
{
    public uint Index { get; set; }
    public bool Ok { get; set; }
    public string? Error { get; set; }
}

public class TxnExecResponse
{
    public ulong CommitTs { get; set; }
    public bool Ok { get; set; }
    public IReadOnlyList<TxnExecOpResult> Results { get; set; } = System.Array.Empty<TxnExecOpResult>();
}

/// <summary>
/// Factory for beginning transactions on the Cleis cluster.
/// </summary>
public interface ICleisTxnOperations
{
    Task<CleisTransaction> BeginAsync(TimeSpan? timeout = null, CancellationToken cancellationToken = default);
    Task<TxnExecResponse> ExecAsync(IEnumerable<TxnExecOp> ops, string? onError = null, CancellationToken cancellationToken = default);
}
