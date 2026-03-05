// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

using System.Threading.Tasks;

namespace Cleis.Client;

/// <summary>
/// Defines the core connection and operations for the Cleis client.
/// </summary>
public interface ICleisConnection : IDisposable
{
    // Connection Management
    Task ConnectAsync(CancellationToken cancellationToken = default);
    Task CloseAsync();

    // The namespaces below will be added as we implement the wrappers
    ICleisKvOperations Kv { get; }
    ICleisTxnOperations Txn { get; }
    ICleisAdminOperations Admin { get; }
}
