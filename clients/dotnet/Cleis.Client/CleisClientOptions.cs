// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

namespace Cleis.Client;

/// <summary>
/// Configuration options for a Cleis client connection.
/// </summary>
public record CleisClientOptions
{
    public required Uri Endpoint { get; init; }
    public bool UseTls { get; init; } = true;
    public string Transport { get; init; } = "QUIC"; // Primary transport is QUIC, fallback to gRPC
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);
}
