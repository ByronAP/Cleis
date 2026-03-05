// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
// See LICENSE file in the project root for full license information.

namespace Cleis.Client;

/// <summary>
/// Fluent builder for constructing <see cref="CleisClient"/> instances.
/// </summary>
public class CleisClientBuilder
{
    private Uri? _endpoint;
    private bool _useTls = true;
    private string _transport = "QUIC";
    private TimeSpan _timeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Set the server endpoint URL.
    /// </summary>
    public CleisClientBuilder WithEndpoint(string url)
    {
        _endpoint = new Uri(url);
        return this;
    }

    /// <summary>
    /// Set the server endpoint URI.
    /// </summary>
    public CleisClientBuilder WithEndpoint(Uri endpoint)
    {
        _endpoint = endpoint;
        return this;
    }

    /// <summary>
    /// Disable TLS (not recommended for production).
    /// </summary>
    public CleisClientBuilder WithoutTls()
    {
        _useTls = false;
        return this;
    }

    /// <summary>
    /// Accept self-signed TLS certificates.
    /// </summary>
    public CleisClientBuilder WithInsecureTls()
    {
        _useTls = true;
        return this;
    }

    /// <summary>
    /// Use the CleisBin binary protocol over TCP (highest performance, lowest latency).
    /// Default port: 6380.
    /// </summary>
    public CleisClientBuilder UseCleisBin()
    {
        _transport = "CleisBin";
        return this;
    }

    /// <summary>
    /// Use gRPC over HTTP/2 (universal compatibility, load-balancer friendly).
    /// Default port: 6381.
    /// </summary>
    public CleisClientBuilder UseGrpc()
    {
        _transport = "gRPC";
        return this;
    }

    /// <summary>
    /// Use gRPC over HTTP/3 (QUIC transport — ideal for WAN, mobile, connection migration).
    /// Default port: 6381.
    /// </summary>
    public CleisClientBuilder UseQuic()
    {
        _transport = "QUIC";
        return this;
    }

    /// <summary>
    /// Set the default operation timeout.
    /// </summary>
    public CleisClientBuilder WithTimeout(TimeSpan timeout)
    {
        _timeout = timeout;
        return this;
    }

    /// <summary>
    /// Build the client instance. Call <see cref="CleisClient.ConnectAsync"/> to connect.
    /// </summary>
    public CleisClient Build()
    {
        if (_endpoint == null)
            throw new InvalidOperationException("Endpoint must be configured before building the client.");

        var options = new CleisClientOptions
        {
            Endpoint = _endpoint,
            UseTls = _useTls,
            Transport = _transport,
            Timeout = _timeout
        };

        return new CleisClient(options);
    }

    // Keep the old method name as a compatibility alias.
    [Obsolete("Use UseGrpc() instead")]
    public CleisClientBuilder PreferGrpcTransport() => UseGrpc();
}
