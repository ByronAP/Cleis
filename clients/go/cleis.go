// Package cleis provides a Go client for the Cleis distributed key-value store.
//
// It supports three transports:
//   - CleisBin/TCP: Native binary protocol for sub-millisecond latency (default)
//   - gRPC/HTTP2: Universal compatibility, load-balancer friendly
//   - gRPC/QUIC: gRPC over HTTP/3 for WAN and mobile
//
// Quick start:
//
//	client, err := cleis.Dial("127.0.0.1:6380")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer client.Close()
//
//	err = client.Set(ctx, "user:1", []byte("alice"), 0)
//	val, err := client.Get(ctx, "user:1")
package cleis

// Transport selects the wire protocol.
type Transport int

const (
	// TransportCleisBin uses the native binary protocol over TCP (default).
	TransportCleisBin Transport = iota
	// TransportGRPC uses gRPC over HTTP/2.
	TransportGRPC
	// TransportQUIC uses gRPC over HTTP/3 (QUIC).
	TransportQUIC
)

// Options configures the Cleis client connection.
type Options struct {
	// Transport selects the wire protocol (default: TransportCleisBin).
	Transport Transport
	// UseTLS enables TLS encryption (default: true).
	UseTLS bool
	// TimeoutMs is the default operation timeout in milliseconds (default: 30000).
	TimeoutMs int
}

// DefaultOptions returns sensible defaults.
func DefaultOptions() Options {
	return Options{
		Transport: TransportCleisBin,
		UseTLS:    true,
		TimeoutMs: 30000,
	}
}
