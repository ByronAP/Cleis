# Security Policy

## Supported Versions

| Version | Supported          |
| ------- | ------------------ |
| 0.1.x   | :white_check_mark: |

## Reporting a Vulnerability

If you discover a security vulnerability in Cleis, please report it responsibly:

1. **Do not** open a public GitHub issue for security vulnerabilities
2. Use [GitHub's private vulnerability reporting](https://github.com/byronap/cleis/security/advisories/new) to submit a report
3. Include steps to reproduce, if possible
4. Allow reasonable time for the issue to be addressed before public disclosure

## Security Considerations

Cleis includes several security-relevant features:

- **TLS**: All network listeners support TLS encryption (see `[tls]` config)
- **Authentication**: Password-based auth with per-user ACL rules (see `[auth]` config)
- **ACL**: Fine-grained command-level access control
- **Network isolation**: Admin and cluster ports should be bound to internal interfaces only

### Recommended Production Hardening

- Enable TLS for all client-facing and inter-node communication
- Use strong passwords and restrict ACL rules to minimum required permissions
- Bind admin port (6382) to localhost or internal network only
- Use firewall rules to restrict cluster ports to internal nodes: gRPC/Raft (6381), QUIC (6383), and swarm sync (6390)
- Run Cleis as a non-root user with minimal filesystem permissions
- Monitor the `/metrics` endpoint for anomalous patterns
