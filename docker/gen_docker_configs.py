#!/usr/bin/env python3
"""
Cleis Docker Configuration Generator
=====================================
Generates all Docker-related configuration files for Cleis deployments:

  - Dockerfile (multi-stage build)
  - docker-compose.yml (single node)
  - docker-compose.swarm.{async,strict,acid}.yml (6-node cluster variants)
  - TOML configuration files for each node and sync mode

Port assignment scheme for cluster nodes:
  Node N gets host port base = (N - 1 + FIRST_NODE_PORT_MULTIPLIER) * 1000 + PORT_OFFSET
  e.g., node1=6380, node2=7380, node3=8380, node4=9380, node5=10380, node6=11380

Usage:
  python gen_docker_configs.py
"""

import os

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Number of nodes in a swarm cluster
SWARM_NODE_COUNT = 6

# Cleis network ports (inside the container)
CLEISBIN_PORT = 6380       # CleisBin protocol (TCP + QUIC/UDP)
GRPC_PORT = 6381           # gRPC API
ADMIN_PORT = 6382          # Admin dashboard and Prometheus metrics
GOSSIP_PORT = 6383         # SWIM gossip protocol (UDP)
RAFT_PORT = 6390           # Raft consensus (TCP)

# Host port mapping parameters
# Node N's host base port = (N - 1 + FIRST_NODE_MULTIPLIER) * 1000 + PORT_OFFSET
FIRST_NODE_MULTIPLIER = 6  # First node starts at 6xxx
PORT_OFFSET = 380          # Base offset within the thousands range

# Available synchronization modes for cluster deployments
SYNC_MODES = ["async", "strict", "acid"]


# ---------------------------------------------------------------------------
# File utilities
# ---------------------------------------------------------------------------

def create_file(path: str, content: str) -> None:
    """Write content to a file, creating parent directories as needed."""
    dir_name = os.path.dirname(path)
    if dir_name:
        os.makedirs(dir_name, exist_ok=True)
    with open(path, "w", newline="\n") as f:
        f.write(content)


# ---------------------------------------------------------------------------
# TOML configuration generation
# ---------------------------------------------------------------------------

def generate_node_toml(mode: str, node_id: int, is_swarm: bool = True) -> str:
    """
    Generate a Cleis TOML configuration file for a single node.

    Args:
        mode: Synchronization mode ("async", "strict", or "acid").
        node_id: Numeric node identifier (1-based).
        is_swarm: True for cluster mode, False for single-node mode.

    Returns:
        TOML configuration string.
    """
    peers = ", ".join(
        f'"node{i}:{RAFT_PORT}"' for i in range(1, SWARM_NODE_COUNT + 1)
    )

    config = f"""[server]
bind_address = "0.0.0.0"

[cluster]
node_id = {node_id}
"""
    if is_swarm:
        config += f"""mode = "swarm"
default_sync = "{mode}"
peer_nodes = [
    {peers}
]
"""
    else:
        config += 'mode = "single"\n'

    return config


# ---------------------------------------------------------------------------
# Docker Compose generation
# ---------------------------------------------------------------------------

def generate_compose_single() -> str:
    """Generate docker-compose.yml for a single-node deployment."""
    return f"""services:
  cleis:
    build: ..
    ports:
      - "{CLEISBIN_PORT}:{CLEISBIN_PORT}" # CleisBin / QUIC / TCP
      - "{GRPC_PORT}:{GRPC_PORT}" # gRPC
      - "{ADMIN_PORT}:{ADMIN_PORT}" # Admin Dashboard & Metrics
    volumes:
      - ./configs/single/node1.toml:/config/cleis.toml:ro
    command: ["--config", "/config/cleis.toml"]
"""


def host_port_base(node_index: int) -> int:
    """
    Calculate the host port base for a given node (1-indexed).

    Examples: node1 -> 6380, node2 -> 7380, ... node6 -> 11380
    """
    return (node_index - 1 + FIRST_NODE_MULTIPLIER) * 1000 + PORT_OFFSET


def generate_compose_swarm(mode: str) -> str:
    """
    Generate a docker-compose file for a 6-node swarm cluster.

    Args:
        mode: Synchronization mode ("async", "strict", or "acid").

    Returns:
        Complete docker-compose YAML string.
    """
    compose = "services:\n"

    for i in range(1, SWARM_NODE_COUNT + 1):
        base = host_port_base(i)
        grpc = base + 1       # e.g., 6381, 7381, 8381, ...
        admin = base + 2      # e.g., 6382, 7382, 8382, ...

        compose += f"""  node{i}:
    image: cleis-local
    build: ..
    ports:
      - "{base}:{CLEISBIN_PORT}/tcp"
      - "{base}:{CLEISBIN_PORT}/udp"
      - "{grpc}:{GRPC_PORT}/tcp"
      - "{admin}:{ADMIN_PORT}/tcp"
    volumes:
      - ./configs/swarm-{mode}/node{i}.toml:/config/cleis.toml:ro
    command: ["--config", "/config/cleis.toml"]

"""

    return compose


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    """Generate all Docker and TOML configuration files."""

    # Single-node TOML config
    create_file(
        "configs/single/node1.toml",
        generate_node_toml("async", node_id=1, is_swarm=False),
    )

    # Swarm TOML configs (one per node per sync mode)
    for mode in SYNC_MODES:
        for i in range(1, SWARM_NODE_COUNT + 1):
            create_file(
                f"configs/swarm-{mode}/node{i}.toml",
                generate_node_toml(mode, node_id=i, is_swarm=True),
            )

    # Docker Compose files
    create_file("docker-compose.yml", generate_compose_single())
    for mode in SYNC_MODES:
        create_file(
            f"docker-compose.swarm.{mode}.yml",
            generate_compose_swarm(mode),
        )

    print("Successfully generated TOML configs and docker-compose files.")
    print(f"  - configs/single/node1.toml")
    for mode in SYNC_MODES:
        print(f"  - configs/swarm-{mode}/node[1-{SWARM_NODE_COUNT}].toml")
    print(f"  - docker-compose.yml")
    for mode in SYNC_MODES:
        print(f"  - docker-compose.swarm.{mode}.yml")


if __name__ == "__main__":
    main()
