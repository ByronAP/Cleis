# =============================================================================
# Cleis Docker Buildx Bake File
# =============================================================================
# Build all image variants in a single command:
#
#   docker buildx bake                  # build slim + debug (default)
#   docker buildx bake slim             # build only slim
#   docker buildx bake --push           # build and push to registry
#
# Override registry/version:
#   REGISTRY=docker.io/myorg VERSION=1.0.0 docker buildx bake --push
# =============================================================================

variable "REGISTRY" {
  default = "ghcr.io/cleis"
}

variable "VERSION" {
  default = "latest"
}

# ---------------------------------------------------------------------------
# Build all variants
# ---------------------------------------------------------------------------
group "default" {
  targets = ["slim", "debug"]
}

# ---------------------------------------------------------------------------
# Common settings inherited by all targets
# ---------------------------------------------------------------------------
target "_common" {
  platforms = [
    "linux/amd64",
    "linux/arm64",
    "linux/arm/v7",
  ]
  labels = {
    "org.opencontainers.image.source"      = "https://github.com/cleis/cleis"
    "org.opencontainers.image.description"  = "Cleis — High-performance in-memory key-value store"
    "org.opencontainers.image.licenses"     = "MIT"
  }
}

# ---------------------------------------------------------------------------
# Slim: scratch-based, production image (~10–15 MB)
# ---------------------------------------------------------------------------
target "slim" {
  inherits   = ["_common"]
  dockerfile = "Dockerfile.slim"
  tags = [
    "${REGISTRY}/cleis:${VERSION}",
    "${REGISTRY}/cleis:slim",
  ]
}

# ---------------------------------------------------------------------------
# Debug: Alpine-based, includes shell + curl (~15–20 MB)
# ---------------------------------------------------------------------------
target "debug" {
  inherits   = ["_common"]
  dockerfile = "Dockerfile.debug"
  tags = [
    "${REGISTRY}/cleis:debug",
  ]
}
