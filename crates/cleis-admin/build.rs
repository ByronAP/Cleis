/// Build script for the `cleis-admin` crate.
///
/// Compiles `.proto` files into Rust types and tonic gRPC service
/// stubs (both client and server) using `tonic-build`.
///
/// Proto files compiled:
/// - `cluster.proto`  -- internal cluster communication (Raft, replication, shard migration)
/// - `admin.proto`    -- administrative monitoring and management APIs
fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Proto files live at the workspace root (`proto/`) so all clients
    // (Rust, .NET, Go, Python, etc.) share a single source of truth.
    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent() // crates/
        .and_then(|p| p.parent()) // repo root
        .expect("could not find workspace root");
    let proto_dir = workspace_root.join("proto");

    let proto_files: Vec<std::path::PathBuf> = vec![
        proto_dir.join("cluster.proto"),
        proto_dir.join("admin.proto"),
    ];

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&proto_files, &[&proto_dir])?;

    // Re-run the build script if any proto file changes.
    for proto in &proto_files {
        println!("cargo:rerun-if-changed={}", proto.display());
    }

    Ok(())
}
