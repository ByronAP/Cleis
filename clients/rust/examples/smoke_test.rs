//! Comprehensive Cleis Rust client smoke test.
//!
//! Exercises every single method and option to verify 100% functionality.
//!
//! Usage: cargo run --example smoke_test [-- host:port]

use std::time::Duration;
use cleis_client::CleisClient;
use cleis_client::transport::Transport;

static mut PASS: u32 = 0;
static mut FAIL: u32 = 0;

fn pass(name: &str) {
    println!("  \x1b[92m✓ PASS\x1b[0m  {}", name);
    unsafe { PASS += 1; }
}

fn fail(name: &str, e: &dyn std::fmt::Display) {
    println!("  \x1b[91m✗ FAIL\x1b[0m  {}: {}", name, e);
    unsafe { FAIL += 1; }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let addr = std::env::args().nth(1).unwrap_or_else(|| "127.0.0.1:6380".into());

    let client = CleisClient::builder()
        .endpoint(&addr)
        .transport(Transport::CleisBin)
        .timeout(Duration::from_secs(30))
        .build()
        .await?;

    println!("Connected to {}\n", addr);

    // ── PING ──
    println!("=== PING ===");
    match client.ping().await {
        Ok(_r) => pass("ping()"),
        Err(e) => fail("ping()", &e),
    }

    // ── SET variations ──
    println!("\n=== SET ===");
    match client.set("smoke:rs:set:basic", b"hello").await {
        Ok(_) => pass("set(key, value)"),
        Err(e) => fail("set(key, value)", &e),
    }
    match client.set_with_options("smoke:rs:set:ttl", b"expires", 5, false, false).await {
        Ok(_) => pass("set_with_options(ttl=5s)"),
        Err(e) => fail("set_with_options(ttl=5s)", &e),
    }
    match async {
        let _ = client.delete("smoke:rs:set:nx").await;
        client.set_with_options("smoke:rs:set:nx", b"first", 0, true, false).await
    }.await {
        Ok(_) => pass("set_with_options(if_not_exists=true)"),
        Err(e) => fail("set_with_options(if_not_exists=true)", &e),
    }
    match client.set_with_options("smoke:rs:set:syncack", b"synced", 0, false, true).await {
        Ok(_) => pass("set_with_options(sync_ack=true)"),
        Err(e) => fail("set_with_options(sync_ack=true)", &e),
    }
    match async {
        let _ = client.delete("smoke:rs:set:all").await;
        client.set_with_options("smoke:rs:set:all", b"everything", 10, true, true).await
    }.await {
        Ok(_) => pass("set_with_options(all options)"),
        Err(e) => fail("set_with_options(all options)", &e),
    }

    // ── GET ──
    println!("\n=== GET ===");
    match async {
        client.set("smoke:rs:get:found", b"value123").await?;
        let r = client.get("smoke:rs:get:found").await?;
        assert!(r.found, "Expected found=true");
        assert_eq!(r.value.as_deref(), Some(b"value123".as_ref()));
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("get(key) — found"),
        Err(e) => fail("get(key) — found", &e),
    }
    match client.get("smoke:rs:get:nonexistent_12345").await {
        Ok(r) if !r.found => pass("get(key) — not found"),
        Ok(_) => fail("get(key) — not found", &"Expected found=false"),
        Err(e) => fail("get(key) — not found", &e),
    }

    // ── EXISTS ──
    println!("\n=== EXISTS ===");
    match async {
        client.set("smoke:rs:exists:yes", b"present").await?;
        let e = client.exists("smoke:rs:exists:yes").await?;
        assert!(e, "Expected true");
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("exists(key) — true"),
        Err(e) => fail("exists(key) — true", &e),
    }
    match async {
        let _ = client.delete("smoke:rs:exists:nope").await;
        let e = client.exists("smoke:rs:exists:nope").await?;
        assert!(!e, "Expected false");
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("exists(key) — false"),
        Err(e) => fail("exists(key) — false", &e),
    }

    // ── DELETE ──
    println!("\n=== DELETE ===");
    match async {
        client.set("smoke:rs:del:basic", b"x").await?;
        let ok = client.delete("smoke:rs:del:basic").await?;
        assert!(ok, "Expected true");
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("delete(key)"),
        Err(e) => fail("delete(key)", &e),
    }

    // ── MGET / MSET ──
    println!("\n=== MGET / MSET ===");
    match client.mset(&[("smoke:rs:mset:a", b"alpha".as_ref()), ("smoke:rs:mset:b", b"bravo")]).await {
        Ok(_) => pass("mset(entries)"),
        Err(e) => fail("mset(entries)", &e),
    }
    match client.mget(&["smoke:rs:mset:a", "smoke:rs:mset:b", "smoke:rs:mget:missing"]).await {
        Ok(results) if results.len() >= 2 && results[0].found => pass("mget([k1, k2, missing])"),
        Ok(_) => fail("mget([k1, k2, missing])", &"Unexpected result"),
        Err(e) => fail("mget([k1, k2, missing])", &e),
    }

    // ── QUERY ──
    println!("\n=== QUERY ===");
    match client.query("SELECT * FROM smoke:rs:query LIMIT 10").await {
        Ok(_) => pass("query(cql)"),
        Err(e) => fail("query(cql)", &e),
    }

    // ── SUBSCRIBE ──
    println!("\n=== SUBSCRIBE ===");
    match client.subscribe("SELECT * FROM smoke:rs:subscribe LIMIT 5").await {
        Ok(_) => pass("subscribe(cql)"),
        Err(e) => fail("subscribe(cql)", &e),
    }

    // ── TRANSACTIONS ──
    println!("\n=== TRANSACTIONS ===");
    match async {
        let mut tx = client.begin().await?;
        tx.set("smoke:rs:txn:k1", b"txn_val").await?;
        let _r = tx.get("smoke:rs:txn:k1").await?;
        let commit_ts = tx.commit().await?;
        assert!(commit_ts > 0, "Expected positive commit_ts");
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("begin → set → get → commit"),
        Err(e) => fail("begin → set → get → commit", &e),
    }
    match async {
        let mut tx = client.begin().await?;
        tx.set("smoke:rs:txn:aborted", b"nope").await?;
        tx.abort().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("begin → set → abort"),
        Err(e) => fail("begin → set → abort", &e),
    }
    match async {
        let mut tx = client.begin_with_timeout(Duration::from_secs(5)).await?;
        tx.abort().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("begin_with_timeout(5s)"),
        Err(e) => fail("begin_with_timeout(5s)", &e),
    }
    match async {
        client.set("smoke:rs:txn:del", b"to_delete").await?;
        let mut tx = client.begin().await?;
        tx.delete("smoke:rs:txn:del").await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    }.await {
        Ok(()) => pass("txn.delete(key)"),
        Err(e) => fail("txn.delete(key)", &e),
    }

    // ── INFO ──
    println!("\n=== INFO ===");
    match client.info().await {
        Ok(r) if !r.version.is_empty() => pass("info()"),
        Ok(_) => fail("info()", &"Expected non-empty version"),
        Err(e) => fail("info()", &e),
    }

    // ── AUTH ──
    println!("\n=== AUTH ===");
    match client.auth("admin", "password").await {
        Ok(_) => pass("auth(username, password)"),
        Err(e) => fail("auth(username, password)", &e),
    }

    // ── CLUSTER_INFO ──
    println!("\n=== CLUSTER_INFO ===");
    match client.cluster_info().await {
        Ok(_) => pass("cluster_info()"),
        Err(e) => fail("cluster_info()", &e),
    }

    // ── Summary ──
    let (p, f) = unsafe { (PASS, FAIL) };
    let total = p + f;
    println!("\n{}", "=".repeat(50));
    println!("Results: {}/{} passed, {} failed", p, total, f);
    if f > 0 {
        std::process::exit(1);
    }
    Ok(())
}
