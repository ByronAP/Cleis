//! cleis-cli — interactive REPL for the Cleis data engine.
//!
//! Connects to a Cleis server via the CleisBin protocol and provides a
//! command-line interface with history, tab completion, and CQL support.

use clap::Parser;
use cleis_codec::{Command, Frame, FrameCodec, ResponseCode};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

#[derive(Parser)]
#[command(name = "cleis-cli", about = "Cleis interactive REPL")]
struct Cli {
    /// Server address
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    host: String,

    /// Server port
    #[arg(short, long, default_value = "6380")]
    port: u16,
}

/// CLI session state
struct CliSession {
    in_txn: bool,
    txn_id: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let addr = format!("{}:{}", cli.host, cli.port);

    println!("Connecting to {}...", addr);
    let stream = TcpStream::connect(&addr).await?;
    println!("Connected. Type 'help' for commands, 'quit' to exit.");

    let mut framed = Framed::new(stream, FrameCodec::new());
    let corr_id = AtomicU64::new(1);
    let mut session = CliSession {
        in_txn: false,
        txn_id: None,
    };

    let mut rl = rustyline::DefaultEditor::new()?;

    loop {
        let prompt = if session.in_txn {
            "cleis(txn)> "
        } else {
            "cleis> "
        };

        let line = match rl.readline(prompt) {
            Ok(l) => l,
            Err(rustyline::error::ReadlineError::Interrupted) => continue,
            Err(rustyline::error::ReadlineError::Eof) => break,
            Err(e) => {
                eprintln!("Error: {}", e);
                break;
            }
        };

        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let _ = rl.add_history_entry(line);
        let parts: Vec<&str> = line.splitn(4, ' ').collect();
        let cmd = parts[0].to_uppercase();

        match cmd.as_str() {
            "HELP" => {
                println!("Commands:");
                println!("  PING                    Test server connection");
                println!("  GET <key>               Get value for key");
                println!("  SET <key> <value>       Set key to value");
                println!("  DEL <key>               Delete a key");
                println!("  EXISTS <key>            Check if key exists");
                println!("  MGET <key1> <key2> ...  Get multiple keys");
                println!("  MSET <k1> <v1> ...      Set multiple key-value pairs");
                println!("  QUERY <cql>             Execute a CQL query");
                println!("  BEGIN                   Start a transaction");
                println!("  COMMIT                  Commit the transaction");
                println!("  ROLLBACK                Abort the transaction");
                println!("  DBSIZE                  Total keys across all shards");
                println!("  SLOWLOG [count]         Show recent slow requests");
                println!("  CONFIG                  Show runtime configuration");
                println!("  FLUSHDB                 Delete all keys (dangerous!)");
                println!("  QUIT                    Exit the REPL");
                continue;
            }
            "QUIT" | "EXIT" => break,
            _ => {}
        }

        let id = corr_id.fetch_add(1, Ordering::Relaxed);

        let frame = match cmd.as_str() {
            "PING" => Frame::request(id, Command::Ping.code(), &PingRequest {})?,
            "GET" => {
                if parts.len() < 2 {
                    println!("Usage: GET <key>");
                    continue;
                }
                let cmd_code = if session.in_txn {
                    Command::TxnGet.code()
                } else {
                    Command::Get.code()
                };
                Frame::request(
                    id,
                    cmd_code,
                    &GetRequest {
                        key: parts[1].to_string(),
                    },
                )?
            }
            "SET" => {
                if parts.len() < 3 {
                    println!("Usage: SET <key> <value>");
                    continue;
                }
                let cmd_code = if session.in_txn {
                    Command::TxnSet.code()
                } else {
                    Command::Set.code()
                };
                Frame::request(
                    id,
                    cmd_code,
                    &SetRequest {
                        key: parts[1].to_string(),
                        value: parts[2].as_bytes().to_vec(),
                        ttl_seconds: None,
                    },
                )?
            }
            "DEL" | "DELETE" => {
                if parts.len() < 2 {
                    println!("Usage: DEL <key>");
                    continue;
                }
                let cmd_code = if session.in_txn {
                    Command::TxnDelete.code()
                } else {
                    Command::Delete.code()
                };
                Frame::request(
                    id,
                    cmd_code,
                    &DeleteRequest {
                        key: parts[1].to_string(),
                    },
                )?
            }
            "EXISTS" => {
                if parts.len() < 2 {
                    println!("Usage: EXISTS <key>");
                    continue;
                }
                Frame::request(
                    id,
                    Command::Exists.code(),
                    &ExistsRequest {
                        key: parts[1].to_string(),
                    },
                )?
            }
            "MGET" => {
                if parts.len() < 2 {
                    println!("Usage: MGET <key1> <key2> ...");
                    continue;
                }
                let keys: Vec<String> = line.split_whitespace().skip(1).map(String::from).collect();
                Frame::request(id, Command::MGet.code(), &MGetRequest { keys })?
            }
            "MSET" => {
                let tokens: Vec<&str> = line.split_whitespace().skip(1).collect();
                if tokens.len() < 2 || !tokens.len().is_multiple_of(2) {
                    println!("Usage: MSET <key1> <value1> <key2> <value2> ...");
                    continue;
                }
                let entries: Vec<MSetEntry> = tokens
                    .chunks(2)
                    .map(|c| MSetEntry {
                        key: c[0].to_string(),
                        value: c[1].as_bytes().to_vec(),
                        ttl_seconds: None,
                    })
                    .collect();
                Frame::request(id, Command::MSet.code(), &MSetRequest { entries })?
            }
            "BEGIN" => {
                if session.in_txn {
                    println!("Already in a transaction. COMMIT or ROLLBACK first.");
                    continue;
                }
                Frame::request(
                    id,
                    Command::TxnBegin.code(),
                    &TxnBeginRequest { timeout_ms: None },
                )?
            }
            "COMMIT" => {
                if !session.in_txn {
                    println!("No active transaction.");
                    continue;
                }
                Frame::request(id, Command::TxnCommit.code(), &PingRequest {})?
            }
            "ROLLBACK" | "ABORT" => {
                if !session.in_txn {
                    println!("No active transaction.");
                    continue;
                }
                Frame::request(id, Command::TxnAbort.code(), &PingRequest {})?
            }
            "QUERY" => {
                let cql = line
                    .trim_start()
                    .strip_prefix("QUERY")
                    .or_else(|| line.trim_start().strip_prefix("query"))
                    .unwrap_or("")
                    .trim();
                if cql.is_empty() {
                    println!("Usage: QUERY <cql statement>");
                    continue;
                }
                Frame::request(
                    id,
                    Command::Query.code(),
                    &QueryRequest {
                        cql: cql.to_string(),
                    },
                )?
            }
            "DBSIZE" => {
                Frame::request(id, Command::DbSize.code(), &PingRequest {})?
            }
            "SLOWLOG" => {
                let count: u32 = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
                Frame::request(id, Command::SlowLog.code(), &SlowLogRequest { count })?
            }
            "CONFIG" => {
                Frame::request(id, Command::Config.code(), &PingRequest {})?
            }
            "FLUSHDB" => {
                Frame::request(id, Command::FlushDb.code(), &PingRequest {})?
            }
            _ => {
                println!(
                    "Unknown command: {}. Type 'help' for available commands.",
                    cmd
                );
                continue;
            }
        };

        framed.send(frame).await?;

        match framed.next().await {
            Some(Ok(resp)) => {
                let code = ResponseCode::from_code(resp.code);
                match code {
                    Ok(ResponseCode::Ok) => {
                        // Handle transaction state changes
                        match cmd.as_str() {
                            "BEGIN" => {
                                session.in_txn = true;
                                if let Ok(val) =
                                    rmp_serde::from_slice::<serde_json::Value>(&resp.payload)
                                {
                                    if let Some(tid) = val.get("txn_id").and_then(|v| v.as_u64()) {
                                        session.txn_id = Some(tid);
                                        println!("OK (txn_id: {})", tid);
                                    } else {
                                        println!("OK");
                                    }
                                } else {
                                    println!("OK");
                                }
                            }
                            "COMMIT" => {
                                session.in_txn = false;
                                session.txn_id = None;
                                if let Ok(val) =
                                    rmp_serde::from_slice::<serde_json::Value>(&resp.payload)
                                {
                                    println!(
                                        "OK (commit_ts: {})",
                                        val.get("commit_ts").and_then(|v| v.as_u64()).unwrap_or(0)
                                    );
                                } else {
                                    println!("OK");
                                }
                            }
                            "ROLLBACK" | "ABORT" => {
                                session.in_txn = false;
                                session.txn_id = None;
                                println!("OK");
                            }
                            _ => {
                                if resp.payload.is_empty() {
                                    println!("OK");
                                } else {
                                    match rmp_serde::from_slice::<serde_json::Value>(&resp.payload)
                                    {
                                        Ok(val) => println!(
                                            "{}",
                                            serde_json::to_string_pretty(&val)
                                                .unwrap_or_else(|_| format!("{:?}", val))
                                        ),
                                        Err(_) => {
                                            println!("(binary: {} bytes)", resp.payload.len())
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(ResponseCode::NotFound) => println!("(nil)"),
                    Ok(ResponseCode::TxnConflict) => {
                        session.in_txn = false;
                        session.txn_id = None;
                        println!("TRANSACTION CONFLICT — auto-aborted.");
                        if !resp.payload.is_empty()
                            && let Ok(val) =
                                rmp_serde::from_slice::<serde_json::Value>(&resp.payload)
                        {
                            println!("  {}", val);
                        }
                    }
                    Ok(c) => println!("Error: {:?}", c),
                    Err(_) => println!("Unknown response code: {:#06x}", resp.code),
                }
            }
            Some(Err(e)) => {
                eprintln!("Receive error: {}", e);
                break;
            }
            None => {
                println!("Server disconnected.");
                break;
            }
        }
    }

    println!("Bye!");
    Ok(())
}

// --- Wire protocol DTOs (local to CLI) ---
//
// These mirror the server's protocol types but are defined locally to avoid
// pulling in the entire cleis-server dependency tree. The CLI only needs
// serialization (not deserialization) for request types.

/// Empty request for PING, TXN_COMMIT, and TXN_ABORT commands.
#[derive(Serialize, Deserialize)]
struct PingRequest {}

/// Request payload for GET and TXN_GET commands.
#[derive(Serialize, Deserialize)]
struct GetRequest {
    key: String,
}

/// Request payload for SET and TXN_SET commands.
#[derive(Serialize, Deserialize)]
struct SetRequest {
    key: String,
    value: Vec<u8>,
    ttl_seconds: Option<u64>,
}

/// Request payload for DELETE and TXN_DELETE commands.
#[derive(Serialize, Deserialize)]
struct DeleteRequest {
    key: String,
}

/// Request payload for EXISTS commands.
#[derive(Serialize, Deserialize)]
struct ExistsRequest {
    key: String,
}

/// Request payload for MGET commands.
#[derive(Serialize, Deserialize)]
struct MGetRequest {
    keys: Vec<String>,
}

/// A single entry in an MSET request.
#[derive(Serialize, Deserialize)]
struct MSetEntry {
    key: String,
    value: Vec<u8>,
    ttl_seconds: Option<u64>,
}

/// Request payload for MSET commands.
#[derive(Serialize, Deserialize)]
struct MSetRequest {
    entries: Vec<MSetEntry>,
}

/// Request payload for TXN_BEGIN commands.
#[derive(Serialize, Deserialize)]
struct TxnBeginRequest {
    timeout_ms: Option<u64>,
}

/// Request payload for CQL QUERY commands.
#[derive(Serialize, Deserialize)]
struct QueryRequest {
    cql: String,
}

/// Request payload for SLOWLOG commands.
#[derive(Serialize, Deserialize)]
struct SlowLogRequest {
    count: u32,
}
