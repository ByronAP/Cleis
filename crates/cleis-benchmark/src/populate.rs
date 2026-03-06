//! cleis-populate — seed Cleis with JSON data and create secondary indexes.
//!
//! Connects via TLS, SETs JSON records for users/products/orders collections,
//! then creates secondary indexes via CQL CREATE INDEX commands.

use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MAGIC: u16 = 0xC1E1;
const VERSION: u8 = 0x01;
const HEADER_SIZE: usize = 20;
const CMD_SET: u16 = 0x0002;
const CMD_QUERY: u16 = 0x0030;

fn encode_frame(buf: &mut Vec<u8>, cmd: u16, corr_id: u64, payload: &[u8]) {
    buf.extend_from_slice(&MAGIC.to_le_bytes());
    buf.push(VERSION);
    buf.push(0);
    buf.extend_from_slice(&corr_id.to_le_bytes());
    buf.extend_from_slice(&cmd.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
}

async fn read_response(reader: &mut (impl AsyncReadExt + Unpin)) -> u16 {
    let mut header = [0u8; HEADER_SIZE];
    reader.read_exact(&mut header).await.unwrap();
    let code = u16::from_le_bytes([header[14], header[15]]);
    let payload_len = u32::from_le_bytes([header[16], header[17], header[18], header[19]]);
    if payload_len > 0 {
        let mut skip = vec![0u8; payload_len as usize];
        reader.read_exact(&mut skip).await.unwrap();
    }
    code
}

#[derive(serde::Serialize)]
struct SetReq {
    key: String,
    value: Vec<u8>,
}

#[derive(serde::Serialize)]
struct QueryReq {
    cql: String,
}

#[tokio::main]
async fn main() {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("ring crypto provider");

    let stream = TcpStream::connect("127.0.0.1:6380")
        .await
        .expect("TCP connect");
    stream.set_nodelay(true).ok();

    let config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(InsecureVerifier))
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let domain = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let tls = connector
        .connect(domain, stream)
        .await
        .expect("TLS handshake");
    let (mut reader, mut writer) = tokio::io::split(tls);

    println!("✓ Connected to Cleis via TLS");
    let mut id = 1u64;

    // === SET JSON records ===
    let records: Vec<(&str, &str)> = vec![
        (
            "users:1",
            r#"{"name":"Alice","age":30,"email":"alice@example.com","city":"New York","role":"admin"}"#,
        ),
        (
            "users:2",
            r#"{"name":"Bob","age":25,"email":"bob@example.com","city":"London","role":"user"}"#,
        ),
        (
            "users:3",
            r#"{"name":"Charlie","age":35,"email":"charlie@example.com","city":"Tokyo","role":"user"}"#,
        ),
        (
            "users:4",
            r#"{"name":"Diana","age":28,"email":"diana@example.com","city":"Paris","role":"moderator"}"#,
        ),
        (
            "users:5",
            r#"{"name":"Eve","age":22,"email":"eve@example.com","city":"Berlin","role":"user"}"#,
        ),
        (
            "users:6",
            r#"{"name":"Frank","age":45,"email":"frank@example.com","city":"Sydney","role":"admin"}"#,
        ),
        (
            "users:7",
            r#"{"name":"Grace","age":31,"email":"grace@example.com","city":"Toronto","role":"user"}"#,
        ),
        (
            "users:8",
            r#"{"name":"Henry","age":29,"email":"henry@example.com","city":"New York","role":"user"}"#,
        ),
        (
            "products:1",
            r#"{"name":"Widget","price":9.99,"category":"tools","stock":100,"brand":"Acme"}"#,
        ),
        (
            "products:2",
            r#"{"name":"Gadget","price":24.99,"category":"electronics","stock":50,"brand":"TechCo"}"#,
        ),
        (
            "products:3",
            r#"{"name":"Doohickey","price":14.99,"category":"tools","stock":200,"brand":"Acme"}"#,
        ),
        (
            "products:4",
            r#"{"name":"Thingamajig","price":49.99,"category":"electronics","stock":25,"brand":"Innovate"}"#,
        ),
        (
            "products:5",
            r#"{"name":"Whatchamacallit","price":7.99,"category":"misc","stock":500,"brand":"Generic"}"#,
        ),
        (
            "orders:1",
            r#"{"user_id":1,"product_id":1,"quantity":2,"total":19.98,"status":"shipped"}"#,
        ),
        (
            "orders:2",
            r#"{"user_id":2,"product_id":2,"quantity":1,"total":24.99,"status":"pending"}"#,
        ),
        (
            "orders:3",
            r#"{"user_id":1,"product_id":3,"quantity":5,"total":74.95,"status":"delivered"}"#,
        ),
        (
            "orders:4",
            r#"{"user_id":3,"product_id":4,"quantity":1,"total":49.99,"status":"shipped"}"#,
        ),
        (
            "orders:5",
            r#"{"user_id":5,"product_id":1,"quantity":10,"total":99.90,"status":"pending"}"#,
        ),
    ];

    println!("\n--- Setting {} JSON records ---", records.len());
    for (key, json) in &records {
        let payload = rmp_serde::to_vec_named(&SetReq {
            key: key.to_string(),
            value: json.as_bytes().to_vec(),
        })
        .unwrap();
        let mut buf = Vec::new();
        encode_frame(&mut buf, CMD_SET, id, &payload);
        writer.write_all(&buf).await.unwrap();
        writer.flush().await.unwrap();
        let code = read_response(&mut reader).await;
        let status = if code == 0 { "OK" } else { "ERR" };
        println!("  SET {:<16} -> {}", key, status);
        id += 1;
    }

    // === CREATE INDEXES via CQL ===
    let indexes = vec![
        "CREATE INDEX idx_age ON users USING BTREE ($.age)",
        "CREATE INDEX idx_city ON users USING HASH ($.city)",
        "CREATE INDEX idx_email ON users USING HASH ($.email)",
        "CREATE INDEX idx_role ON users USING HASH ($.role)",
        "CREATE INDEX idx_price ON products USING BTREE ($.price)",
        "CREATE INDEX idx_category ON products USING HASH ($.category)",
        "CREATE INDEX idx_brand ON products USING HASH ($.brand)",
        "CREATE INDEX idx_status ON orders USING HASH ($.status)",
    ];

    println!("\n--- Creating {} indexes ---", indexes.len());
    for cql in &indexes {
        let payload = rmp_serde::to_vec_named(&QueryReq {
            cql: cql.to_string(),
        })
        .unwrap();
        let mut buf = Vec::new();
        encode_frame(&mut buf, CMD_QUERY, id, &payload);
        writer.write_all(&buf).await.unwrap();
        writer.flush().await.unwrap();
        let code = read_response(&mut reader).await;
        let status = if code == 0 { "OK" } else { "ERR" };
        println!("  {} -> {}", cql, status);
        id += 1;
    }

    println!("\n✓ Done! Check the dashboard at http://localhost:6382");
}

#[derive(Debug)]
struct InsecureVerifier;

impl rustls::client::danger::ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _: &rustls_pki_types::CertificateDer<'_>,
        _: &[rustls_pki_types::CertificateDer<'_>],
        _: &rustls_pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &rustls_pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &rustls_pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
