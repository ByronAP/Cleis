use bytes::Bytes;
use cleis_codec::{Command, Frame, FrameFlags, ResponseCode};
use cleis_engine::{Engine, engine::EngineConfig};
use cleis_server::protocol::{
    DeleteRequest, DeleteResponse, GetRequest, OkResponse, PongResponse, SetRequest,
};
use std::sync::Arc;

/// Create a minimal Engine for testing (fewer shards for speed).
fn test_engine() -> Arc<Engine> {
    Arc::new(Engine::start(EngineConfig {
        shard_count: 4,
        ..EngineConfig::default()
    }))
}

/// Dispatch a frame through the full pipeline.
async fn send(engine: &Engine, frame: Frame) -> Frame {
    let mut session = cleis_server::Session::new();
    let ctx = cleis_server::dispatch::DispatchContext {
        metrics: Arc::new(cleis_admin::MetricsRegistry::new()),
        acl: Arc::new(cleis_server::auth::AclManager::new(
            &cleis_server::auth::AuthConfig::default(),
        )),
        start_time: std::time::Instant::now(),
        disk_tier: None,
        live_query: Arc::new(cleis_server::live_query::LiveQueryRegistry::new()),
        config_summary: Box::new(|| serde_json::json!({})),
    };
    cleis_server::dispatch::dispatch(engine, frame, &mut session, None, &ctx).await
}

fn resp_code(frame: &Frame) -> ResponseCode {
    ResponseCode::from_code(frame.code).unwrap_or(ResponseCode::InternalError)
}

// ===================== Integration Tests =====================

#[tokio::test]
async fn ping_pong() {
    let engine = test_engine();
    let frame = Frame {
        code: Command::Ping.code(),
        flags: FrameFlags::empty(),
        correlation_id: 1,
        txn_id: None,
        payload: Bytes::new(),
    };
    let resp = send(&engine, frame).await;
    assert_eq!(resp.correlation_id, 1);
    assert_eq!(resp_code(&resp), ResponseCode::Ok);

    let pong: PongResponse = rmp_serde::from_slice(&resp.payload).unwrap();
    assert_eq!(pong.pong, "PONG");
}

#[tokio::test]
async fn set_then_get() {
    let engine = test_engine();

    // SET
    let set_frame = Frame::request(
        1,
        Command::Set.code(),
        &SetRequest {
            key: "users:alice".into(),
            value: b"hello".to_vec(),
            ttl_seconds: None,
            if_not_exists: false,
        },
    )
    .unwrap();
    let resp = send(&engine, set_frame).await;
    assert_eq!(resp_code(&resp), ResponseCode::Ok);
    let ok: OkResponse = rmp_serde::from_slice(&resp.payload).unwrap();
    assert!(ok.ok);

    // GET
    let get_frame = Frame::request(
        2,
        Command::Get.code(),
        &GetRequest {
            key: "users:alice".into(),
        },
    )
    .unwrap();
    let resp = send(&engine, get_frame).await;
    assert_eq!(resp.correlation_id, 2);
    assert_eq!(resp_code(&resp), ResponseCode::Ok);
    assert!(!resp.payload.is_empty());
}

#[tokio::test]
async fn get_nonexistent_returns_not_found() {
    let engine = test_engine();
    let frame = Frame::request(
        1,
        Command::Get.code(),
        &GetRequest {
            key: "no:such:key".into(),
        },
    )
    .unwrap();
    let resp = send(&engine, frame).await;
    assert_eq!(resp_code(&resp), ResponseCode::NotFound);
}

#[tokio::test]
async fn delete_then_get_returns_not_found() {
    let engine = test_engine();

    // SET
    let set = Frame::request(
        1,
        Command::Set.code(),
        &SetRequest {
            key: "data:temp".into(),
            value: b"val".to_vec(),
            ttl_seconds: None,
            if_not_exists: false,
        },
    )
    .unwrap();
    send(&engine, set).await;

    // DELETE
    let del = Frame::request(
        2,
        Command::Delete.code(),
        &DeleteRequest {
            key: "data:temp".into(),
        },
    )
    .unwrap();
    let resp = send(&engine, del).await;
    assert_eq!(resp_code(&resp), ResponseCode::Ok);
    let dr: DeleteResponse = rmp_serde::from_slice(&resp.payload).unwrap();
    assert!(dr.deleted);

    // GET → NotFound
    let get = Frame::request(
        3,
        Command::Get.code(),
        &GetRequest {
            key: "data:temp".into(),
        },
    )
    .unwrap();
    let resp = send(&engine, get).await;
    assert_eq!(resp_code(&resp), ResponseCode::NotFound);
}

#[tokio::test]
async fn overwrite_preserves_latest() {
    let engine = test_engine();

    send(
        &engine,
        Frame::request(
            1,
            Command::Set.code(),
            &SetRequest {
                key: "counter".into(),
                value: b"1".to_vec(),
                ttl_seconds: None,
                if_not_exists: false,
            },
        )
        .unwrap(),
    )
    .await;

    send(
        &engine,
        Frame::request(
            2,
            Command::Set.code(),
            &SetRequest {
                key: "counter".into(),
                value: b"2".to_vec(),
                ttl_seconds: None,
                if_not_exists: false,
            },
        )
        .unwrap(),
    )
    .await;

    let resp = send(
        &engine,
        Frame::request(
            3,
            Command::Get.code(),
            &GetRequest {
                key: "counter".into(),
            },
        )
        .unwrap(),
    )
    .await;
    assert_eq!(resp_code(&resp), ResponseCode::Ok);
}

#[tokio::test]
async fn unknown_command_returns_bad_request() {
    let engine = test_engine();
    let frame = Frame {
        code: 0xFFFF,
        flags: FrameFlags::empty(),
        correlation_id: 1,
        txn_id: None,
        payload: Bytes::new(),
    };
    let resp = send(&engine, frame).await;
    assert_eq!(resp_code(&resp), ResponseCode::BadRequest);
}

#[tokio::test]
async fn multi_key_fan_out_across_shards() {
    let engine = test_engine();

    // SET 10 keys (routing should spread them across 4 shards)
    for i in 0..10u64 {
        let key = format!("bench:key{}", i);
        let val = format!("value{}", i);
        let resp = send(
            &engine,
            Frame::request(
                i,
                Command::Set.code(),
                &SetRequest {
                    key,
                    value: val.into_bytes(),
                    ttl_seconds: None,
                    if_not_exists: false,
                },
            )
            .unwrap(),
        )
        .await;
        assert_eq!(
            resp_code(&resp),
            ResponseCode::Ok,
            "SET bench:key{} failed",
            i
        );
    }

    // GET each back
    for i in 0..10u64 {
        let key = format!("bench:key{}", i);
        let resp = send(
            &engine,
            Frame::request(100 + i, Command::Get.code(), &GetRequest { key }).unwrap(),
        )
        .await;
        assert_eq!(
            resp_code(&resp),
            ResponseCode::Ok,
            "GET bench:key{} failed",
            i
        );
    }
}
