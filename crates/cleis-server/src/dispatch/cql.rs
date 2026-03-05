use super::*;
use cleis_engine::Engine;
use cleis_engine::fanout::ShardFanout;
use std::sync::Arc;

// ===== CQL query handler =====

/// Build IndexInfo slice from the engine's index registry for a given collection.
fn build_index_info(engine: &Engine, collection: &str) -> Vec<cleis_cql::IndexInfo> {
    engine
        .index_registry
        .list_indexes(collection)
        .into_iter()
        .map(|idx| {
            let index_type = match idx.index_type() {
                cleis_engine::IndexType::Hash => cleis_cql::CqlIndexType::Hash,
                cleis_engine::IndexType::BTree => cleis_cql::CqlIndexType::BTree,
                cleis_engine::IndexType::FullText => cleis_cql::CqlIndexType::FullText,
            };
            // Parse field path string back into CQL FieldPath
            let fp_str = idx.field_path();
            let segments: Vec<String> = fp_str
                .strip_prefix("$.")
                .unwrap_or(fp_str)
                .split('.')
                .map(|s| s.to_string())
                .collect();
            cleis_cql::IndexInfo {
                name: idx.name().to_string(),
                collection: collection.to_string(),
                field_path: cleis_cql::FieldPath::from_fields(segments),
                index_type,
            }
        })
        .collect()
}

pub(super) async fn dispatch_query(engine: &Engine, corr_id: u64, payload: &[u8]) -> Frame {
    let req: QueryRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };

    // Lex → parse → plan → execute
    let tokens = match cleis_cql::lex(&req.cql) {
        Ok(t) => t,
        Err(e) => return make_error_response(corr_id, ResponseCode::SyntaxError, &e.to_string()),
    };

    let stmt = match cleis_cql::parse(&tokens) {
        Ok(s) => s,
        Err(e) => return make_error_response(corr_id, ResponseCode::SyntaxError, &e.to_string()),
    };

    match stmt {
        cleis_cql::Statement::Select(select) => {
            let collection = select.collection.clone();
            let available_indexes = build_index_info(engine, &collection);
            let plan = cleis_cql::plan(&select, &available_indexes);

            // Use AS OF TIMESTAMP for time-travel, otherwise now()
            let read_ts = match select.as_of {
                Some(ts) => HLCTimestamp::from_u64(ts),
                None => HLCTimestamp::now(&engine.clock),
            };
            let fanout = ShardFanout::new(&engine.shards, read_ts);
            let data_source = fanout.into_data_source(&collection).await;

            match cleis_cql::execute(&plan, data_source) {
                Ok(rows) => {
                    let results: Vec<QueryResultRow> = rows
                        .into_iter()
                        .map(|r| QueryResultRow {
                            key: r.key.to_string(),
                            value: value_to_raw_bytes(&r.value),
                        })
                        .collect();
                    let resp = QueryResponse {
                        rows: results,
                        collection,
                    };
                    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
                }
                Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
            }
        }
        cleis_cql::Statement::Get(g) => {
            let key = Key::parse(&g.key);
            let read_ts = HLCTimestamp::now(&engine.clock);
            match engine.route(&key).get(key, read_ts).await {
                Ok(Some(value)) => {
                    let payload = value_to_raw_bytes(&value);
                    Frame {
                        correlation_id: corr_id,
                        flags: FrameFlags::empty(),
                        code: ResponseCode::Ok.code(),
                        txn_id: None,
                        payload: Bytes::from(payload),
                    }
                }
                Ok(None) => Frame::empty_response(corr_id, ResponseCode::NotFound.code()),
                Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
            }
        }
        cleis_cql::Statement::Set(s) => {
            let key = Key::parse(&s.key);
            let value = s.value.to_value();
            let ttl = s
                .ttl
                .filter(|&s| s > 0)
                .or_else(|| {
                    let d = engine.default_ttl_seconds;
                    if d > 0 { Some(d) } else { None }
                })
                .map(cleis_core::TtlPolicy::with_ttl_seconds);
            match engine.route(&key).set(key, Arc::new(value), ttl).await {
                Ok(()) => {
                    let resp = OkResponse { ok: true };
                    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
                }
                Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
            }
        }
        cleis_cql::Statement::Delete(d) => match d {
            cleis_cql::DeleteStmt::ByKey { key } => {
                let key = Key::parse(&key);
                match engine.route(&key).delete(key).await {
                    Ok(deleted) => {
                        let resp = DeleteResponse { deleted };
                        Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
                    }
                    Err(e) => {
                        make_error_response(corr_id, ResponseCode::InternalError, &e.to_string())
                    }
                }
            }
            cleis_cql::DeleteStmt::ByQuery { .. } => make_error_response(
                corr_id,
                ResponseCode::BadRequest,
                "DELETE FROM ... WHERE not yet supported",
            ),
        },
        cleis_cql::Statement::CreateIndex(ci) => {
            let idx_type = match ci.index_type {
                cleis_cql::CqlIndexType::Hash => cleis_engine::IndexType::Hash,
                cleis_cql::CqlIndexType::BTree => cleis_engine::IndexType::BTree,
                cleis_cql::CqlIndexType::FullText => cleis_engine::IndexType::FullText,
            };
            match engine.index_registry.create_index(
                &ci.name,
                &ci.collection,
                idx_type,
                &ci.field_path.to_string(),
            ) {
                Ok(()) => {
                    let resp = OkResponse { ok: true };
                    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
                }
                Err(e) => make_error_response(corr_id, ResponseCode::BadRequest, &e),
            }
        }
        cleis_cql::Statement::DropIndex(di) => {
            match engine.index_registry.drop_index(&di.name, &di.collection) {
                Ok(()) => {
                    let resp = OkResponse { ok: true };
                    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
                }
                Err(e) => make_error_response(corr_id, ResponseCode::BadRequest, &e),
            }
        }
    }
}

// ===== Subscribe handler =====

/// Subscribe executes a CQL query and returns matching rows as a stream.
///
/// The initial result set is sent inline. The subscription is registered
/// with the `LiveQueryRegistry` so future writes matching the query predicate
/// are pushed to the client via write notifications.
pub(super) async fn dispatch_subscribe(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    ctx: &super::DispatchContext,
    session: &mut crate::Session,
) -> Frame {
    let req: SubscribeRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };

    // Parse the CQL to validate it
    let tokens = match cleis_cql::lex(&req.cql) {
        Ok(t) => t,
        Err(e) => return make_error_response(corr_id, ResponseCode::SyntaxError, &e.to_string()),
    };

    let stmt = match cleis_cql::parse(&tokens) {
        Ok(s) => s,
        Err(e) => return make_error_response(corr_id, ResponseCode::SyntaxError, &e.to_string()),
    };

    // Execute the initial query to provide the current snapshot
    match stmt {
        cleis_cql::Statement::Select(select) => {
            let collection = select.collection.clone();
            let available_indexes = build_index_info(engine, &collection);
            let plan = cleis_cql::plan(&select, &available_indexes);

            // Fan out to all shards
            let read_ts = HLCTimestamp::now(&engine.clock);
            let fanout = ShardFanout::new(&engine.shards, read_ts);
            let data_source = fanout.into_data_source(&collection).await;

            match cleis_cql::execute(&plan, data_source) {
                Ok(rows) => {
                    // Register this subscription with the LiveQueryRegistry
                    let (sub_id, rx) = ctx.live_query.register(
                        select,
                        collection.clone(),
                        256, // buffer_size
                    );

                    // Store the subscription in the session for handle_connection to read
                    session.subscription_rx = Some(rx);
                    session.subscription_id = Some(sub_id);

                    let results: Vec<QueryResultRow> = rows
                        .into_iter()
                        .map(|r| QueryResultRow {
                            key: r.key.to_string(),
                            value: value_to_raw_bytes(&r.value),
                        })
                        .collect();
                    let resp = QueryResponse {
                        rows: results,
                        collection,
                    };
                    // Send with STREAM | LAST flags to indicate this is the initial
                    // snapshot. The LiveQueryRegistry will handle pushing future
                    // write events via subscription_id.
                    let payload = Bytes::from(rmp_serde::to_vec_named(&resp).unwrap_or_default());
                    Frame {
                        correlation_id: corr_id,
                        flags: FrameFlags::STREAM | FrameFlags::LAST,
                        code: ResponseCode::Ok.code(),
                        txn_id: None,
                        payload,
                    }
                }
                Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
            }
        }
        _ => make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "subscribe requires a SELECT query",
        ),
    }
}
