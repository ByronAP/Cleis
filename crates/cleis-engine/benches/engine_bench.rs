use cleis_core::{Key, Value};
use cleis_engine::{Engine, engine::EngineConfig};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::sync::Arc;

fn make_engine() -> Engine {
    Engine::start(EngineConfig {
        shard_count: 4,
        inline_writes: true,
        ..Default::default()
    })
}

fn bench_fast_set(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let engine = rt.block_on(async { make_engine() });

    c.bench_function("fast_set", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let key = Key::parse(&format!("bench:key:{i}"));
            let value = Arc::new(Value::Bytes(bytes::Bytes::from_static(b"hello")));
            engine.route(&key).fast_set(key, value).unwrap();
            i += 1;
        });
    });
}

fn bench_fast_get(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let engine = rt.block_on(async { make_engine() });

    // Pre-populate
    for i in 0..1000u64 {
        let key = Key::parse(&format!("bench:key:{i}"));
        let value = Arc::new(Value::Bytes(bytes::Bytes::from_static(b"hello")));
        engine.route(&key).fast_set(key, value).unwrap();
    }

    c.bench_function("fast_get_hit", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let key = Key::parse(&format!("bench:key:{}", i % 1000));
            let read_ts = cleis_core::HLCTimestamp::now(&engine.clock);
            let _ = engine.route(&key).fast_get(&key, read_ts);
            i += 1;
        });
    });

    c.bench_function("fast_get_miss", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let key = Key::parse(&format!("bench:miss:{i}"));
            let read_ts = cleis_core::HLCTimestamp::now(&engine.clock);
            let _ = engine.route(&key).fast_get(&key, read_ts);
            i += 1;
        });
    });
}

fn bench_channel_set(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let engine = rt.block_on(async {
        Engine::start(EngineConfig {
            shard_count: 4,
            inline_writes: false,
            ..Default::default()
        })
    });

    c.bench_function("channel_set", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let key = Key::parse(&format!("bench:key:{i}"));
            let value = Arc::new(Value::Bytes(bytes::Bytes::from_static(b"hello")));
            rt.block_on(engine.route(&key).set(key, value, None))
                .unwrap();
            i += 1;
        });
    });
}

fn bench_channel_delete(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let engine = rt.block_on(async {
        Engine::start(EngineConfig {
            shard_count: 4,
            inline_writes: false,
            ..Default::default()
        })
    });

    // Pre-populate
    rt.block_on(async {
        for i in 0..1000u64 {
            let key = Key::parse(&format!("bench:key:{i}"));
            let value = Arc::new(Value::Bytes(bytes::Bytes::from_static(b"hello")));
            engine.route(&key).set(key, value, None).await.unwrap();
        }
    });

    c.bench_function("channel_delete", |b| {
        let mut i = 0u64;
        b.iter(|| {
            let key = Key::parse(&format!("bench:key:{}", i % 1000));
            let _ = rt.block_on(engine.route(&key).delete(key));
            i += 1;
        });
    });
}

fn bench_key_routing(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();

    let mut group = c.benchmark_group("key_routing");
    for shard_count in [4, 64, 256] {
        let engine = rt.block_on(async {
            Engine::start(EngineConfig {
                shard_count,
                inline_writes: true,
                ..Default::default()
            })
        });
        group.bench_with_input(
            BenchmarkId::from_parameter(shard_count),
            &shard_count,
            |b, _| {
                let mut i = 0u64;
                b.iter(|| {
                    let key = Key::parse(&format!("bench:key:{i}"));
                    let _ = engine.route(&key);
                    i += 1;
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_fast_set,
    bench_fast_get,
    bench_channel_set,
    bench_channel_delete,
    bench_key_routing,
);
criterion_main!(benches);
