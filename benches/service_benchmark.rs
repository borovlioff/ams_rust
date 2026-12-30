use std::sync::Arc;
use adaptive_microservice::{
    adapters::{PostgresStorage, RedisAdapter, RedisMode},
    application::EntityService,
    domain::{ConfigSchemaMigrator, SchemaConfig, SchemaVersionDef, EntityType},
    port::{Cache, Storage},
};
use criterion::{Criterion, BenchmarkId, Throughput, criterion_group, criterion_main};
use rand::Rng;
use serde_json::json;
use testcontainers_modules::{postgres::Postgres, redis::Redis, testcontainers::runners::AsyncRunner};

// Генерация случайных данных для тестирования
fn generate_random_entity() -> serde_json::Value {
    let mut rng = rand::thread_rng();
    let id: u64 = rng.gen();
    json!({
        "name": format!("User_{}", id),
        "email": format!("user{}@example.com", id),
        "age": rng.gen_range(18..80),
        "active": rng.gen_bool(0.8),
        "score": rng.gen_range(0.0..100.0),
    })
}

async fn setup_benchmark_env() -> (
    Arc<EntityService>,
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    testcontainers_modules::testcontainers::ContainerAsync<Redis>,
) {
    let pg_container = Postgres::default().start().await.unwrap();
    let redis_container = Redis::default().start().await.unwrap();

    let pg_port = pg_container.get_host_port_ipv4(5432).await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();

    let pg_dsn = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", pg_port);
    let redis_url = format!("redis://127.0.0.1:{}", redis_port);

    let storage = Arc::new(PostgresStorage::new(&pg_dsn, "bench_entities").await.unwrap());
    storage.connect().await.unwrap();

    let cache = Arc::new(RedisAdapter::new(&redis_url, RedisMode::Cache { ttl_secs: 60 }).unwrap()) as Arc<dyn Cache>;

    let schema = SchemaConfig {
        name: "user".into(),
        entity_type: EntityType::Default,
        current_version: 1,
        versions: vec![SchemaVersionDef {
            version: 1,
            fields: std::collections::HashMap::new(),
            migration_from: None,
        }],
        indexes: vec![],
    };

    let migrator = Arc::new(ConfigSchemaMigrator::new(schema));
    let service = Arc::new(EntityService::new(storage, Some(cache), None, migrator, "user".into()));

    (service, pg_container, redis_container)
}

fn bench_entity_operations(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    
    // Setup environment once
    let (service, _pg, _redis) = rt.block_on(setup_benchmark_env());
    
    // Pre-populate database with test data
    let service_clone = service.clone();
    rt.block_on(async {
        for _ in 0..1000 {
            let data = generate_random_entity();
            let _ = service_clone.add(serde_json::from_value(data).unwrap()).await;
        }
    });

    let mut group = c.benchmark_group("entity_operations");

    // Benchmark: Add entity (INSERT)
    group.throughput(Throughput::Elements(1));
    group.bench_function("add_entity", |b| {
        let service = service.clone();
        b.to_async(&rt).iter(|| {
            let service = service.clone();
            async move {
                let data = generate_random_entity();
                let new_entity = serde_json::from_value(data).unwrap();
                service.add(new_entity).await.unwrap()
            }
        });
    });

    // Benchmark: Get entity by ID (SELECT with cache)
    let entity_ids: Vec<String> = rt.block_on(async {
        let mut ids = Vec::new();
        let entities = service.get_all(0, 100).await.unwrap();
        for e in entities {
            ids.push(e.id);
        }
        ids
    });

    group.bench_function("get_entity_cached", |b| {
        let service = service.clone();
        let ids = entity_ids.clone();
        b.to_async(&rt).iter(move || {
            let service = service.clone();
            let ids = ids.clone();
            async move {
                let idx = rand::thread_rng().gen_range(0..ids.len());
                service.get(&ids[idx]).await.unwrap()
            }
        });
    });

    // Benchmark: Update entity
    group.bench_function("update_entity", |b| {
        let service = service.clone();
        let ids = entity_ids.clone();
        b.to_async(&rt).iter(move || {
            let service = service.clone();
            let ids = ids.clone();
            async move {
                let idx = rand::thread_rng().gen_range(0..ids.len());
                let data = generate_random_entity();
                service.update(ids[idx].clone(), serde_json::from_value(data).unwrap()).await.unwrap()
            }
        });
    });

    // Benchmark: List entities with pagination
    for size in [10, 50, 100, 500].iter() {
        group.bench_with_input(BenchmarkId::new("list_paginated", size), size, |b, &size| {
            let service = service.clone();
            b.to_async(&rt).iter(move || {
                let service = service.clone();
                async move {
                    service.get_all_paginated(0, size).await.unwrap()
                }
            });
        });
    }

    // Benchmark: Cursor-based pagination
    for size in [10, 50, 100, 500].iter() {
        group.bench_with_input(BenchmarkId::new("cursor_pagination", size), size, |b, &size| {
            let service = service.clone();
            b.to_async(&rt).iter(move || {
                let service = service.clone();
                async move {
                    service.get_all_cursor(None, size).await.unwrap()
                }
            });
        });
    }

    group.finish();
}

fn bench_concurrent_operations(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (service, _pg, _redis) = rt.block_on(setup_benchmark_env());

    let mut group = c.benchmark_group("concurrent_operations");

    // Benchmark: Concurrent writes
    for concurrency in [1, 5, 10, 20].iter() {
        group.bench_with_input(BenchmarkId::new("concurrent_writes", concurrency), concurrency, |b, &concurrency| {
            let service = service.clone();
            b.to_async(&rt).iter(move || {
                let service = service.clone();
                async move {
                    let mut handles = Vec::new();
                    for _ in 0..concurrency {
                        let s = service.clone();
                        handles.push(tokio::spawn(async move {
                            let data = generate_random_entity();
                            s.add(serde_json::from_value(data).unwrap()).await.unwrap()
                        }));
                    }
                    for h in handles {
                        h.await.unwrap();
                    }
                }
            });
        });
    }

    group.finish();
}

fn bench_cache_performance(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (service, _pg, _redis) = rt.block_on(setup_benchmark_env());

    // Pre-populate some entities
    let entity_ids: Vec<String> = rt.block_on(async {
        let mut ids = Vec::new();
        for _ in 0..100 {
            let data = generate_random_entity();
            let entity = service.add(serde_json::from_value(data).unwrap()).await.unwrap();
            ids.push(entity.id);
        }
        ids
    });

    let mut group = c.benchmark_group("cache_performance");

    // First access - cache miss
    group.bench_function("get_cache_miss", |b| {
        let service = service.clone();
        b.to_async(&rt).iter(move || {
            let service = service.clone();
            async move {
                // Generate new ID that doesn't exist
                let fake_id = uuid::Uuid::new_v4().to_string();
                let _ = service.get(&fake_id).await;
            }
        });
    });

    // Repeated access - should hit cache
    group.bench_function("get_cache_hit", |b| {
        let service = service.clone();
        let ids = entity_ids.clone();
        b.to_async(&rt).iter(move || {
            let service = service.clone();
            let ids = ids.clone();
            async move {
                // Always request same entity to test cache hit
                service.get(&ids[0]).await.unwrap()
            }
        });
    });

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(50)
        .measurement_time(std::time::Duration::from_secs(10));
    targets = bench_entity_operations, bench_concurrent_operations, bench_cache_performance
}

criterion_main! {
    benches
}
