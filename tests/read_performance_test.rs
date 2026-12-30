//! Детальный тест производительности READ операции
//! Проверка кэш-hit vs кэш-miss

use std::sync::Arc;
use std::time::Instant;
use std::collections::HashMap;
use adaptive_microservice::{
    adapters::{PostgresStorage, RedisAdapter, RedisMode},
    application::EntityService,
    domain::{ConfigSchemaMigrator, SchemaConfig, SchemaVersionDef, EntityType, NewEntity},
    port::{Cache, Storage},
};
use serde_json::json;
use testcontainers_modules::{postgres::Postgres, redis::Redis, testcontainers::runners::AsyncRunner};

fn json_to_new_entity(v: serde_json::Value) -> NewEntity {
    serde_json::from_value(v).unwrap_or_default()
}

async fn setup() -> (
    Arc<EntityService>,
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    testcontainers_modules::testcontainers::ContainerAsync<Redis>,
) {
    let pg = Postgres::default().start().await.unwrap();
    let redis = Redis::default().start().await.unwrap();

    let pg_dsn = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", 
        pg.get_host_port_ipv4(5432).await.unwrap());
    let redis_url = format!("redis://127.0.0.1:{}", 
        redis.get_host_port_ipv4(6379).await.unwrap());

    let storage = Arc::new(PostgresStorage::new(&pg_dsn, "test").await.unwrap());
    storage.connect().await.unwrap();

    let cache = Arc::new(RedisAdapter::new(&redis_url, RedisMode::Cache { ttl_secs: 60 }).unwrap()) as Arc<dyn Cache>;

    let schema = SchemaConfig {
        name: "user".into(),
        entity_type: EntityType::Default,
        current_version: 1,
        versions: vec![SchemaVersionDef {
            version: 1,
            fields: HashMap::new(),
            migration_from: None,
        }],
        indexes: vec![],
    };

    let migrator = Arc::new(ConfigSchemaMigrator::new(schema));
    let service = Arc::new(EntityService::new(storage, Some(cache), None, migrator, "user".into()));

    (service, pg, redis)
}

#[tokio::test]
async fn test_read_performance_breakdown() {
    let (service, _pg, _redis) = setup().await;

    println!("\n🔍 АНАЛИЗ ПРОИЗВОДИТЕЛЬНОСТИ READ ОПЕРАЦИИ\n");
    println!("{}", "=".repeat(60));

    // Создаём тестовую сущность
    let entity = service.add(json_to_new_entity(json!({"name": "Test", "email": "test@example.com"}))).await.unwrap();
    let id = entity.id.clone();
    
    println!("📋 Создана сущность: {}\n", id);

    // Тест 1: Первый READ (cache miss -> PostgreSQL -> cache set)
    let start = Instant::now();
    let _ = service.get(&id).await.unwrap();
    let first_read = start.elapsed();
    println!("1️⃣ Первый READ (cache MISS):");
    println!("   PostgreSQL SELECT → Redis SET → результат");
    println!("   Время: {:.2} мс\n", first_read.as_micros() as f64 / 1000.0);

    // Тест 2: Второй READ (cache hit)
    let start = Instant::now();
    let _ = service.get(&id).await.unwrap();
    let second_read = start.elapsed();
    println!("2️⃣ Второй READ (cache HIT):");
    println!("   Redis GET → результат");
    println!("   Время: {:.2} мс\n", second_read.as_micros() as f64 / 1000.0);

    // Тест 3: Множественные чтения для статистики
    println!("3️⃣ 100 последовательных чтений (cache HIT):");
    let mut hit_times = Vec::new();
    for _ in 0..100 {
        let start = Instant::now();
        let _ = service.get(&id).await.unwrap();
        hit_times.push(start.elapsed().as_micros() as f64 / 1000.0);
    }
    
    hit_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let avg_hit: f64 = hit_times.iter().sum::<f64>() / hit_times.len() as f64;
    let p50_hit = hit_times[50];
    let p99_hit = hit_times[99];
    
    println!("   Avg: {:.2} мс, P50: {:.2} мс, P99: {:.2} мс\n", avg_hit, p50_hit, p99_hit);

    // Тест 4: CREATE для сравнения
    println!("4️⃣ 100 операций CREATE:");
    let mut create_times = Vec::new();
    for i in 0..100 {
        let start = Instant::now();
        let _ = service.add(json_to_new_entity(json!({"name": format!("User{}", i), "email": format!("u{}@x.com", i)}))).await.unwrap();
        create_times.push(start.elapsed().as_micros() as f64 / 1000.0);
    }
    
    create_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let avg_create: f64 = create_times.iter().sum::<f64>() / create_times.len() as f64;
    let p50_create = create_times[50];
    let p99_create = create_times[99];
    
    println!("   Avg: {:.2} мс, P50: {:.2} мс, P99: {:.2} мс\n", avg_create, p50_create, p99_create);

    // Тест 5: UPDATE для сравнения
    let mut ids: Vec<String> = Vec::new();
    for i in 0..50 {
        let e = service.add(json_to_new_entity(json!({"name": format!("Upd{}", i)}))).await.unwrap();
        ids.push(e.id);
    }

    println!("5️⃣ 50 операций UPDATE:");
    let mut update_times = Vec::new();
    for id in &ids {
        let start = Instant::now();
        let _ = service.update(id.clone(), json_to_new_entity(json!({"name": "Updated"}))).await.unwrap();
        update_times.push(start.elapsed().as_micros() as f64 / 1000.0);
    }
    
    update_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let avg_update: f64 = update_times.iter().sum::<f64>() / update_times.len() as f64;
    let p50_update = update_times[25];
    let p99_update = update_times[49];
    
    println!("   Avg: {:.2} мс, P50: {:.2} мс, P99: {:.2} мс\n", avg_update, p50_update, p99_update);

    // Итоговая таблица
    println!("{}", "=".repeat(60));
    println!("📊 ИТОГОВАЯ ТАБЛИЦА\n");
    println!("| Операция           | Avg (мс) | P50 (мс) | P99 (мс) |");
    println!("|--------------------|----------|----------|----------|");
    println!("| CREATE (INSERT)    | {:>8.2} | {:>8.2} | {:>8.2} |", avg_create, p50_create, p99_create);
    println!("| READ (cache MISS)  | {:>8.2} |     -    |     -    |", first_read.as_micros() as f64 / 1000.0);
    println!("| READ (cache HIT)   | {:>8.2} | {:>8.2} | {:>8.2} |", avg_hit, p50_hit, p99_hit);
    println!("| UPDATE             | {:>8.2} | {:>8.2} | {:>8.2} |", avg_update, p50_update, p99_update);
    println!();

    // Анализ
    println!("{}", "=".repeat(60));
    println!("🔎 АНАЛИЗ\n");
    
    if avg_hit > avg_create {
        println!("⚠️  ВНИМАНИЕ: READ (cache hit) медленнее CREATE!");
        println!("   Это указывает на проблему с Redis соединениями.\n");
        println!("   Возможные причины:");
        println!("   1. Каждый запрос создаёт новое соединение (conn().await)");
        println!("   2. Нет переиспользования соединений");
        println!("   3. Overhead на serialization/deserialization JSON");
    } else {
        println!("✅ READ (cache hit) быстрее CREATE - кэш работает корректно");
    }
    
    println!();
    println!("💡 Рекомендации:");
    println!("   1. Использовать connection pool для Redis");
    println!("   2. Переиспользовать MultiplexedConnection");
    println!("   3. Рассмотреть pipelining для batch операций");
}
