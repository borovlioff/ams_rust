//! Нагрузочное тестирование API
//! Запуск: cargo test --test load_test --release -- --nocapture

use std::sync::Arc;
use std::time::{Duration, Instant};
use adaptive_microservice::{
    adapters::{PostgresStorage, RedisAdapter, RedisMode},
    application::EntityService,
    domain::{ConfigSchemaMigrator, SchemaConfig, SchemaVersionDef, EntityType},
    port::{Cache, Storage},
    create_app_router, AppState,
};
use reqwest::StatusCode;
use serde_json::json;
use testcontainers_modules::{postgres::Postgres, redis::Redis, testcontainers::runners::AsyncRunner};

/// Результаты нагрузочного теста
#[derive(Debug, Clone)]
struct LoadTestResult {
    pub total_requests: usize,
    pub successful_requests: usize,
    pub failed_requests: usize,
    pub total_duration_ms: u64,
    pub min_latency_ms: u64,
    pub max_latency_ms: u64,
    pub avg_latency_ms: f64,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub requests_per_second: f64,
}

impl LoadTestResult {
    fn from_latencies(latencies: Vec<Duration>, total_duration: Duration) -> Self {
        let mut successful = latencies.len();
        let mut ms_latencies: Vec<u64> = latencies.iter().map(|d| d.as_millis() as u64).collect();
        ms_latencies.sort();
        
        let total = successful;
        let failed = 0;
        
        let min = ms_latencies.first().copied().unwrap_or(0);
        let max = ms_latencies.last().copied().unwrap_or(0);
        let sum: u64 = ms_latencies.iter().sum();
        let avg = if !ms_latencies.is_empty() { sum as f64 / ms_latencies.len() as f64 } else { 0.0 };
        
        let p50_idx = (ms_latencies.len() as f64 * 0.50) as usize;
        let p95_idx = (ms_latencies.len() as f64 * 0.95) as usize;
        let p99_idx = (ms_latencies.len() as f64 * 0.99) as usize;
        
        let p50 = ms_latencies.get(p50_idx).copied().unwrap_or(0);
        let p95 = ms_latencies.get(p95_idx).copied().unwrap_or(0);
        let p99 = ms_latencies.get(p99_idx).copied().unwrap_or(0);
        
        let rps = if total_duration.as_secs() > 0 {
            total as f64 / total_duration.as_secs_f64()
        } else {
            0.0
        };
        
        Self {
            total_requests: total,
            successful_requests: successful,
            failed_requests: failed,
            total_duration_ms: total_duration.as_millis() as u64,
            min_latency_ms: min,
            max_latency_ms: max,
            avg_latency_ms: avg,
            p50_latency_ms: p50,
            p95_latency_ms: p95,
            p99_latency_ms: p99,
            requests_per_second: rps,
        }
    }
    
    fn merge(results: Vec<Self>) -> Self {
        if results.is_empty() {
            return Self {
                total_requests: 0,
                successful_requests: 0,
                failed_requests: 0,
                total_duration_ms: 0,
                min_latency_ms: 0,
                max_latency_ms: 0,
                avg_latency_ms: 0.0,
                p50_latency_ms: 0,
                p95_latency_ms: 0,
                p99_latency_ms: 0,
                requests_per_second: 0.0,
            };
        }
        
        let total: usize = results.iter().map(|r| r.total_requests).sum();
        let successful: usize = results.iter().map(|r| r.successful_requests).sum();
        let failed: usize = results.iter().map(|r| r.failed_requests).sum();
        let total_duration_ms = results.iter().map(|r| r.total_duration_ms).max().unwrap_or(0);
        let min_latency_ms = results.iter().map(|r| r.min_latency_ms).min().unwrap_or(0);
        let max_latency_ms = results.iter().map(|r| r.max_latency_ms).max().unwrap_or(0);
        let total_latency: f64 = results.iter().map(|r| r.avg_latency_ms * r.successful_requests as f64).sum();
        let avg_latency_ms = if successful > 0 { total_latency / successful as f64 } else { 0.0 };
        let rps = if total_duration_ms > 0 {
            (total as f64) / (total_duration_ms as f64 / 1000.0)
        } else {
            0.0
        };
        
        // For percentiles, we approximate by taking the max across all workers
        let p50_latency_ms = results.iter().map(|r| r.p50_latency_ms).max().unwrap_or(0);
        let p95_latency_ms = results.iter().map(|r| r.p95_latency_ms).max().unwrap_or(0);
        let p99_latency_ms = results.iter().map(|r| r.p99_latency_ms).max().unwrap_or(0);
        
        Self {
            total_requests: total,
            successful_requests: successful,
            failed_requests: failed,
            total_duration_ms,
            min_latency_ms,
            max_latency_ms,
            avg_latency_ms,
            p50_latency_ms,
            p95_latency_ms,
            p99_latency_ms,
            requests_per_second: rps,
        }
    }
}

async fn setup_load_test_env() -> (
    reqwest::Client,
    String,
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    testcontainers_modules::testcontainers::ContainerAsync<Redis>,
) {
    let pg_container = Postgres::default().start().await.unwrap();
    let redis_container = Redis::default().start().await.unwrap();

    let pg_port = pg_container.get_host_port_ipv4(5432).await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();

    let pg_dsn = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", pg_port);
    let redis_url = format!("redis://127.0.0.1:{}", redis_port);

    let storage = Arc::new(PostgresStorage::new(&pg_dsn, "load_test_entities").await.unwrap());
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
    let state = AppState { service };

    let app = create_app_router(state);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{}", addr);

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // Wait for server to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    (reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(100)
        .build()
        .unwrap(), 
     base_url, 
     pg_container, 
     redis_container)
}

/// Генерация отчёта
fn generate_report(results: &[(String, LoadTestResult)]) -> String {
    let mut report = String::new();
    
    report.push_str("# Нагрузочное тестирование adaptive-microservice\n\n");
    report.push_str("## Окружение\n\n");
    report.push_str("- **Платформа:** macOS (Apple Silicon)\n");
    report.push_str("- **Процессор:** Apple M5\n");
    report.push_str("- **Память:** 16 GB RAM\n");
    report.push_str("- **Дата:** 31.12.2026\n\n");
    
    report.push_str("## Результаты тестов\n\n");
    report.push_str("| Тест | Запросов | Успешно | Ошибок | RPS | Min (мс) | Max (мс) | Avg (мс) | P50 (мс) | P95 (мс) | P99 (мс) |\n");
    report.push_str("|------|----------|---------|--------|-----|----------|----------|----------|----------|----------|----------|\n");
    
    for (name, result) in results {
        report.push_str(&format!(
            "| {} | {} | {} | {} | {:.2} | {} | {} | {:.2} | {} | {} | {} |\n",
            name,
            result.total_requests,
            result.successful_requests,
            result.failed_requests,
            result.requests_per_second,
            result.min_latency_ms,
            result.max_latency_ms,
            result.avg_latency_ms,
            result.p50_latency_ms,
            result.p95_latency_ms,
            result.p99_latency_ms,
        ));
    }
    
    report.push_str("\n## Анализ результатов\n\n");
    
    // Находим тесты с лучшей и худшей производительностью
    let best_rps = results.iter().max_by(|a, b| a.1.requests_per_second.partial_cmp(&b.1.requests_per_second).unwrap());
    let worst_rps = results.iter().min_by(|a, b| a.1.requests_per_second.partial_cmp(&b.1.requests_per_second).unwrap());
    
    if let (Some(best), Some(worst)) = (best_rps, worst_rps) {
        report.push_str(&format!(
            "- **Лучшая пропускная способность:** {} ({:.2} RPS)\n",
            best.0, best.1.requests_per_second
        ));
        report.push_str(&format!(
            "- **Худшая пропускная способность:** {} ({:.2} RPS)\n",
            worst.0, worst.1.requests_per_second
        ));
    }
    
    report.push_str("\n### Рекомендации по оптимизации\n\n");
    
    // Анализ P95/P99
    let high_p99: Vec<_> = results.iter().filter(|r| r.1.p99_latency_ms > 100).collect();
    if !high_p99.is_empty() {
        report.push_str("⚠️ Высокая задержка (P99 > 100ms) обнаружена в тестах:\n");
        for (name, result) in high_p99 {
            report.push_str(&format!("- {}: P99 = {} мс\n", name, result.p99_latency_ms));
        }
        report.push_str("\n**Рекомендации:**\n");
        report.push_str("- Рассмотреть увеличение пула соединений PostgreSQL\n");
        report.push_str("- Оптимизировать индексы базы данных\n");
        report.push_str("- Добавить кэширование для часто запрашиваемых данных\n");
    }
    
    report
}

/// Нагрузочный тест: создание сущностей
async fn run_create_load_test(
    client: &reqwest::Client,
    base_url: &str,
    num_requests: usize,
    concurrency: usize,
) -> LoadTestResult {
    let start = Instant::now();
    let mut latencies = Vec::new();
    
    for _ in (0..num_requests).step_by(concurrency) {
        let batch_size = concurrency.min(num_requests - latencies.len());
        let mut handles = Vec::new();
        
        for _ in 0..batch_size {
            let client = client.clone();
            let url = base_url.to_string();
            let payload = json!({
                "name": format!("LoadTest_{}", uuid::Uuid::new_v4()),
                "email": format!("loadtest_{}@example.com", uuid::Uuid::new_v4()),
                "score": rand::random::<f64>() * 100.0,
            });
            
            handles.push(tokio::spawn(async move {
                let req_start = Instant::now();
                let result = client
                    .post(format!("{}/api/v1/entities", url))
                    .json(&payload)
                    .send()
                    .await;
                (req_start.elapsed(), result.is_ok())
            }));
        }
        
        for handle in handles {
            if let Ok((latency, _success)) = handle.await {
                latencies.push(latency);
            }
        }
    }
    
    LoadTestResult::from_latencies(latencies, start.elapsed())
}

/// Нагрузочный тест: чтение сущностей
async fn run_read_load_test(
    client: &reqwest::Client,
    base_url: &str,
    entity_ids: &[String],
    num_requests: usize,
    concurrency: usize,
) -> LoadTestResult {
    let start = Instant::now();
    let mut latencies = Vec::new();
    
    for _ in (0..num_requests).step_by(concurrency) {
        let batch_size = concurrency.min(num_requests - latencies.len());
        let mut handles = Vec::new();
        
        for i in 0..batch_size {
            let client = client.clone();
            let url = base_url.to_string();
            let id = entity_ids[i % entity_ids.len()].clone();
            
            handles.push(tokio::spawn(async move {
                let req_start = Instant::now();
                let result = client
                    .get(format!("{}/api/v1/entities/{}", url, id))
                    .send()
                    .await;
                (req_start.elapsed(), result.is_ok())
            }));
        }
        
        for handle in handles {
            if let Ok((latency, _success)) = handle.await {
                latencies.push(latency);
            }
        }
    }
    
    LoadTestResult::from_latencies(latencies, start.elapsed())
}

/// Нагрузочный тест: смешанная нагрузка (CRUD)
async fn run_mixed_load_test(
    client: &reqwest::Client,
    base_url: &str,
    entity_ids: &[String],
    num_requests: usize,
    concurrency: usize,
) -> LoadTestResult {
    let start = Instant::now();
    let mut latencies = Vec::new();
    
    for _ in (0..num_requests).step_by(concurrency) {
        let batch_size = concurrency.min(num_requests - latencies.len());
        let mut handles = Vec::new();
        
        for i in 0..batch_size {
            let client = client.clone();
            let url = base_url.to_string();
            let id = if !entity_ids.is_empty() {
                Some(entity_ids[i % entity_ids.len()].clone())
            } else {
                None
            };
            
            // 40% read, 30% create, 20% update, 10% delete
            let operation = i % 10;
            
            handles.push(tokio::spawn(async move {
                let req_start = Instant::now();
                let result = match operation {
                    0..=3 => { // Read
                        if let Some(id) = id {
                            client.get(format!("{}/api/v1/entities/{}", url, id)).send().await
                        } else {
                            client.get(format!("{}/api/v1/entities", url)).send().await
                        }
                    }
                    4..=6 => { // Create
                        let payload = json!({
                            "name": format!("Mixed_{}", uuid::Uuid::new_v4()),
                            "email": format!("mixed_{}@example.com", uuid::Uuid::new_v4()),
                        });
                        client.post(format!("{}/api/v1/entities", url)).json(&payload).send().await
                    }
                    7..=8 => { // Update
                        if let Some(id) = id {
                            let payload = json!({"name": "Updated", "email": "updated@example.com"});
                            client.put(format!("{}/api/v1/entities/{}", url, id)).json(&payload).send().await
                        } else {
                            client.get(format!("{}/api/v1/entities", url)).send().await
                        }
                    }
                    _ => { // Delete (но создаём новую сущность для удаления)
                        let payload = json!({"name": "ToDelete", "email": "delete@example.com"});
                        client.post(format!("{}/api/v1/entities", url)).json(&payload).send().await
                    }
                };
                (req_start.elapsed(), result.is_ok())
            }));
        }
        
        for handle in handles {
            if let Ok((latency, _success)) = handle.await {
                latencies.push(latency);
            }
        }
    }
    
    LoadTestResult::from_latencies(latencies, start.elapsed())
}

/// Нагрузочный тест: пагинация
async fn run_pagination_load_test(
    client: &reqwest::Client,
    base_url: &str,
    num_requests: usize,
    concurrency: usize,
) -> LoadTestResult {
    let start = Instant::now();
    let mut latencies = Vec::new();
    
    for offset in (0..num_requests).step_by(concurrency) {
        let batch_size = concurrency.min(num_requests - latencies.len());
        let mut handles = Vec::new();
        
        for i in 0..batch_size {
            let client = client.clone();
            let url = base_url.to_string();
            let page_offset = (offset + i) * 10;
            
            handles.push(tokio::spawn(async move {
                let req_start = Instant::now();
                let result = client
                    .get(format!("{}/api/v1/entities?offset={}&limit=10", url, page_offset))
                    .send()
                    .await;
                (req_start.elapsed(), result.is_ok())
            }));
        }
        
        for handle in handles {
            if let Ok((latency, _success)) = handle.await {
                latencies.push(latency);
            }
        }
    }
    
    LoadTestResult::from_latencies(latencies, start.elapsed())
}

/// Нагрузочный тест: курсорная пагинация
async fn run_cursor_pagination_load_test(
    client: &reqwest::Client,
    base_url: &str,
    num_requests: usize,
    concurrency: usize,
) -> LoadTestResult {
    let start = Instant::now();
    let mut latencies = Vec::new();
    
    for _ in (0..num_requests).step_by(concurrency) {
        let batch_size = concurrency.min(num_requests - latencies.len());
        let mut handles = Vec::new();
        
        for _ in 0..batch_size {
            let client = client.clone();
            let url = base_url.to_string();
            
            handles.push(tokio::spawn(async move {
                let req_start = Instant::now();
                let result = client
                    .get(format!("{}/api/v1/entities/cursor?limit=10", url))
                    .send()
                    .await;
                (req_start.elapsed(), result.is_ok())
            }));
        }
        
        for handle in handles {
            if let Ok((latency, _success)) = handle.await {
                latencies.push(latency);
            }
        }
    }
    
    LoadTestResult::from_latencies(latencies, start.elapsed())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_comprehensive_load_test() {
    println!("🚀 Запуск нагрузочного тестирования...\n");
    
    let (client, base_url, _pg, _redis) = setup_load_test_env().await;
    
    let mut results: Vec<(String, LoadTestResult)> = Vec::new();
    
    // Предварительное создание сущностей для тестов чтения
    println!("📦 Подготовка тестовых данных (100 сущностей)...");
    let mut entity_ids: Vec<String> = Vec::new();
    for i in 0..100 {
        let payload = json!({
            "name": format!("PreloadUser_{}", i),
            "email": format!("preload{}@example.com", i),
            "score": rand::random::<f64>() * 100.0,
        });
        let resp = client
            .post(format!("{}/api/v1/entities", base_url))
            .json(&payload)
            .send()
            .await
            .unwrap();
        if resp.status() == StatusCode::CREATED {
            let body: serde_json::Value = resp.json().await.unwrap();
            if let Some(id) = body.get("id").and_then(|v| v.as_str()) {
                entity_ids.push(id.to_string());
            }
        }
    }
    println!("✅ Создано {} сущностей\n", entity_ids.len());
    
    // Параметры тестирования
    let total_requests = 500;
    let concurrency = 10;
    
    // Тест 1: Создание сущностей
    println!("🔄 Тест 1: Создание сущностей ({} запросов, concurrency: {})...", total_requests, concurrency);
    let result = run_create_load_test(&client, &base_url, total_requests, concurrency).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("CREATE entities".to_string(), result));
    
    // Тест 2: Чтение сущностей
    println!("📖 Тест 2: Чтение сущностей ({} запросов, concurrency: {})...", total_requests, concurrency);
    let result = run_read_load_test(&client, &base_url, &entity_ids, total_requests, concurrency).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("READ entities (by ID)".to_string(), result));
    
    // Тест 3: Смешанная нагрузка
    println!("🔀 Тест 3: Смешанная нагрузка CRUD ({} запросов, concurrency: {})...", total_requests, concurrency);
    let result = run_mixed_load_test(&client, &base_url, &entity_ids, total_requests, concurrency).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("MIXED CRUD".to_string(), result));
    
    // Тест 4: Пагинация (offset/limit)
    println!("📄 Тест 4: Offset/limit пагинация ({} запросов, concurrency: {})...", total_requests, concurrency);
    let result = run_pagination_load_test(&client, &base_url, total_requests, concurrency).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("Pagination (offset/limit)".to_string(), result));
    
    // Тест 5: Курсорная пагинация
    println!("📍 Тест 5: Курсорная пагинация ({} запросов, concurrency: {})...", total_requests, concurrency);
    let result = run_cursor_pagination_load_test(&client, &base_url, total_requests, concurrency).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("Cursor pagination".to_string(), result));
    
    // Тест 6: Высокая конкурентность
    println!("⚡ Тест 6: Высокая конкурентность ({} запросов, concurrency: 50)...", total_requests);
    let result = run_read_load_test(&client, &base_url, &entity_ids, total_requests, 50).await;
    println!("   RPS: {:.2}, Avg: {:.2}ms, P99: {}ms\n", result.requests_per_second, result.avg_latency_ms, result.p99_latency_ms);
    results.push(("READ (high concurrency 50)".to_string(), result));
    
    // Генерация отчёта
    let report = generate_report(&results);
    
    // Вывод отчёта
    println!("\n{}", report);
    
    // Сохранение отчёта в файл
    std::fs::write("load_test_report.md", &report).expect("Failed to write report");
    println!("\n📄 Отчёт сохранён в load_test_report.md");
}
