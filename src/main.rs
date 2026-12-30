use std::sync::Arc;
use adaptive_microservice::{
    adapters::{KafkaBus, PostgresStorage, RedisAdapter, RedisMode},
    application::EntityService,
    config::AppConfig,
    create_app_router,
    domain::ConfigSchemaMigrator,
    port::{Cache, EventBus, Storage},
    AppState,
};
use tokio::net::TcpListener;
use tracing_subscriber::{fmt, EnvFilter};
use tracing_appender::rolling::{RollingFileAppender, Rotation};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg_raw = std::fs::read_to_string("config/config.yaml")
        .or_else(|_| std::fs::read_to_string("config.yaml"))?;
    let cfg: AppConfig = serde_yaml::from_str(&cfg_raw)?;

    // Настройка логирования в зависимости от конфигурации мониторинга
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| {
            let level = cfg.logging.as_ref()
                .and_then(|l| l.level.as_ref())
                .map(|s| s.as_str())
                .unwrap_or("info");
            EnvFilter::new(level)
        });

    if cfg.use_file_logging() {
        // Логирование в файл (Promtail/Loki/Grafana отключены)
        let log_path = cfg.logging.as_ref()
            .and_then(|l| l.file.clone())
            .unwrap_or_else(|| "logs/app.log".to_string());
        
        let path = std::path::Path::new(&log_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        
        let file_appender = RollingFileAppender::new(Rotation::DAILY, 
            path.parent().unwrap_or(std::path::Path::new(".")),
            path.file_name().unwrap_or(std::ffi::OsStr::new("app.log"))
        );
        
        fmt()
            .with_target(false)
            .with_thread_names(true)
            .with_file(true)
            .with_line_number(true)
            .with_env_filter(filter)
            .with_writer(file_appender)
            .init();
        
        tracing::info!("Logging to file: {} (Promtail/Loki/Grafana disabled)", log_path);
    } else {
        // Стандартное JSON логирование для Grafana/Loki
        fmt()
            .json()
            .with_target(false)
            .with_thread_names(true)
            .with_file(true)
            .with_line_number(true)
            .with_env_filter(filter)
            .init();
        
        tracing::info!("JSON logging enabled for Promtail/Loki/Grafana");
    }

    let storage = Arc::new(PostgresStorage::new(&cfg.postgres.dsn, &cfg.postgres.table).await?);
    storage.connect().await?;

    // Кэш: создаём только если включён модуль и есть конфигурация
    let cache: Option<Arc<dyn Cache>> = if cfg.modules.cache {
        cfg.redis.as_ref().map(|r| {
            let mode = if r.mode == "storage" {
                RedisMode::Storage
            } else {
                RedisMode::Cache { ttl_secs: r.ttl }
            };
            Arc::new(RedisAdapter::new(&r.url, mode).unwrap()) as Arc<dyn Cache>
        })
    } else {
        tracing::info!("Cache module is disabled");
        None
    };

    // Kafka и Kafka UI
    let bus: Option<Arc<dyn EventBus>> = cfg.kafka.as_ref().map(|k| {
        Arc::new(KafkaBus::new(&k.brokers, &k.group).unwrap()) as Arc<dyn EventBus>
    });
    
    if cfg.kafka_ui_enabled() {
        tracing::info!("Kafka UI is enabled");
    } else if cfg.kafka.is_some() {
        tracing::info!("Kafka UI is disabled (Kafka bus is active)");
    }

    let user_schema = cfg
        .schemas
        .iter()
        .find(|s| s.name == "user")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("user schema not found"))?;

    let migrator = Arc::new(ConfigSchemaMigrator::new(user_schema.clone()));
    
    // Создаем индексы из конфигурации
    if !user_schema.indexes.is_empty() {
        storage.create_indexes(&user_schema.indexes).await?;
        tracing::info!("Created {} indexes for schema '{}'", user_schema.indexes.len(), user_schema.name);
    }
    
    let service = Arc::new(EntityService::new(storage, cache, bus, migrator, "user".to_string()));

    // HTTP API: запускаем только если включён модуль
    if cfg.modules.http_api {
        let state = AppState { service };
        let app = create_app_router(state);

        let addr = format!("{}:{}", cfg.api.host, cfg.api.port);
        let listener = TcpListener::bind(&addr).await?;
        tracing::info!("API listening on {}", addr);
        
        axum::serve(listener, app).await?;
    } else {
        tracing::info!("HTTP API module is disabled, running without server");
        tokio::signal::ctrl_c().await?;
        tracing::info!("Shutting down...");
    }

    Ok(())
}
