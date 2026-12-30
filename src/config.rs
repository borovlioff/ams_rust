use serde::Deserialize;
use crate::domain::SchemaConfig;

#[derive(Deserialize, Clone)]
pub struct AppConfig {
    #[serde(default)]
    pub modules: ModulesConfig,
    pub api: ApiConfig,
    pub postgres: PgConfig,
    pub redis: Option<RedisConfig>,
    pub kafka: Option<KafkaConfig>,
    pub logging: Option<LoggingConfig>,
    pub monitoring: Option<MonitoringConfig>,
    pub schemas: Vec<SchemaConfig>,
}

#[derive(Deserialize, Clone)]
pub struct ModulesConfig {
    #[serde(default = "default_true")]
    pub cache: bool,
    #[serde(default = "default_true")]
    pub http_api: bool,
    #[serde(default = "default_true")]
    pub kafka_ui: bool,
}

impl Default for ModulesConfig {
    fn default() -> Self {
        Self {
            cache: true,
            http_api: true,
            kafka_ui: true,
        }
    }
}

#[derive(Deserialize, Clone)]
pub struct MonitoringConfig {
    #[serde(default = "default_true")]
    pub grafana: bool,
    #[serde(default = "default_true")]
    pub loki: bool,
    #[serde(default = "default_true")]
    pub promtail: bool,
}

fn default_true() -> bool { true }

#[derive(Deserialize, Clone)]
pub struct ApiConfig { 
    pub host: String, 
    pub port: u16 
}

#[derive(Deserialize, Clone)]
pub struct PgConfig { 
    pub dsn: String, 
    pub table: String 
}

#[derive(Deserialize, Clone)]
pub struct RedisConfig { 
    pub url: String, 
    pub mode: String, 
    pub ttl: u64 
}

#[derive(Deserialize, Clone)]
pub struct KafkaConfig { 
    pub brokers: String, 
    pub group: String 
}

#[derive(Deserialize, Clone)]
pub struct LoggingConfig {
    pub file: Option<String>,
    pub level: Option<String>,
}

impl AppConfig {
    /// Возвращает true если нужно использовать файловое логирование
    pub fn use_file_logging(&self) -> bool {
        self.monitoring.as_ref()
            .map(|m| !m.grafana || !m.loki || !m.promtail)
            .unwrap_or(false)
    }
    
    /// Возвращает true если Kafka UI включён и Kafka настроена
    pub fn kafka_ui_enabled(&self) -> bool {
        self.modules.kafka_ui && self.kafka.is_some()
    }
}