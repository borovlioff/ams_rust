use adaptive_microservice::config::{AppConfig, ModulesConfig, MonitoringConfig};

/// Тест: парсинг конфигурации с включёнными модулями
#[test]
fn test_parse_config_all_enabled() {
    let yaml = r#"
modules:
  cache: true
  http_api: true
  kafka_ui: true

monitoring:
  grafana: true
  loki: true
  promtail: true

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    
    assert!(cfg.modules.cache);
    assert!(cfg.modules.http_api);
    assert!(cfg.modules.kafka_ui);
    
    let monitoring = cfg.monitoring.as_ref().unwrap();
    assert!(monitoring.grafana);
    assert!(monitoring.loki);
    assert!(monitoring.promtail);
}

/// Тест: парсинг конфигурации с отключёнными модулями
#[test]
fn test_parse_config_all_disabled() {
    let yaml = r#"
modules:
  cache: false
  http_api: false
  kafka_ui: false

monitoring:
  grafana: false
  loki: false
  promtail: false

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

logging:
  file: "/var/log/app.log"
  level: "debug"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    
    assert!(!cfg.modules.cache);
    assert!(!cfg.modules.http_api);
    assert!(!cfg.modules.kafka_ui);
    
    let monitoring = cfg.monitoring.as_ref().unwrap();
    assert!(!monitoring.grafana);
    assert!(!monitoring.loki);
    assert!(!monitoring.promtail);
    
    let logging = cfg.logging.as_ref().unwrap();
    assert_eq!(logging.file, Some("/var/log/app.log".to_string()));
    assert_eq!(logging.level, Some("debug".to_string()));
}

/// Тест: значения по умолчанию для модулей (все true)
#[test]
fn test_modules_default_values() {
    let yaml = r#"
api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    
    // Проверяем значения по умолчанию
    assert!(cfg.modules.cache, "cache должен быть true по умолчанию");
    assert!(cfg.modules.http_api, "http_api должен быть true по умолчанию");
    assert!(cfg.modules.kafka_ui, "kafka_ui должен быть true по умолчанию");
}

/// Тест: значения по умолчанию для мониторинга
#[test]
fn test_monitoring_default_values() {
    let yaml = r#"
modules:
  cache: true

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    
    // monitoring не указан, должен быть None
    assert!(cfg.monitoring.is_none());
}

/// Тест: use_file_logging возвращает false когда весь мониторинг включён
#[test]
fn test_use_file_logging_all_enabled() {
    let cfg = create_test_config_with_monitoring(true, true, true);
    assert!(!cfg.use_file_logging(), "Файловое логирование НЕ нужно когда весь мониторинг включён");
}

/// Тест: use_file_logging возвращает true когда grafana отключена
#[test]
fn test_use_file_logging_grafana_disabled() {
    let cfg = create_test_config_with_monitoring(false, true, true);
    assert!(cfg.use_file_logging(), "Файловое логирование нужно когда grafana отключена");
}

/// Тест: use_file_logging возвращает true когда loki отключен
#[test]
fn test_use_file_logging_loki_disabled() {
    let cfg = create_test_config_with_monitoring(true, false, true);
    assert!(cfg.use_file_logging(), "Файловое логирование нужно когда loki отключен");
}

/// Тест: use_file_logging возвращает true когда promtail отключен
#[test]
fn test_use_file_logging_promtail_disabled() {
    let cfg = create_test_config_with_monitoring(true, true, false);
    assert!(cfg.use_file_logging(), "Файловое логирование нужно когда promtail отключен");
}

/// Тест: use_file_logging возвращает true когда весь мониторинг отключен
#[test]
fn test_use_file_logging_all_disabled() {
    let cfg = create_test_config_with_monitoring(false, false, false);
    assert!(cfg.use_file_logging(), "Файловое логирование нужно когда весь мониторинг отключен");
}

/// Тест: use_file_logging возвращает false когда monitoring не указан
#[test]
fn test_use_file_logging_no_monitoring_section() {
    let yaml = r#"
api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    // Когда monitoring не указан, use_file_logging возвращает false
    assert!(!cfg.use_file_logging(), "Без секции monitoring - использовать JSON логирование");
}

/// Тест: kafka_ui_enabled возвращает true когда kafka_ui включен и kafka настроена
#[test]
fn test_kafka_ui_enabled_with_kafka() {
    let yaml = r#"
modules:
  kafka_ui: true

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

kafka:
  brokers: "localhost:9092"
  group: "test-group"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    assert!(cfg.kafka_ui_enabled(), "Kafka UI должна быть включена");
}

/// Тест: kafka_ui_enabled возвращает false когда kafka_ui отключен
#[test]
fn test_kafka_ui_disabled_explicitly() {
    let yaml = r#"
modules:
  kafka_ui: false

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

kafka:
  brokers: "localhost:9092"
  group: "test-group"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    assert!(!cfg.kafka_ui_enabled(), "Kafka UI должна быть отключена");
}

/// Тест: kafka_ui_enabled возвращает false когда kafka не настроена
#[test]
fn test_kafka_ui_disabled_no_kafka_config() {
    let yaml = r#"
modules:
  kafka_ui: true

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    assert!(!cfg.kafka_ui_enabled(), "Kafka UI должна быть отключена без конфигурации Kafka");
}

/// Тест: частичное отключение мониторинга
#[test]
fn test_partial_monitoring_disable() {
    // Только grafana отключена
    let cfg = create_test_config_with_monitoring(false, true, true);
    assert!(cfg.use_file_logging());
    
    // Только loki отключен
    let cfg = create_test_config_with_monitoring(true, false, true);
    assert!(cfg.use_file_logging());
    
    // Только promtail отключен
    let cfg = create_test_config_with_monitoring(true, true, false);
    assert!(cfg.use_file_logging());
}

/// Тест: конфигурация логирования с файлом и уровнем
#[test]
fn test_logging_config_full() {
    let yaml = r#"
api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

logging:
  file: "/var/log/ams/app.log"
  level: "debug"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    let logging = cfg.logging.as_ref().unwrap();
    
    assert_eq!(logging.file, Some("/var/log/ams/app.log".to_string()));
    assert_eq!(logging.level, Some("debug".to_string()));
}

/// Тест: конфигурация логирования без файла
#[test]
fn test_logging_config_without_file() {
    let yaml = r#"
api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

logging:
  level: "trace"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    let logging = cfg.logging.as_ref().unwrap();
    
    assert_eq!(logging.file, None);
    assert_eq!(logging.level, Some("trace".to_string()));
}

/// Тест: комбинация отключённых модулей
#[test]
fn test_multiple_modules_disabled() {
    let yaml = r#"
modules:
  cache: false
  http_api: true
  kafka_ui: false

monitoring:
  grafana: false
  loki: false
  promtail: false

api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://user:pass@localhost:5432/app"
  table: "entities"

redis:
  url: "redis://localhost:6379"
  mode: "cache"
  ttl: 3600

kafka:
  brokers: "localhost:9092"
  group: "test-group"

logging:
  file: "logs/app.log"
  level: "info"

schemas: []
"#;
    
    let cfg: AppConfig = serde_yaml::from_str(yaml).unwrap();
    
    // Модули
    assert!(!cfg.modules.cache);
    assert!(cfg.modules.http_api);
    assert!(!cfg.modules.kafka_ui);
    
    // Мониторинг
    assert!(cfg.use_file_logging());
    
    // Kafka UI
    assert!(!cfg.kafka_ui_enabled(), "Kafka UI отключена даже при наличии Kafka конфигурации");
    
    // Redis конфигурация есть, но кэш отключен
    assert!(cfg.redis.is_some());
}

// ============ Вспомогательные функции ============

fn create_test_config_with_monitoring(grafana: bool, loki: bool, promtail: bool) -> AppConfig {
    AppConfig {
        modules: ModulesConfig {
            cache: true,
            http_api: true,
            kafka_ui: true,
        },
        api: adaptive_microservice::config::ApiConfig {
            host: "0.0.0.0".to_string(),
            port: 3000,
        },
        postgres: adaptive_microservice::config::PgConfig {
            dsn: "postgres://user:pass@localhost:5432/app".to_string(),
            table: "entities".to_string(),
        },
        redis: None,
        kafka: None,
        logging: None,
        monitoring: Some(MonitoringConfig {
            grafana,
            loki,
            promtail,
        }),
        schemas: vec![],
    }
}
