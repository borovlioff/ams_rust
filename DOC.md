# AMS Rust - Adaptive Microservice

Документация проекта адаптивного микросервиса на Rust.

---

## Структура проекта

```
ams_rust/
├── src/
│   ├── domain/           # Доменный слой
│   ├── port/             # Порты (интерфейсы)
│   ├── adapters/         # Адаптеры (реализации)
│   ├── application/      # Сервисы приложения
│   ├── config.rs         # Конфигурация
│   ├── lib.rs            # API маршруты и типы
│   └── main.rs           # Точка входа
├── tests/
│   ├── storage_tests.rs  # Тесты хранилищ
│   └── api_integration.rs # Интеграционные тесты API
├── config.yaml           # Конфигурационный файл
├── Cargo.toml            # Зависимости
└── DOC.md                # Документация
```

---

## Файлы системы

### Domain Layer (`src/domain/`)

#### `entity.rs`
Основные доменные типы:

| Тип | Описание |
|-----|----------|
| `EntityId` | Alias для String, идентификатор сущности |
| `NewEntity` | Alias для HashMap<String, JsonValue>, данные для создания |
| `Entity` | Сущность с полями `id` и `data` (динамические поля) |
| `Cursor` | Курсор для пагинации, кодируется в base64 |
| `DomainError` | Ошибки домена: ValidationError, NotFound, StorageError, DatabaseError, SerializationError |

```rust
pub struct Entity {
    pub id: EntityId,
    pub data: HashMap<String, serde_json::Value>,
}
```

#### `schema.rs`
Система схем и типов полей PostgreSQL:

| Тип | Описание |
|-----|----------|
| `SchemaConfig` | Конфигурация схемы: name, entity_type, versions, indexes |
| `EntityType` | Тип сущности: Default, Temporal, Hierarchical, Versioned |
| `SchemaVersionDef` | Определение версии схемы с полями и миграциями |
| `FieldDefinition` | Определение поля: type, required, unique, indexed, constraints |
| `FieldType` | 35+ типов PostgreSQL (см. ниже) |
| `IndexDefinition` | Определение индекса: name, fields, unique, type |
| `IndexType` | Типы индексов: BTree, Hash, Gin, Gist, SpGist, Brin |
| `EntityReference` | Ссылка на другую сущность с on_delete action |
| `SchemaMigrator` | Trait для миграции схем между версиями |
| `ConfigSchemaMigrator` | Реализация мигратора на основе конфигурации |

**Поддерживаемые типы полей (FieldType):**

| Категория | Типы |
|-----------|------|
| Символьные | `Text`, `CharacterVarying(n)`, `Character(n)` |
| Числовые | `SmallInteger`, `Integer`, `BigInteger`, `Decimal`, `Numeric`, `Real`, `DoublePrecision`, `SmallSerial`, `Serial`, `BigSerial` |
| Дата/время | `Date`, `Time`, `Timestamp`, `Interval` |
| JSON | `Json`, `Jsonb` |
| Массивы | `Array { element_type, dimensions }` |
| Сетевые | `Inet`, `Cidr`, `MacAddr`, `MacAddr8` |
| Битовые | `Bit { length, varying }` |
| Геометрические | `Point`, `Line`, `Lseg`, `Box`, `Path`, `Polygon`, `Circle` |
| Диапазонные | `Int4Range`, `Int8Range`, `NumRange`, `TsRange`, `TstzRange`, `DateRange` |
| Прочие | `Boolean`, `Uuid`, `Money`, `ByteA`, `Xml`, `TsVector`, `TsQuery`, `Composite`, `Unknown` |

---

### Port Layer (`src/port/`)

Порты определяют интерфейсы для взаимодействия с внешними системами.

#### `storage.rs`
Trait для хранилища сущностей:

```rust
#[async_trait]
pub trait Storage: Send + Sync {
    async fn connect(&self) -> anyhow::Result<()>;
    async fn disconnect(&self) -> anyhow::Result<()>;
    async fn get(&self, id: &EntityId) -> Result<Option<(Entity, SchemaVersion)>, DomainError>;
    async fn get_all(&self, offset: usize, limit: usize) -> Result<Vec<(Entity, SchemaVersion)>, DomainError>;
    async fn get_all_cursor(&self, cursor: Option<String>, limit: usize) -> Result<(Vec<(Entity, SchemaVersion, DateTime<Utc>)>, bool), DomainError>;
    async fn insert(&self, entity: &Entity, version: SchemaVersion) -> Result<(), DomainError>;
    async fn update(&self, entity: &Entity, version: SchemaVersion) -> Result<bool, DomainError>;
    async fn delete(&self, id: &EntityId) -> Result<bool, DomainError>;
    async fn count(&self) -> Result<usize, DomainError>;
}
```

#### `cache.rs`
Trait для кэширования:

```rust
#[async_trait]
pub trait Cache: Send + Sync {
    async fn get(&self, key: &str) -> anyhow::Result<Option<String>>;
    async fn set(&self, key: &str, value: &str, ttl_secs: Option<u64>) -> anyhow::Result<()>;
    async fn del(&self, key: &str) -> anyhow::Result<()>;
    async fn ping(&self) -> anyhow::Result<()>;
}
```

#### `events.rs`
Trait для событийной шины и доменные события:

```rust
#[async_trait]
pub trait EventBus: Send + Sync {
    async fn publish(&self, topic: &str, key: &str, payload: &str) -> anyhow::Result<()>;
    async fn subscribe(&self, topic: &str, handler: EventHandler) -> anyhow::Result<()>;
}

#[derive(Debug, Serialize)]
pub struct DomainEvent {
    pub event_type: String,
    pub entity_id: String,
    pub schema_version: u32,
    pub payload: serde_json::Value,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}
```

---

### Adapters Layer (`src/adapters/`)

Адаптеры реализуют порты для конкретных технологий.

#### `postgres.rs`
Реализация Storage на PostgreSQL:

| Метод | Описание |
|-------|----------|
| `new(dsn, table)` | Создание подключения к БД |
| `create_indexes(indexes)` | Создание индексов из конфигурации |
| `connect()` | Создание таблицы с полями: id, data (JSONB), schema_version, created_at |
| `get()` | Получение сущности по ID |
| `get_all()` | Список с offset/limit пагинацией |
| `get_all_cursor()` | Cursor-based пагинация для больших объёмов |
| `insert()` | Вставка с автоматическим created_at |
| `update()` | Обновление данных |
| `delete()` | Удаление по ID |
| `count()` | Подсчёт записей |

**Структура таблицы:**
```sql
CREATE TABLE entities (
    id TEXT PRIMARY KEY,
    data JSONB NOT NULL,
    schema_version INT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

#### `redis.rs`
Реализация Cache на Redis:

| Режим | Описание |
|-------|----------|
| `Cache { ttl_secs }` | Кэш с автоматическим TTL |
| `Storage` | Постоянное хранение без TTL |

| Метод | Описание |
|-------|----------|
| `new(url, mode)` | Создание подключения |
| `get()` | Получение значения по ключу |
| `set()` | Установка значения с опциональным TTL |
| `del()` | Удаление ключа |
| `ping()` | Проверка соединения |

#### `kafka.rs`
Реализация EventBus на Apache Kafka:

| Метод | Описание |
|-------|----------|
| `new(brokers, group_id)` | Создание producer/consumer |
| `publish(topic, key, payload)` | Публикация события |
| `subscribe(topic, handler)` | Подписка на события топика |

**Формат события:**
```json
{
  "event_type": "EntityCreated",
  "entity_id": "uuid",
  "schema_version": 1,
  "payload": { "name": "value" },
  "timestamp": "2024-01-01T00:00:00Z"
}
```

---

### Application Layer (`src/application/`)

#### `service.rs`
Сервис для работы с сущностями:

```rust
pub struct EntityService {
    storage: Arc<dyn Storage>,
    cache: Option<Arc<dyn Cache>>,
    bus: Option<Arc<dyn EventBus>>,
    migrator: Arc<dyn SchemaMigrator>,
    schema_name: String,
}
```

| Метод | Описание |
|-------|----------|
| `get(id)` | Получение сущности (с кэшированием и миграцией) |
| `get_all(offset, limit)` | Список сущностей |
| `get_all_paginated(offset, limit)` | Список с total count |
| `get_all_cursor(cursor, limit)` | Cursor-based пагинация |
| `add(data)` | Создание сущности (с событием) |
| `update(id, data)` | Обновление (с инвалидацией кэша) |
| `delete(id)` | Удаление (с инвалидацией кэша) |

**Особенности:**
- Автоматическая миграция данных при получении старой версии
- Кэширование при чтении
- Инвалидация кэша при обновлении/удалении
- Публикация событий при создании

---

### API Layer (`src/lib.rs`)

REST API на Axum:

| Endpoint | Method | Описание | Запрос/Ответ |
|----------|--------|----------|--------------|
| `/health` | GET | Health check | `200 OK` |
| `/api/v1/entities` | GET | Список сущностей | `PaginatedResponse` |
| `/api/v1/entities` | POST | Создание | `NewEntity` → `Entity` |
| `/api/v1/entities/:id` | GET | Получение по ID | `Entity` |
| `/api/v1/entities/:id` | PUT | Обновление | `NewEntity` → `Entity` |
| `/api/v1/entities/:id` | DELETE | Удаление | `204 No Content` |
| `/api/v1/entities/cursor` | GET | Cursor пагинация | `CursorResponse` |

**Типы ответов:**

```rust
// Offset-based пагинация
struct PaginatedResponse<T> {
    data: Vec<T>,
    total: usize,
    offset: usize,
    limit: usize,
}

// Cursor-based пагинация
struct CursorResponse<T> {
    data: Vec<T>,
    next_cursor: Option<String>,  // base64 encoded
    has_more: bool,
}
```

**Коды ответов:**
- `200 OK` - успешный запрос
- `201 Created` - сущность создана
- `204 No Content` - успешное удаление
- `400 Bad Request` - ошибка валидации
- `404 Not Found` - сущность не найдена
- `500 Internal Server Error` - внутренняя ошибка

---

### Configuration (`src/config.rs`)

```rust
struct AppConfig {
    api: ApiConfig,           // host, port
    postgres: PgConfig,       // dsn, table
    redis: Option<RedisConfig>, // url, mode, ttl
    kafka: Option<KafkaConfig>, // brokers, group
    schemas: Vec<SchemaConfig>, // определения схем
}
```

**Пример config.yaml:**
```yaml
api:
  host: "0.0.0.0"
  port: 8080

postgres:
  dsn: "postgres://user:pass@localhost/ams"
  table: "entities"

redis:
  url: "redis://localhost:6379"
  mode: "cache"
  ttl: 3600

kafka:
  brokers: "localhost:9092"
  group: "ams-consumer"

schemas:
  - name: "user"
    entity_type: "default"
    current_version: 1
    versions:
      - version: 1
        fields:
          name:
            type: "text"
            required: true
            indexed: true
          email:
            type: "character_varying"
            required: true
            unique: true
    indexes:
      - name: "idx_email"
        fields:
          - name: "email"
            order: "asc"
        unique: true
        type: "btree"
```

---

### Entry Point (`src/main.rs`)

Процедура запуска:
1. Инициализация JSON-логирования с tracing
2. Загрузка конфигурации из YAML
3. Подключение к PostgreSQL
4. Подключение к Redis (опционально)
5. Подключение к Kafka (опционально)
6. Создание индексов из конфигурации схем
7. Запуск HTTP-сервера

**Формат логов:**
```json
{
  "timestamp": "2024-01-01T00:00:00Z",
  "level": "INFO",
  "message": "API listening on 0.0.0.0:8080",
  "thread": "main",
  "file": "main.rs",
  "line": 71
}
```

---

## Возможности системы

### 1. Динамические схемы
- Определение структуры данных через YAML-конфигурацию
- Поддержка 35+ типов PostgreSQL
- Валидация полей: required, unique, indexed, min, max, pattern
- Ссылки между сущностями с cascade/set_null/restrict

### 2. Версионирование и миграции
- Хранение версии схемы для каждой сущности
- Автоматическая миграция при чтении старых данных
- Настраиваемые правила миграции между версиями

### 3. Индексы
- Создание индексов из конфигурации
- Типы: BTree, Hash, Gin, Gist, SpGist, Brin
- Поддержка UNIQUE индексов
- Настройка порядка сортировки (ASC, DESC, NULLS FIRST/LAST)

### 4. Кэширование
- Redis в режиме Cache (с TTL) или Storage
- Автоматическое кэширование при чтении
- Инвалидация при обновлении/удалении

### 5. Событийная модель
- Публикация событий создания в Kafka
- Доменные события с типом, ID, версией, payload, timestamp
- Возможность подписки на события

### 6. Пагинация
- **Offset-based**: классическая с offset/limit и total count
- **Cursor-based**: эффективная для больших объёмов, возвращает next_cursor и has_more

### 7. Мониторинг
- JSON-логирование с file:line
- Health check endpoint
- Prometheus metrics (зависимости)

### 8. Тестирование
- Unit-тесты для типов полей (11 тестов)
- Интеграционные API тесты (6 тестов)
- Storage тесты с testcontainers (3 теста)

---

## Метрики и Observability

Система использует:
- `tracing` для структурированных логов
- `tracing-subscriber` с JSON форматом
- `metrics` для сбора метрик
- `metrics-exporter-prometheus` для экспорта в Prometheus

---

## Безопасность

- Переменные окружения для секретов (через конфигурацию)
- Параметризованные SQL-запросы (защита от SQL injection)
- Валидация входных данных через схемы

---

## Масштабируемость

- Асинхронная архитектура на Tokio
- Пул соединений PostgreSQL (максимум 10)
- Redis с connection manager
- Kafka для событийной архитектуры

---

## Зависимости

| Категория | Библиотеки |
|-----------|------------|
| Runtime | tokio, axum, tower |
| Database | sqlx (postgres), redis |
| Messaging | rdkafka |
| Serialization | serde, serde_json, serde_yaml |
| Logging | tracing, tracing-subscriber |
| Metrics | metrics, metrics-exporter-prometheus |
| Testing | testcontainers-modules, mockall, reqwest |

---

## Запуск

```bash
# Разработка
cargo run

# Продакшн
cargo build --release
./target/release/adaptive-microservice

# Тесты
cargo test

# Тесты с Docker
# Убедитесь, что Docker запущен для интеграционных тестов
cargo test --all
```

---

## Roadmap

### Планируется:
- [ ] trace_id для распределённой трассировки
- [ ] Стандартный Google API error format
- [ ] Field masks для partial updates
- [ ] ETag для optimistic concurrency
- [ ] gRPC API
- [ ] OpenAPI документация
- [ ] GraphQL API
