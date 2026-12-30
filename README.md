# adaptive-microservice

`adaptive-microservice` — микросервис на Rust, реализующий Hexagonal (Clean) Architecture. Предоставляет REST API для управления динамическими сущностями с поддержкой версионирования схем.

## Возможности

- **REST API**: Создание, получение, обновление и удаление сущностей через HTTP (Axum).
- **Адаптивное хранилище**: PostgreSQL (основное хранение) + Redis (кэширование или основное хранилище).
- **Событийная модель**: Публикация доменных событий в Kafka при изменении сущностей.
- **Версионирование схем**: Поддержка эволюции схемы данных и автоматическая миграция при чтении.
- **Наблюдаемость (Observability)**: Структурированное JSON-логирование, сбор логов через Promtail → Loki и визуализация в Grafana. Метрики через Prometheus.

## Требования

- [Docker Engine](https://docs.docker.com/get-docker/) 20.10+
- [Docker Compose v2](https://docs.docker.com/compose/install/) (плагин `docker compose`)

> **Примечание**: Docker Compose v2 входит в Docker Desktop. На Linux установите как плагин: `apt install docker-compose-plugin`. Команда `docker-compose` (v1, через дефис) не поддерживается.

---

## Архитектура

Сервис реализует Hexagonal Architecture (Ports and Adapters):

```
┌─────────────────────────────────────────────────────────┐
│                    HTTP API (Axum)                      │
└─────────────────────────┬───────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────┐
│              Application Layer (EntityService)           │
└─────────────────────────┬───────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────┐
│                   Port Layer (Traits)                    │
│         Storage │ Cache │ EventBus │ SchemaMigrator      │
└───────┬─────────────────┬───────────────┬───────────────┘
        │                 │               │
┌───────▼───────┐ ┌───────▼───────┐ ┌─────▼─────┐
│  PostgreSQL   │ │     Redis     │ │   Kafka   │
│   Adapter     │ │    Adapter    │ │  Adapter  │
└───────────────┘ └───────────────┘ └───────────┘
```

### Структура проекта

```
ams_rust/
├── src/
│   ├── domain/           # Доменный слой (Entity, Schema, Errors)
│   ├── port/             # Порты (интерфейсы Storage, Cache, EventBus)
│   ├── adapters/         # Адаптеры (Postgres, Redis, Kafka)
│   ├── application/      # Сервисы приложения (EntityService)
│   ├── config.rs         # Конфигурация
│   ├── lib.rs            # API маршруты и типы
│   └── main.rs           # Точка входа
├── tests/                # Интеграционные тесты
├── config.yaml           # Конфигурационный файл
└── DOC.md                # Подробная документация
```

---

## Конфигурация

Приложение читает настройки из файла `config.yaml` (или `config/config.yaml`).

### Путь поиска конфигурации

1. `config.yaml` в текущей директории
2. `config/config.yaml`

### Приоритет настроек

Переменные окружения имеют приоритет над файлом конфигурации.

### Параметры конфигурации

| Параметр | Тип | По умолчанию | Описание |
|----------|-----|--------------|----------|
| `api.host` | string | `0.0.0.0` | Адрес привязки HTTP-сервера |
| `api.port` | int | `3000` | Порт HTTP-сервера |
| `postgres.dsn` | string | — | Строка подключения к PostgreSQL |
| `postgres.table` | string | `entities` | Имя таблицы для хранения сущностей |
| `redis.url` | string | — | URL подключения к Redis |
| `redis.mode` | string | `cache` | Режим работы: `cache` или `storage` |
| `redis.ttl` | int | `3600` | TTL кэша в секундах |
| `kafka.brokers` | string | — | Адреса брокеров Kafka |
| `kafka.group` | string | — | ID consumer-группы |

### Переменные окружения

| Переменная | Соответствует |
|------------|---------------|
| `API_HOST` | `api.host` |
| `API_PORT` | `api.port` |
| `POSTGRES_DSN` | `postgres.dsn` |
| `POSTGRES_TABLE` | `postgres.table` |
| `REDIS_URL` | `redis.url` |
| `REDIS_MODE` | `redis.mode` |
| `REDIS_TTL` | `redis.ttl` |
| `KAFKA_BROKERS` | `kafka.brokers` |
| `KAFKA_GROUP` | `kafka.group` |

### Пример config.yaml

```yaml
api:
  host: "0.0.0.0"
  port: 3000

postgres:
  dsn: "postgres://dev:dev@postgres:5432/app_dev"
  table: "entities"

redis:
  url: "redis://redis:6379"
  mode: "cache"
  ttl: 3600

kafka:
  brokers: "kafka:19092"
  group: "service-group"

schemas:
  - name: "user"
    current_version: 3
    versions:
      - version: 1
        fields:
          name: { type: "string", required: true }
      - version: 2
        fields:
          name: { type: "string", required: true }
          email: { type: "string", required: false }
        migration_from: 1
      - version: 3
        fields:
          name: { type: "string", required: true }
          email: { type: "string", required: true }
          phone: { type: "string", required: false }
        migration_from: 2
```

### Режимы работы Redis

| Режим | Описание |
|-------|----------|
| `cache` | Redis используется как кэш с TTL. Данные хранятся в PostgreSQL, при чтении кэшируются в Redis. При обновлении/удалении кэш инвалидируется. |
| `storage` | Redis используется как основное хранилище. PostgreSQL не используется. Данные сохраняются без TTL (постоянное хранение). |

---

## Запуск

### Способ 1: Полное окружение разработки (Рекомендуется)

Запускает приложение вместе со всеми зависимостями и стеком мониторинга.

**Что входит в docker-compose.dev.yaml:**

| Сервис | Порт | Назначение |
|--------|------|------------|
| `app` | 3000 | REST API приложения |
| `postgres` | 5432 | База данных PostgreSQL |
| `redis` | 6379 | Кэш/хранилище Redis |
| `kafka` | 9092, 19092 | Брокер сообщений Kafka |
| `kafka-ui` | 8080 | Web UI для Kafka |
| `grafana` | 3001 | Дашборды мониторинга |
| `prometheus` | 9090 | Сбор метрик |
| `loki` | 3100 | Агрегация логов |
| `promtail` | — | Сборщик логов |

```bash
# Сборка и запуск
docker compose -f docker-compose.dev.yaml up -d --build

# Проверка статуса
docker compose -f docker-compose.dev.yaml ps

# Остановка
docker compose -f docker-compose.dev.yaml down
```

### Способ 2: Запуск только образа приложения

Если базы данных и Kafka уже развернуты в вашей инфраструктуре:

```bash
# Сборка образа
docker build -t adaptive-microservice:latest .

# Запуск с внешней инфраструктурой
docker run -d \
  --name adaptive-microservice \
  --restart unless-stopped \
  -p 3000:3000 \
  -e POSTGRES_DSN="postgres://user:pass@host.docker.internal:5432/app" \
  -e REDIS_URL="redis://host.docker.internal:6379" \
  -e KAFKA_BROKERS="host.docker.internal:9092" \
  adaptive-microservice:latest
```

> **Важно**: Если используете конфигурационный файл через `-v`, убедитесь, что хосты в нём указаны правильно. Имена `postgres`, `redis`, `kafka` работают только внутри Docker-сети. Для внешней инфраструктуры используйте:
> - `host.docker.internal` (macOS/Windows) для доступа к localhost хоста
> - Реальные IP-адреса или DNS-имена серверов
> - Флаг `--network host` для использования сетевого стека хоста (Linux)

---

## HTTP API

Базовый адрес: `http://localhost:3000`

### Эндпоинты

| Метод | Путь | Описание | Код ответа |
|-------|------|----------|------------|
| GET | `/health` | Проверка состояния | 200 |
| GET | `/api/v1/entities` | Список сущностей (offset пагинация) | 200 |
| GET | `/api/v1/entities/cursor` | Список сущностей (cursor пагинация) | 200 |
| GET | `/api/v1/entities/:id` | Получение сущности по ID | 200, 404 |
| POST | `/api/v1/entities` | Создание сущности | 201, 400 |
| PUT | `/api/v1/entities/:id` | Обновление сущности | 200, 400, 404 |
| DELETE | `/api/v1/entities/:id` | Удаление сущности | 204, 404 |

### Коды ответов

| Код | Описание |
|-----|----------|
| 200 | Успешный запрос |
| 201 | Сущность создана |
| 204 | Успешное удаление (без тела) |
| 400 | Ошибка валидации данных |
| 404 | Сущность не найдена |
| 422 | Некорректный формат запроса |
| 500 | Внутренняя ошибка сервера |

### Формат тела ошибки

```json
{
  "error": "ValidationError",
  "message": "Field 'email' is required"
}
```

### Примеры запросов

**1. Проверка состояния (Health Check)**
```bash
curl http://localhost:3000/health
# Ответ: OK
```

**2. Создание сущности**

ID сущности генерируется автоматически (UUID). Схема `user` используется из конфигурации (первая в списке `schemas`).

```bash
curl -X POST http://localhost:3000/api/v1/entities \
  -H "Content-Type: application/json" \
  -d '{"name": "Alice", "email": "alice@example.com"}'

# Ответ:
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "data": {
    "name": "Alice",
    "email": "alice@example.com"
  }
}
```

**3. Получение списка сущностей (offset пагинация)**
```bash
curl "http://localhost:3000/api/v1/entities?offset=0&limit=10"

# Ответ:
{
  "data": [
    {"id": "...", "data": {...}}
  ],
  "total": 100,
  "offset": 0,
  "limit": 10
}
```

**4. Получение списка сущностей (cursor пагинация)**

Эффективна для больших объёмов данных. Курсор — base64-закодированный указатель.

```bash
curl "http://localhost:3000/api/v1/entities/cursor?limit=10"

# Ответ:
{
  "data": [
    {"id": "...", "data": {...}, "created_at": "2024-01-15T10:00:00Z"}
  ],
  "next_cursor": "eyJpZCI6IjU1MGU4NDAwLWUyOWItNDFkNC1hNzE2LTQ0NjY1NTQ0MDAwMCIsImNyZWF0ZWRfYXQiOiIyMDI0LTAxLTE1VDEwOjAwOjAwWiJ9",
  "has_more": true
}

# Следующая страница:
curl "http://localhost:3000/api/v1/entities/cursor?cursor=eyJpZCI6IjU1MGU4NDAwLWUyOWItNDFkNC1hNzE2LTQ0NjY1NTQ0MDAwMCIsImNyZWF0ZWRfYXQiOiIyMDI0LTAxLTE1VDEwOjAwOjAwWiJ9&limit=10"
```

**5. Получение сущности по ID**
```bash
curl http://localhost:3000/api/v1/entities/550e8400-e29b-41d4-a716-446655440000
```

**6. Обновление сущности**

PUT — полная замена данных. Для частичного обновления (PATCH) см. Roadmap.

```bash
curl -X PUT http://localhost:3000/api/v1/entities/550e8400-e29b-41d4-a716-446655440000 \
  -H "Content-Type: application/json" \
  -d '{"name": "Alice Updated", "email": "alice@example.com", "phone": "+123456789"}'
```

**7. Удаление сущности**
```bash
curl -X DELETE http://localhost:3000/api/v1/entities/550e8400-e29b-41d4-a716-446655440000
# Ответ: 204 No Content
```

---

## Версионирование схем

Сервис поддерживает эволюцию схемы данных. Каждая сущность хранит версию схемы (`schema_version`), в которой была создана.

### Как работает миграция

1. При чтении сущности проверяется её `schema_version`
2. Если версия меньше `current_version`, данные автоматически мигрируются
3. Миграция выполняется по цепочке: v1 → v2 → v3

### Пример миграции v1 → v3

Сущность создана в версии 1 (только `name`):

```json
{
  "id": "550e8400-...",
  "data": {"name": "Alice"},
  "schema_version": 1
}
```

При чтении мигрируется до версии 3:

```json
{
  "id": "550e8400-...",
  "data": {
    "name": "Alice",
    "email": null,
    "phone": null
  },
  "schema_version": 3
}
```

### Значения по умолчанию

- Если поле добавлено и помечено как `required: true`, миграция заполняет его значением `null`
- Для задания явного значения по умолчанию используйте `default` в конфигурации поля:

```yaml
fields:
  email:
    type: "string"
    required: true
    default: "unknown@example.com"
```

### Откат схемы

Откат схемы не поддерживается. После изменения `current_version` все данные будут мигрированы вперёд при чтении.

### Добавление новой версии схемы

1. Добавьте новую версию в `schemas[].versions`
2. Укажите `migration_from` — номер предыдущей версии
3. Обновите `current_version` на новый номер
4. Перезапустите сервис (горячая перезагрузка не поддерживается)

```yaml
schemas:
  - name: "user"
    current_version: 4  # было 3
    versions:
      # ... версии 1-3 ...
      - version: 4
        fields:
          name: { type: "string", required: true }
          email: { type: "string", required: true }
          phone: { type: "string", required: false }
          address: { type: "string", required: false }  # новое поле
        migration_from: 3
```

---

## События (Kafka)

При создании, обновлении или удалении сущности сервис публикует событие в Kafka.

### Топики

Формат имени топика: `{schema_name}.events`

Пример: `user.events`

### Типы событий

| Тип | Когда возникает |
|-----|-----------------|
| `EntityCreated` | При создании новой сущности |
| `EntityUpdated` | При обновлении сущности |
| `EntityDeleted` | При удалении сущности |

### Формат сообщения

```json
{
  "event_type": "EntityCreated",
  "entity_id": "550e8400-e29b-41d4-a716-446655440000",
  "schema_version": 3,
  "payload": {"name": "Alice", "email": "alice@example.com"},
  "timestamp": "2024-01-15T12:00:00Z"
}
```

**Пояснение полей:**
- `schema_version` — версия схемы, в которой создана сущность (до миграции)
- `payload` — снимок данных после миграции до `current_version`

### Примеры payload для типов событий

**EntityCreated:**
```json
{"name": "Alice", "email": "alice@example.com", "phone": null}
```

**EntityUpdated:**
```json
{
  "old": {"name": "Alice", "email": "alice@example.com"},
  "new": {"name": "Alice Smith", "email": "alice.smith@example.com"}
}
```

**EntityDeleted:**
```json
{"id": "550e8400-e29b-41d4-a716-446655440000"}
```

### Гарантии доставки

- **Уровень**: at-least-once
- **Ключ партиционирования**: `entity_id`
- **Идемпотентность**: ответственность потребителя (используйте `entity_id` для дедупликации)

### Outbox-паттерн

В текущей реализации события отправляются в Kafka после записи в БД. Если Kafka недоступна, событие теряется. Outbox-паттерн (надёжная доставка через таблицу-очередь) планируется в Roadmap.

### Просмотр событий

Откройте [Kafka UI](http://localhost:8080), перейдите в **Topics** → `user.events` → **Messages**.

---

## База данных

### Структура таблицы entities

Сервис создаёт таблицу автоматически при запуске:

```sql
CREATE TABLE entities (
    id TEXT PRIMARY KEY,
    data JSONB NOT NULL,
    schema_version INTEGER NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

**Поля:**
- `id` — UUID сущности (TEXT)
- `data` — динамические поля в формате JSONB
- `schema_version` — версия схемы при создании
- `created_at` — время создания

### Индексы

Индексы создаются из конфигурации схемы:

```yaml
indexes:
  - name: "idx_user_email"
    fields:
      - name: "email"
        order: "asc"
    unique: true
    type: "btree"
```

Поддерживаемые типы индексов: `btree`, `hash`, `gin`, `gist`, `spgist`, `brin`.

### Поддерживаемые типы полей

Сервис поддерживает 35+ типов PostgreSQL. Полный список см. в [DOC.md](DOC.md).

| Категория | Типы |
|-----------|------|
| Символьные | `text`, `character_varying(n)`, `character(n)` |
| Числовые | `small_integer`, `integer`, `big_integer`, `decimal`, `numeric`, `real`, `double_precision` |
| Дата/время | `date`, `time`, `timestamp`, `interval` |
| JSON | `json`, `jsonb` |
| Массивы | `array { element_type, dimensions }` |
| Сетевые | `inet`, `cidr`, `mac_addr`, `mac_addr8` |
| Прочие | `boolean`, `uuid`, `money`, `bytea`, `xml`, `ts_vector`, `ts_query` |

---

## Наблюдаемость (Observability)

Приложение генерирует структурированные логи в формате JSON, которые автоматически собираются стеком **Promtail → Loki → Grafana**.

### Доступ к сервисам мониторинга

| Сервис | URL | Учётные данные |
|--------|-----|----------------|
| Grafana | http://localhost:3001 | `admin` / `admin` |
| Prometheus | http://localhost:9090 | — |
| Kafka UI | http://localhost:8080 | — |

### Метрики

Приложение экспортирует метрики Prometheus по адресу `http://localhost:3000/metrics`.

### Примеры запросов LogQL

**Все логи приложения:**
```logql
{container=~".*app.*"} | json
```

**Только ошибки (ERROR):**
```logql
{container=~".*app.*"} | json | level="ERROR"
```

**Поиск по тексту:**
```logql
{container=~".*app.*"} |= "EntityCreated"
```

**Частота ошибок в минуту:**
```logql
rate({container=~".*app.*"} | json | level="ERROR"[1m])
```

### Health Check

- `/health` — проверка, что сервис запущён и отвечает
- `/ready` — планируется (проверка готовности зависимостей)

---

## Безопасность

### ⚠️ Предупреждение для продакшена

Учётные данные в примерах конфигурации предназначены **только для разработки**:

- `admin/admin` (Grafana)
- `dev:dev` (PostgreSQL)
- пароль Redis не задан

**Для продакшена:**

1. Используйте переменные окружения для секретов
2. Не храните пароли в конфигурационных файлах
3. Настройте TLS для всех соединений
4. Используйте внешние системы аутентификации

### Передача секретов через переменные окружения

```bash
# .env файл (не коммитьте в репозиторий!)
POSTGRES_USER=prod_user
POSTGRES_PASSWORD=secure_password_here
REDIS_PASSWORD=another_secure_password
```

```bash
docker compose -f docker-compose.prod.yaml up -d
```

### Что не реализовано

Следующие механизмы безопасности отсутствуют и должны быть реализованы на уровне инфраструктуры:

- Аутентификация и авторизация (mTLS, JWT, OAuth2)
- TLS для HTTP API
- CORS
- Rate limiting

---

## Разработка

### Требования

- Rust 1.70+ (MSRV — Minimal Supported Rust Version)
- Cargo

### Сборка без Docker

```bash
# Режим разработки
cargo build

# Запуск (требуется запущенная инфраструктура: Postgres, Redis, Kafka)
cargo run

# Релизная сборка
cargo build --release
./target/release/adaptive-microservice
```

### Тесты

```bash
# Unit-тесты
cargo test

# Все тесты, включая интеграционные (требуется Docker)
cargo test --all

# Конкретный тест
cargo test test_create_entity
```

Интеграционные тесты используют `testcontainers` для запуска PostgreSQL и Redis в Docker.

### Код-стайл и линтинг

```bash
# Форматирование
cargo fmt

# Статический анализ
cargo clippy
```

### CI/CD

Настройте в `.github/workflows/ci.yml`:

```yaml
- run: cargo fmt --check
- run: cargo clippy -- -D warnings
- run: cargo test --all
```

---

## Диагностика и устранение неполадок

Если приложение не отвечает или контейнер падает (`Exited`):

1. **Проверьте логи приложения**:
   ```bash
   docker compose -f docker-compose.dev.yaml logs -f app
   ```

2. **Убедитесь, что зависимости здоровы**:
   ```bash
   docker compose -f docker-compose.dev.yaml ps
   # Все сервисы (postgres, redis, kafka) должны иметь статус (healthy)
   ```

3. **Проверьте файл конфигурации**: Убедитесь, что `config.yaml` существует, валиден (YAML) и пути в нём соответствуют именам сервисов в Docker-сети (например, `postgres:5432`, а не `localhost:5432`).

---

## Roadmap

### Планируется

- [ ] `trace_id` для распределённой трассировки (OpenTelemetry)
- [ ] Стандартный Google API error format
- [ ] Field masks для partial updates (PATCH)
- [ ] ETag для optimistic concurrency
- [ ] gRPC API
- [ ] OpenAPI документация (Swagger)
- [ ] GraphQL API
- [ ] Outbox-паттерн для надёжной доставки событий
- [ ] `/ready` endpoint для проверки зависимостей
- [ ] Нагрузочное тестирование и бенчмарки

---

## Лицензия

MIT License. См. файл `LICENSE` для подробностей.
