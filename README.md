# Market Data Aggregation System

Тестовое задание: сервис сбора и обработки биржевых тиков в реальном времени из нескольких WebSocket-источников с нормализацией, дедупликацией, batch insert в PostgreSQL и базовым мониторингом.

## Что внутри
- `MarketData.MockExchanges` — локальный mock-сервис с тремя WebSocket-источниками и разными форматами payload.
- `MarketData.Worker` — фоновый сервис, который подключается к источникам, нормализует сообщения, убирает дубликаты и сохраняет данные в PostgreSQL.
- `ticks_raw` — таблица для хранения raw ticks, включая исходный payload в `jsonb`.
- Логирование событий подключения, отключения, ошибок и периодических метрик.
- Unit- и integration-тесты на основные сценарии.

## Архитектура решения
```mermaid
flowchart LR
    A[Mock WS ex-a] --> D[ExchangeSourceIngestionService]
    B[Mock WS ex-b] --> E[ExchangeSourceIngestionService]
    C[Mock WS ex-c] --> F[ExchangeSourceIngestionService]
    D --> G[Parser + NormalizedTick]
    E --> G
    F --> G
    G --> H[InMemory Deduplicator]
    H --> I[Bounded Channel]
    I --> J[TickPersistenceService]
    J --> K[(PostgreSQL ticks_raw)]
    J --> L[Metrics Logging]
```

## Структура solution
- `src/MarketData.Domain`: доменная модель `NormalizedTick` и snapshot метрик.
- `src/MarketData.Application`: интерфейсы, конфигурация, дедупликация, буфер, batching policy, reconnect policy.
- `src/MarketData.Infrastructure`: WebSocket client, exchange-specific parsers, PostgreSQL repository и schema initializer.
- `src/MarketData.Worker`: composition root и hosted services.
- `src/MarketData.MockExchanges`: локальные mock WebSocket feeds.
- `tests/MarketData.Tests`: unit + integration tests.

## Технологии
- `.NET 8`
- `Microsoft.Extensions.Hosting`
- `System.Threading.Channels`
- `ClientWebSocket`
- `Npgsql`
- `xUnit`

## Форматы источников
- `ex-a`
  - `{"ticker":"BTCUSDT","price":64123.45,"volume":0.91,"timestamp":"2026-04-08T18:00:00Z"}`
- `ex-b`
  - `{"symbol":"ETH-USD","last":3123.12,"qty":4.2,"ts":1744135800000}`
- `ex-c`
  - `{"instrument":"SOLUSD","data":{"p":"145.22","v":"12.55"},"metadata":{"eventTs":"2026-04-08T18:20:00Z"}}`

## Ключевые решения
- Для каждого источника поднимается отдельный `BackgroundService`, поэтому WebSocket-каналы не блокируют друг друга.
- Дедупликация выполняется в памяти по sliding window `5 секунд` и дополнительно страхуется уникальным индексом в БД.
- База пишется батчами через `NpgsqlBatch`: flush по размеру батча или по таймеру.
- При обрыве соединения используется exponential backoff с jitter и автоматический reconnect.
- На shutdown producer-сервисы завершаются первыми, затем consumer дренирует канал и делает финальный flush.

## Быстрый старт
### Вариант 1. Через Docker Compose
```bash
docker compose up --build
```

После запуска:
- `mock-exchanges` доступны на `http://localhost:8080`
- `PostgreSQL` доступен на `localhost:5432`
- `aggregator` начинает ingest автоматически

### Вариант 2. Локальный запуск
Prerequisites:
- `.NET 8 SDK`
- `PostgreSQL 16+`

Connection string по умолчанию уже настроен в `src/MarketData.Worker/appsettings.json`:
`Host=localhost;Port=5432;Database=market_data;Username=postgres;Password=postgres`

1. Запустить PostgreSQL.
2. Запустить mock-источники:
```bash
dotnet run --project src/MarketData.MockExchanges
```
3. Запустить агрегатор:
```bash
dotnet run --project src/MarketData.Worker
```

## Проверка работы
Подключиться к Postgres и выполнить:
```sql
SELECT source, symbol, price, volume, event_timestamp, received_at
FROM ticks_raw
ORDER BY id DESC
LIMIT 20;
```

В логах воркера должны появляться:
- события подключения и переподключения к `ex-a`, `ex-b`, `ex-c`;
- количество обработанных и сохраненных тиков;
- значения `received / deduplicated / persisted / errors / queueDepth / activeConnections`.

## Тесты
### Unit + guarded integration tests
```bash
dotnet test MarketDataAggregation.sln
```

### Integration tests с реальным PostgreSQL
Установить переменную окружения и повторить `dotnet test`:
```bash
export POSTGRES_TEST_CONNECTION_STRING="Host=localhost;Port=5432;Database=market_data;Username=postgres;Password=postgres"
dotnet test MarketDataAggregation.sln
```

Integration-тесты проверяют:
- параллельную обработку трех источников;
- дедупликацию одинакового сообщения;
- восстановление после принудительного WebSocket disconnect.

## Что не входило в scope
- REST API или UI для чтения данных.
- Внешний брокер (`Kafka`, `RabbitMQ`, `Redis`) — это вне scope тестового.
- Тяжелый production monitoring stack (`Prometheus`, `Grafana`) — ограничился логами и счетчиками, как просили в ТЗ.

## Компромиссы
- Для воспроизводимости и демонстрации использованы локальные mock-биржи вместо внешних публичных API.
- Integration-тесты завязаны на доступный PostgreSQL, поэтому в среде без БД они не падают, а пропускают сценарий ранним выходом.
- Нагрузка `50-100 тиков/сек` закрывается без лишней инфраструктуры: один consumer с bounded channel и батч-вставкой здесь достаточно эффективен.
