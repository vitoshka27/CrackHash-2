# CrackHash v2

Распределенная система для подбора строк по MD5-хэшу с использованием **RabbitMQ**, **MongoDB** и **мониторингом**.

## 📋 Описание

CrackHash v2 — это улучшенная версия распределенной системы brute-force подбора строк по MD5-хэшу. В отличие от первой версии, используется асинхронная коммуникация через RabbitMQ и персистентное хранилище MongoDB с поддержкой репликации.

### Ключевые улучшения v2

| Функция | v1 | v2 |
|---------|----|----|
| Коммуникация | HTTP синхронная | RabbitMQ асинхронная |
| Хранение состояния | В памяти | MongoDB |
| Отказоустойчивость | ❌ | ✅ MongoDB репликация |
| Мониторинг | ❌ | ✅ Prometheus + Grafana |
| Персистентность очередей | ❌ | ✅ |

## 🏗️ Архитектура

```
┌─────────────┐                ┌─────────────┐
│   Client    │ ◄────────────► │   Manager   │
└─────────────┘      REST      └──────┬──────┘
                                      │
                                      ▼
                    ┌─────────────────────────────────┐
                    │         RabbitMQ Broker         │
                    │  ┌──────────┐  ┌──────────────┐ │
                    │  │tasks_queue│  │responses_queue│ │
                    │  └──────────┘  └──────────────┘ │
                    └────────────────┬────────────────┘
                                     │
                    ┌────────────────┼────────────────┐
                    │                │                │
                    ▼                ▼                ▼
             ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
             │  Worker 1   │  │  Worker 2   │  │  Worker 3   │
             └─────────────┘  └─────────────┘  └─────────────┘
                                      │
                                      ▼
                    ┌─────────────────────────────────┐
                    │      MongoDB Replica Set        │
                    │   ┌─────┐  ┌─────┐  ┌─────┐    │
                    │   │Primary│ │Sec 1│ │Sec 2│    │
                    │   └─────┘  └─────┘  └─────┘    │
                    └─────────────────────────────────┘
```

### Компоненты

| Компонент | Описание |
|-----------|----------|
| **Manager** | REST API, отправка задач в RabbitMQ, хранение состояния в MongoDB |
| **Worker** | Получение задач из RabbitMQ, brute-force перебор |
| **RabbitMQ** | Брокер сообщений с персистентными очередями |
| **MongoDB** | Реплицируемое хранилище состояния задач |
| **Prometheus** | Сбор метрик со всех компонентов |
| **Grafana** | Визуализация метрик и дашборды |

## 🚀 Быстрый старт

### Требования

- Docker и Docker Compose
- 4GB+ свободной памяти

### Запуск

```bash
cd CrackHash2
docker-compose up --build
```

### Сервисы

| Сервис | URL | Описание |
|--------|-----|----------|
| Manager | http://localhost:8086 | REST API |
| Grafana | http://localhost:3000 | admin/admin |
| Prometheus | http://localhost:9090 | Метрики |
| RabbitMQ | http://localhost:15673 | guest/guest |
| MongoDB | localhost:27017 | Реплика-сет rs0 |

### Остановка

```bash
docker-compose down
```

## 📡 API

### Создать задачу

```bash
curl -X POST http://localhost:8086/api/hash/crack \
  -H "Content-Type: application/json" \
  -d '{"hash":"e2fc714c4727ee9395f324cd2e7f331f","maxLength":4}'
```

Ответ:
```json
{"requestId": "abc123..."}
```

### Получить статус

```bash
curl "http://localhost:8086/api/hash/status?requestId=abc123..."
```

Статусы:
- `IN_PROGRESS` — задача выполняется
- `READY` — найдено совпадение (в поле `data` массив результатов)
- `NOT_FOUND` — совпадений нет
- `ERROR` — ошибка/таймаут
- `CANCELLED` — отменено

### Отменить задачу

```bash
curl -X POST "http://localhost:8086/api/hash/cancel?requestId=abc123..."
```

### Отменить все задачи

```bash
curl -X POST http://localhost:8086/api/hash/cancel-all
```

## 📊 Мониторинг

### Grafana Dashboards

Откройте http://localhost:3000 (admin/admin) для просмотра дашбордов:

1. **Total Tasks** — общее количество принятых задач
2. **Completed Tasks** — завершенные задачи
3. **In Progress (MongoDB)** — активные задачи
4. **Timeouts/Errors** — ошибки и таймауты
5. **Cancelled Tasks** — отмененные задачи
6. **Manager API Requests (per second)** — RPS менеджера
7. **Live Worker Nodes** — активные воркеры
8. **RabbitMQ Queues Depth** — глубина очередей
9. **API Response Latency** — p95/p99 задержки
10. **Mango Roles** — роли MongoDB реплика-сета
11. **Memory Consumption** — использование памяти

### Prometheus Metrics

Основные метрики:
- `crackhash_requests_accepted_total` — всего принято задач
- `crackhash_requests_completed_total` — всего завершено
- `crackhash_requests_active` — сейчас в работе
- `http_server_requests_seconds_count` — HTTP запросы
- `rabbitmq_queue_messages_ready` — сообщения в очередях
- `mongodb_mongodb_replset_member_state` — состояние реплик

## ⚙️ Конфигурация

### Manager (application.yml)

```yaml
server:
  port: 8086
crackhash:
  timeout: 600000
  part-count: 3
spring:
  data:
    mongodb:
      uri: mongodb://mongo1:27017,mongo2:27017,mongo3:27017/crackhash?replicaSet=rs0
  rabbitmq:
    host: rabbitmq
management:
  endpoints:
    web:
      exposure:
        include: prometheus,health,info
```

### Worker (application.yml)

```yaml
server:
  port: 8081
spring:
  rabbitmq:
    host: rabbitmq
MANAGER_URL: http://manager:8086
```

## 🧪 Нагрузочное тестирование

### Через API менеджера

```bash
# Запустить стресс-тест
curl -X POST http://localhost:8086/api/hash/stress/start

# Получить статистику
curl http://localhost:8086/api/hash/stress/stats

# Остановить тест
curl -X POST http://localhost:8086/api/hash/stress/stop

# Получить отчет
curl http://localhost:8086/api/hash/stress/report
```

### k6 напрямую

```bash
docker exec crackhash2-manager-1 k6 run /app/k6-stress.js
```

Параметры:
- `K6_VUS` — виртуальные пользователи (по умолчанию: 2000)
- `K6_DURATION` — длительность (по умолчанию: 1m)
- `K6_HASH` — хэш для подбора
- `K6_MAX_LENGTH` — максимальная длина

## 🛠️ Локальная разработка

### Сборка

```bash
./gradlew build
```

### Запуск отдельных сервисов

```bash
# Manager
./gradlew :manager:bootRun

# Worker
./gradlew :worker:bootRun
```

## 📁 Структура проекта

```
CrackHash2/
├── crackhash-model/       # XSD схемы и общие модели
├── manager/               # Менеджер (Spring Boot + Actuator)
│   ├── src/main/java/
│   │   ├── config/        # RabbitMQ, MongoDB конфигурация
│   │   ├── controller/    # REST контроллеры
│   │   ├── service/       # Бизнес-логика
│   │   ├── repository/    # MongoDB репозитории
│   │   └── model/         # DTO и entity
│   ├── src/main/resources/
│   │   ├── application.yml
│   │   ├── static/        # Веб-интерфейс
│   │   └── k6-stress.js   # k6 сценарий
│   └── build.gradle
├── worker/                # Воркер (Spring Boot)
│   ├── src/main/java/
│   │   ├── config/        # RabbitMQ конфигурация
│   │   └── service/       # Brute-force логика
│   ├── src/main/resources/
│   │   └── application.yml
│   └── build.gradle
├── monitoring/
│   ├── grafana/           # Дашборды и provisioning
│   └── prometheus/        # Конфигурация Prometheus
├── infrastructure/
│   ├── rabbitmq/          # Плагины RabbitMQ
│   └── mongo/             # Скрипты инициализации
├── docker-compose.yml
├── build.gradle
└── settings.gradle
```

## 🧰 Технологии

- **Java 11**
- **Spring Boot 2.7.x**
- **Spring Data MongoDB**
- **Spring AMQP / RabbitMQ**
- **Spring Boot Actuator**
- **Micrometer Prometheus**
- **Gradle**
- **Docker Compose**
- **MongoDB 6** (реплика-сет)
- **RabbitMQ 3.13** (management plugin)
- **Prometheus**
- **Grafana 11**
- **k6**

## 🔧 MongoDB Replica Set

Проект автоматически настраивает MongoDB реплика-сет из 3 узлов:

- **mongo1** — Primary (порт 27017)
- **mongo2** — Secondary
- **mongo3** — Secondary

Инициализация выполняется автоматически при первом запуске через `MongoReplicaSetInitializer`.

### Проверка состояния

```bash
docker exec crackhash2-mongo1-1 mongosh --eval "rs.status()"
```

## 🐛 Отладка

### Просмотр логов

```bash
# Manager
docker logs crackhash2-manager-1 -f

# Worker
docker logs crackhash2-worker-1-1 -f

# MongoDB
docker logs crackhash2-mongo1-1 -f

# RabbitMQ
docker logs crackhash2-rabbitmq-1 -f
```

### Подключение к MongoDB

```bash
docker exec -it crackhash2-mongo1-1 mongosh
```

### RabbitMQ Management UI

Откройте http://localhost:15673 (guest/guest) для управления очередями.

## ⚠️ Ограничения

- Веб-интерфейс требует ручной настройки пути к проекту
- Стресс-тест создает высокую нагрузку на MongoDB
- При остановке контейнеров активные задачи сохраняются в MongoDB

## 📝 Changelog

### v2.0
- ✅ RabbitMQ для асинхронной коммуникации
- ✅ MongoDB для персистентного хранения
- ✅ MongoDB Replica Set для отказоустойчивости
- ✅ Prometheus + Grafana мониторинг
- ✅ Улучшенная обработка отмены задач
- ✅ Вещание отмены через Fanout Exchange

### v1.0
- Базовая версия с HTTP коммуникацией
- Хранение состояния в памяти
