# Асинхронное взаимодействие. Очереди

**Зачем этот сервис:** обработка задач асинхронно через очередь. Клиент отправляет текст на обработку, немедленно получает ID, а результат доступен несколько секунд спустя. При сбое обработчика очередь гарантирует повторную доставку - данные не теряются.

## Что в репозитории

| Путь | Что это |
|---|---|
| [service-a/](service-a/) | API приёма задач (Flask), слушает результаты |
| [service-b/](service-b/) | Обработчик задач (консьюмер), вычисляет результат |
| [docker-compose.yml](docker-compose.yml) | Оркестрация: service-a, service-b, RabbitMQ |

## Как работает

1. **Клиент** отправляет `POST /jobs` с текстом.
2. **Service A** создаёт UUID, сохраняет статус `ACCEPTED` в памяти, отправляет задачу в очередь `tasks` и немедленно возвращает `202 Accepted`.
3. **Service B** читает из очереди `tasks`, ждёт 3 секунды (имитация обработки), подсчитывает слова и преобразует текст в верхний регистр, затем публикует результат в очередь `results`.
4. **Service A** слушает очередь `results`, обновляет статус задачи на `DONE` с результатом.
5. **Клиент** может проверить статус через `GET /jobs/{id}`.

## Запуск

```bash
docker compose up --build
```

Контейнеры подняты, когда вывод покажет:
```
service-a | * Running on http://0.0.0.0:8081
service-b | [B] Consumer started, waiting for tasks...
```

RabbitMQ Management UI: http://localhost:15672 (логин: guest, пароль: guest)

## Curl-сценарий

Откройте новый терминал и выполните:

```bash
# 1. Отправить задачу (200 мс, ответ 202)
RESPONSE=$(curl -s -X POST http://localhost:8081/jobs \
  -H "Content-Type: application/json" \
  -d '{"text":"Hello World"}')

echo "POST response:"
echo "$RESPONSE" | jq .

JOB_ID=$(echo "$RESPONSE" | jq -r '.id')
echo "Job ID: $JOB_ID"

# 2. Проверить статус сразу (будет ACCEPTED)
echo ""
echo "GET immediately (should be ACCEPTED):"
curl -s http://localhost:8081/jobs/$JOB_ID | jq .

# 3. Подождать 4 секунды, статус станет DONE с результатом
echo ""
echo "Waiting 4 seconds for processing..."
sleep 4

echo "GET after processing (should be DONE):"
curl -s http://localhost:8081/jobs/$JOB_ID | jq .
```

**Ожидаемый вывод:**

```json
POST response:
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "ACCEPTED"
}
Job ID: 550e8400-e29b-41d4-a716-446655440000

GET immediately (should be ACCEPTED):
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "ACCEPTED"
}

GET after processing (should be DONE):
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "DONE",
  "result": {
    "wordCount": 2,
    "transformed": "HELLO WORLD"
  },
  "completedAt": "2026-11-28T16:10:35.123456Z"
}
```

## Архитектура и гарантии

### Статус 202 Accepted

Сервис A немедленно возвращает `202 Accepted`, не дожидаясь обработки. Это сигнал клиенту: **задача принята на обработку, результат готовится**. Клиент должен периодически проверять статус через `GET /jobs/{id}`.

### Очереди в RabbitMQ

- **`tasks`** (от A к B): тело `{"jobId": "...", "text": "..."}`
- **`results`** (от B к A): событие `{"jobId": "...", "result": {...}, "completedAt": "..."}`

Обе очереди объявлены как `durable=True`, сообщения отправляются с `delivery_mode=2` (persistent). Если RabbitMQ перезагружается - данные сохраняются.

Смотреть в UI:

```
http://localhost:15672 → Queues tab → выбрать очередь → нажать "Get messages"
```

### At-least-once доставка

RabbitMQ гарантирует, что каждое сообщение будет доставлено **как минимум один раз**:

1. Сообщение отправлено в очередь и persisted на диск.
2. Consumer получает сообщение и обрабатывает его.
3. Consumer отправляет `basic_ack` (подтверждение) в RabbitMQ.
4. RabbitMQ удаляет сообщение из очереди.

**Если consumer упадёт между шагом 2 и 3**, сообщение вернётся в очередь и будет переотправлено следующему consumer'у.

### Идемпотентность (защита от дублей)

Service B отслеживает обработанные `jobId` в переменной `PROCESSED_JOBS` (в памяти в пределах одного запуска). Если одно и то же сообщение поступит дважды (повторная доставка после краша), B:

1. Проверит, есть ли `jobId` в `PROCESSED_JOBS`.
2. Если есть - пропустит обработку, отправит `basic_ack` и игнорирует сообщение.
3. Если нет - обработает как обычно.

Этот подход защищает от дублирования результата при повторной доставке.

**Ограничение:** в памяти хранятся только обработанные ID текущего запуска. При перезагрузке контейнера B сбрасывается. Для production-уровня идемпотентности нужна БД или кэш (Redis).

### In-memory состояние

Service A хранит задачи в словаре `JOBS` (в памяти). При перезагрузке контейнера A все задачи со статусом `ACCEPTED` теряются. Задачи со статусом `DONE` тоже теряются, так как результат не сохраняется в persistent storage.

**Следствие:** не используйте этот сервис для критичных данных. Для production нужна база данных (PostgreSQL, MongoDB).

## Демонстрация at-least-once

Если нужно увидеть переотправку сообщения:

1. Запустить `docker compose up`.
2. Отправить задачу: `curl -X POST http://localhost:8081/jobs -H "Content-Type: application/json" -d '{"text":"test"}'`.
3. Пока B обрабатывает (3 секунды), убить контейнер B: `docker stop service-b`.
4. В Management UI на странице очереди `results` вы увидите **0 сообщений** - результат не был отправлен.
5. Вернуться на очередь `tasks` - сообщение **вернулось обратно** в `Ready` (не было подтверждено).
6. Перезапустить B: `docker compose up service-b`.
7. B снова обработает то же сообщение и отправит результат.

## Файлы и логика

| Файл | Что делает |
|---|---|
| `service-a/app.py:40-57` | `_dto()` - преобразование внутреннего объекта в DTO |
| `service-a/app.py:60-65` | `_error()` - формирование ошибки |
| `service-a/app.py:68-90` | `publish_to_queue()` - отправка durable-сообщения в RabbitMQ |
| `service-a/app.py:93-130` | `consume_results()` - фоновый консьюмер очереди results |
| `service-a/app.py:133-173` | `POST /jobs` - создание задачи, отправка в очередь, возврат 202 |
| `service-a/app.py:176-186` | `GET /jobs/{id}` - получить статус и результат |
| `service-b/worker.py:16-25` | `process_text()` - подсчёт слов и преобразование текста |
| `service-b/worker.py:28-55` | `publish_result()` - отправить результат в очередь results |
| `service-b/worker.py:58-120` | `consume_tasks()` - читать задачи, обрабатывать, отправлять результат; идемпотентность по `jobId` |
