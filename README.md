# Обработка текста через RabbitMQ

Сервис A принимает текст и возвращает `202 Accepted` с ID задачи.
Сервис B считает слова и переводит текст в верхний регистр.
В B оставлена задержка в три секунды из ДЗ-10. За это время можно успеть отменить задачу.

## Запуск

```bash
docker compose up -d --build --wait

url=http://localhost:8081/jobs
id=$(curl -fsS "$url" -H 'Content-Type: application/json' \
  -d '{"text":"два слова"}' | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])')

curl -s "$url/$id"
sleep 5
curl -s "$url/$id"
```

Первый `GET` обычно возвращает `ACCEPTED`. Когда B закончит работу и A получит результат, ответ будет таким.

```json
{
  "id": "53e679d5-a112-4434-b836-557b1d3f0d0f",
  "status": "DONE",
  "result": {"wordCount": 2, "transformed": "ДВА СЛОВА"},
  "completedAt": "2026-12-20T12:16:59.779710Z"
}
```

Чтобы отозвать результат, выполните `curl -X DELETE "$url/$id"`. Сразу после этого
`GET` уже не отдаёт текст. Статус сменится с `CANCELLING` на `CANCELLED`, когда B подтвердит отмену.
То же самое можно сделать сразу после `POST`.

## Сага, outbox, идемпотентность

### Что компенсируем

Допустим, клиент отправил в обработку не тот текст. Пока запрос на отмену шёл к A,
B мог уже сохранить результат и отправить его в очередь. Если просто удалить задачу у A,
в B останется результат. Если просто поставить статус `CANCELLED`, старый обработчик из
ДЗ-10 при получении ответа перепишет его на `DONE`.

| Шаг | Локальная транзакция | Событие-факт | Компенсация | Что видно |
|---|---|---|---|---|
| 1. A принимает текст | Создаёт строку в `jobs` и записывает текст с ID в `outbox` | `JobAccepted` | A начинает отмену и после подтверждения B закрывает задачу | `GET` возвращает `ACCEPTED`, при отмене — `CANCELLING` → `CANCELLED` |
| 2. B обрабатывает текст | Записывает ID события в `processed`, результат в `results` и ответ в `outbox` | `JobCompleted` | B обнуляет результат, сохраняет ID задачи и пишет `JobCancelled` в outbox | В B результат уже есть, у клиента пока `ACCEPTED` |
| 3. A открывает результат клиенту | Записывает ID события в `processed`, меняет `ACCEPTED` на `DONE`, сохраняет результат и время | Результат доступен через `GET` (локальный факт, без новой публикации) | При отмене A сразу убирает результат и время завершения | `DONE` и результат |

Выбрана хореография. Участников двое, каждый слушает одну очередь и реагирует на события другого.
Единственная развилка возникает при отмене, когда `JobCompleted` уже может быть в пути.
A решает, можно ли ещё показать результат, а B по тому же `jobId` удаляет свою копию из `results`.
Отдельному координатору пришлось бы хранить те же статусы, которые A уже отдаёт по HTTP.

```mermaid
sequenceDiagram
    participant C as Клиент
    participant A as Сервис A
    participant Q as RabbitMQ
    participant B as Сервис B
    C->>A: POST /jobs
    Note over A: Одна транзакция — jobs (ACCEPTED) + outbox
    A-->>C: 202 и id
    A->>Q: Релей A → tasks
    Q->>B: JobAccepted
    Note over B: Одна транзакция — processed + results + outbox
    B->>Q: Релей B → results
    Q->>A: JobCompleted
    Note over A: processed + jobs (DONE)
    C->>A: GET /jobs/id
    A-->>C: DONE и результат
    opt Клиент отзывает задачу
        C->>A: DELETE /jobs/id
        Note over A: Одна транзакция — CANCELLING, очистка результата + outbox
        A-->>C: 202 CANCELLING
        A->>Q: Релей A → tasks
        Q->>B: JobCancellationRequested
        Note over B: Одна транзакция — processed + обнуление результата + outbox
        B->>Q: Релей B → results
        Q->>A: JobCancelled
        Note over A: processed + jobs (CANCELLED)
    end
```

Если отменить задачу в работе, порядок доставки может измениться. Запоздалый `JobCompleted` меняет только задачи в `ACCEPTED`.
Если отмена дошла до B раньше самой задачи, B создаёт строку с `result = NULL`.
Поздний `INSERT` с тем же `job_id` пропустит её.

Отмена прекращает выдачу результата. Она не стирает историю сообщений в outbox
и не может отозвать текст, который клиент уже прочитал.

### Где была двойная запись

В [ДЗ-10](https://github.com/STEPANPROTSKY/Application_development_2026/tree/e58a22a3fc2e2cdfaf2568a58d66bf439a00401b)
`create_job()` сначала выполнял `JOBS[job_id] = ...`, затем `publish_to_queue('tasks', ...)`.
Если брокер принял сообщение, а соединение оборвалось, обработчик ошибки мог удалить задачу
из `JOBS`. B обработал бы текст, для которого у A уже нет записи.
В B порядок был обратным. Между `publish_result()` и `PROCESSED_JOBS.add(job_id)`
воркер мог упасть и при повторной доставке отправить ещё один результат.

Теперь у сервисов отдельные схемы `service_a` и `service_b` в одном PostgreSQL.
Каждый пишет только в свою схему. Изменение состояния и запись исходящего события
фиксируются одной транзакцией. A возвращает `202` после её коммита, даже если RabbitMQ недоступен.

Каждый сервис создаёт таблицу `outbox` в своей схеме. Структура у обеих таблиц одинаковая.

| Поле | Назначение |
|---|---|
| `id uuid PRIMARY KEY` | ID события, при каждой отправке попадает в AMQP `message_id` |
| `event_type text` | Тип события в свойстве AMQP `type` |
| `payload jsonb` | Тело сообщения с `jobId` |
| `created_at timestamptz` | Время добавления в очередь на отправку |
| `published_at timestamptz` | До подтверждения брокера равно `NULL` |

Релей берёт самую старую неопубликованную строку с `FOR UPDATE SKIP LOCKED`.
Если строк нет, ждёт полсекунды. Он отправляет сообщение в durable-очередь с
`delivery_mode=2` и `mandatory=True`, ждёт подтверждения RabbitMQ и только потом
ставит `published_at`. При сбое после публикации, но до коммита отметки,
следующий запуск отправит ту же строку с прежним ID. Это и есть доставка at-least-once.

### Что произойдёт при повторе

У каждого получателя есть `processed(event_id uuid PRIMARY KEY)`.
Вставка с `ON CONFLICT DO NOTHING` и работа обработчика идут в одной транзакции.
Если ID уже есть, обработчик пропускается. В обоих случаях `basic_ack` идёт после коммита.
При откате исчезнет и отметка о получении.

- **A** получает `JobCompleted` из `results`. Дубль оставит прежние результат и `completedAt`.
  Даже с новым ID события условие `WHERE status = 'ACCEPTED'` защитит уже закрытую задачу.
- **B** публикует `JobCompleted`, а слушает только `tasks`. Копию `JobCompleted`, ошибочно отправленную в `tasks`, B отклонит как неизвестный тип. Повторный `JobAccepted` с тем же ID пропустит до вызова `process_text()`. При новом ID события для того же `jobId` первичный ключ `results.job_id` не даст сохранить второй результат и создать ещё одно событие.
- Повторный `DELETE` возвращает текущий статус. У B повторная отмена не меняет уже пустой результат и не создаёт второе подтверждение.

Два отдельных `POST` с одинаковым текстом создают две задачи. Ключ идемпотентности здесь относится к доставке событий.

### Как проверить

Тесты запускаются из корня проекта при работающем Compose.

```bash
docker compose run --rm \
  -v ./service-b/worker.py:/app/worker.py:ro \
  -v ./test_jobs.py:/app/test_jobs.py:ro \
  service-a python -m unittest -v
```

Тесты используют временные схемы PostgreSQL и отдельную очередь RabbitMQ.
В `test_crash_after_publish` после настоящего подтверждения брокера выбрасывается исключение.
Релей повторно читает outbox через новое соединение с БД. В очереди оказываются два сообщения
с одинаковым ID, а обработчик A вызывается один раз.

Можно проверить и потерю связи с брокером. После запуска сервисов остановите RabbitMQ,
отправьте задачу и посмотрите, что осталось у A.

```bash
docker compose stop rabbitmq
curl -s http://localhost:8081/jobs -H 'Content-Type: application/json' -d '{"text":"проверка"}'
docker compose exec postgres psql -U jobs -c \
  "SELECT id, event_type, published_at FROM service_a.outbox WHERE published_at IS NULL"
docker compose start rabbitmq
```

После восстановления связи задача дойдёт до `DONE` без повторного `POST`.
Тот же SQL-запрос больше не покажет её в списке ожидающих отправки.

## Kubernetes

Манифесты получены из Compose ДЗ-10 через Kompose 1.35.0.
Исходную конвертацию можно повторить отдельно от исправленных файлов.

```bash
dir=$(mktemp -d)
git show e58a22a:docker-compose.yml > "$dir/docker-compose.yml"
(cd "$dir" && kompose convert --build none)
```

- Kompose сохранил порты A (`8081`) и RabbitMQ (`5672`, `15672`). Портам Service даны имена. У B нет входящих соединений, поэтому Service ему не нужен.
- Из-за `restart: on-failure` для A и B получились одиночные Pod. В итоговых файлах оба запускаются через Deployment.
- В пробе RabbitMQ вся команда попала в один аргумент. Она разбита на `rabbitmq-diagnostics`, `-q`, `ping`. Готовность брокера проверяется по TCP. У A `/health` проверяет процесс, `/ready` — доступ к таблице задач.
- `depends_on` не переносится. Если при старте нет PostgreSQL, процесс завершится и Kubernetes перезапустит контейнер. К RabbitMQ сервисы переподключаются сами.
- PostgreSQL и тома для него и RabbitMQ добавлены после конвертации. Для локального запуска нужен кластер с StorageClass по умолчанию. Внешний доступ к API идёт через `port-forward`.

### Запуск в Minikube

```bash
minikube image build -t service-a:hw11 ./service-a
minikube image build -t service-b:hw11 ./service-b
kubectl apply -f k8s/
kubectl rollout status deployment/service-a
kubectl port-forward service/service-a 8081:8081
```
