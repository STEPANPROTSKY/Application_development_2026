import json
import logging
import threading
import time
from datetime import datetime, timezone

import pika
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

SCHEMA = "service_b"


def connect():
    return psycopg.connect(options=f"-c search_path={SCHEMA}")


def init_db():
    with connect() as db:
        db.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        db.execute("""
            CREATE TABLE IF NOT EXISTS results (
                job_id uuid PRIMARY KEY,
                result jsonb
            );
            CREATE TABLE IF NOT EXISTS outbox (
                id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
                event_type text NOT NULL,
                payload jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                published_at timestamptz
            );
            CREATE INDEX IF NOT EXISTS pending ON outbox(created_at)
                WHERE published_at IS NULL;
            CREATE TABLE IF NOT EXISTS processed (event_id uuid PRIMARY KEY);
        """)


def emit(db, event_type, payload):
    db.execute("INSERT INTO outbox (event_type, payload) VALUES (%s, %s)",
               (event_type, Jsonb(payload)))


def relay_once(db, channel, queue):
    with db.transaction():
        row = db.execute("""
            SELECT id, event_type, payload FROM outbox
            WHERE published_at IS NULL ORDER BY created_at
            LIMIT 1 FOR UPDATE SKIP LOCKED
        """).fetchone()
        if not row:
            return False

        event_id, event_type, payload = row
        channel.basic_publish(
            exchange="", routing_key=queue, mandatory=True,
            body=json.dumps(payload),
            properties=pika.BasicProperties(
                message_id=str(event_id), type=event_type, delivery_mode=2
            )
        )
        db.execute("UPDATE outbox SET published_at = now() WHERE id = %s", (event_id,))
        return True


def handle(handler, properties, body):
    with connect() as db:
        inserted = db.execute("""
            INSERT INTO processed (event_id) VALUES (%s) ON CONFLICT DO NOTHING
        """, (properties.message_id,))
        if inserted.rowcount:
            handler(db, json.loads(body))


def relay(connection, channel, queue):
    channel.confirm_delivery()
    with connect() as db:
        while True:
            if not relay_once(db, channel, queue):
                connection.sleep(0.5)


def consume(channel, queue, handlers):
    def callback(ch, method, properties, body):
        handler = handlers.get(properties.type)
        if not handler or not properties.message_id:
            logging.warning("Unexpected message in %s: %s", queue, properties.type)
            ch.basic_reject(method.delivery_tag, requeue=False)
            return
        try:
            handle(handler, properties, body)
        except (ValueError, KeyError, TypeError, psycopg.DataError):
            logging.exception("Invalid message in %s", queue)
            ch.basic_reject(method.delivery_tag, requeue=False)
            return
        ch.basic_ack(method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue, on_message_callback=callback)
    channel.start_consuming()


def run(queue, handlers=None):
    params = pika.ConnectionParameters(host="rabbitmq", blocked_connection_timeout=15)
    while True:
        try:
            with pika.BlockingConnection(params) as connection:
                channel = connection.channel()
                channel.queue_declare(queue=queue, durable=True)
                if handlers is None:
                    relay(connection, channel, queue)
                else:
                    consume(channel, queue, handlers)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError) as exc:
            # При обрыве соединения RabbitMQ вернёт неподтверждённое сообщение.
            logging.warning("%s: %s. Retrying in 3s", queue, exc)
            time.sleep(3)


def process_text(text):
    time.sleep(3)
    return {"wordCount": len(text.split()), "transformed": text.upper()}


def process(db, event):
    job_id = event["jobId"]
    result = process_text(event["text"])
    saved = db.execute("""
        INSERT INTO results (job_id, result) VALUES (%s, %s)
        ON CONFLICT DO NOTHING
    """, (job_id, Jsonb(result)))
    if saved.rowcount:
        emit(db, "JobCompleted", {
            "jobId": job_id,
            "result": result,
            "completedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        })


def cancel(db, event):
    # Строка с NULL блокирует запоздалый JobAccepted для той же задачи.
    changed = db.execute("""
        INSERT INTO results (job_id, result) VALUES (%s, NULL)
        ON CONFLICT (job_id) DO UPDATE SET result = NULL
        WHERE results.result IS NOT NULL
    """, (event["jobId"],))
    if changed.rowcount:
        emit(db, "JobCancelled", {"jobId": event["jobId"]})


if __name__ == "__main__":
    init_db()
    threading.Thread(target=run, args=("results",), daemon=True).start()
    run("tasks", {"JobAccepted": process, "JobCancellationRequested": cancel})
