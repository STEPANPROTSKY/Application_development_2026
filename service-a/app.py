import json
import logging
import threading
import time
import uuid

import pika
import psycopg
from flask import Flask, request
from psycopg import sql
from psycopg.types.json import Jsonb

app = Flask(__name__)
SCHEMA = "service_a"


def connect():
    return psycopg.connect(options=f"-c search_path={SCHEMA}")


def init_db():
    with connect() as db:
        db.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        db.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id uuid PRIMARY KEY,
                status text NOT NULL CHECK (status IN ('ACCEPTED', 'DONE', 'CANCELLING', 'CANCELLED')),
                result jsonb,
                completed_at text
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


@app.post("/jobs")
def create_job():
    data = request.get_json()
    text = data.get("text") if isinstance(data, dict) else None
    if not isinstance(text, str) or not text.strip():
        return {"code": 400, "message": "Поле 'text' должно быть непустой строкой"}, 400

    job_id = str(uuid.uuid4())
    with connect() as db:
        db.execute("INSERT INTO jobs (id, status) VALUES (%s, 'ACCEPTED')", (job_id,))
        emit(db, "JobAccepted", {"jobId": job_id, "text": text})
    return {"id": job_id, "status": "ACCEPTED"}, 202


@app.get("/jobs/<uuid:job_id>")
def get_job(job_id):
    with connect() as db:
        row = db.execute("SELECT status, result, completed_at FROM jobs WHERE id = %s",
                         (job_id,)).fetchone()
    if not row:
        return {"code": 404, "message": "Задача не найдена"}, 404
    job = {"id": str(job_id), "status": row[0]}
    if row[0] == "DONE":
        job.update(result=row[1], completedAt=row[2])
    return job


@app.delete("/jobs/<uuid:job_id>")
def cancel_job(job_id):
    with connect() as db:
        row = db.execute("SELECT status FROM jobs WHERE id = %s FOR UPDATE",
                         (job_id,)).fetchone()
        if not row:
            return {"code": 404, "message": "Задача не найдена"}, 404
        status = row[0]
        if status in ("ACCEPTED", "DONE"):
            db.execute("""
                UPDATE jobs SET status = 'CANCELLING', result = NULL, completed_at = NULL
                WHERE id = %s
            """, (job_id,))
            emit(db, "JobCancellationRequested", {"jobId": str(job_id)})
            status = "CANCELLING"
    return {"id": str(job_id), "status": status}, 200 if status == "CANCELLED" else 202


def complete(db, event):
    db.execute("""
        UPDATE jobs SET status = 'DONE', result = %s, completed_at = %s
        WHERE id = %s AND status = 'ACCEPTED'
    """, (Jsonb(event["result"]), event["completedAt"], event["jobId"]))


def cancelled(db, event):
    db.execute("""
        UPDATE jobs SET status = 'CANCELLED' WHERE id = %s AND status = 'CANCELLING'
    """, (event["jobId"],))


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    with connect() as db:
        db.execute("SELECT 1 FROM jobs LIMIT 1")
    return {"status": "ready"}


if __name__ == "__main__":
    init_db()
    handlers = {"JobCompleted": complete, "JobCancelled": cancelled}
    threading.Thread(target=run, args=("tasks",), daemon=True).start()
    threading.Thread(target=run, args=("results", handlers), daemon=True).start()
    app.run(host="0.0.0.0", port=8081)
