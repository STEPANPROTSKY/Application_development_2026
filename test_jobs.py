import json
import unittest
import uuid
from unittest.mock import patch

import pika
import psycopg
from psycopg import sql

import app
import worker


def drop_schema(name):
    with psycopg.connect() as db:
        db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


class JobTests(unittest.TestCase):
    def setUp(self):
        for service in (app, worker):
            schema = "test_" + uuid.uuid4().hex
            self.enterContext(patch.object(service, "SCHEMA", schema))
            service.init_db()
            self.addCleanup(drop_schema, schema)

        self.client = app.app.test_client()
        response = self.client.post("/jobs", json={"text": "два слова"})
        self.assertEqual(response.status_code, 202)
        self.job_id = response.json["id"]
        self.path = "/jobs/" + self.job_id
        self.task = {"jobId": self.job_id, "text": "два слова"}

    def test_duplicate_task(self):
        props = pika.BasicProperties(message_id=str(uuid.uuid4()), type="JobAccepted")
        with patch.object(worker, "process_text", wraps=worker.process_text) as process:
            for _ in range(2):
                worker.handle(worker.process, props, json.dumps(self.task))
            process.assert_called_once_with("два слова")
        with worker.connect() as db:
            self.assertEqual(db.execute("SELECT event_type FROM outbox").fetchall(),
                             [("JobCompleted",)])
            self.assertEqual(db.execute("SELECT result FROM results").fetchall(),
                             [({"wordCount": 2, "transformed": "ДВА СЛОВА"},)])

    def test_crash_after_publish(self):
        with worker.connect() as db:
            worker.process(db, self.task)

        with pika.BlockingConnection(pika.ConnectionParameters("rabbitmq")) as connection:
            channel = connection.channel()
            channel.confirm_delivery()
            queue = channel.queue_declare(queue="", exclusive=True).method.queue
            publish = channel.basic_publish

            def publish_then_crash(**kwargs):
                publish(**kwargs)
                raise RuntimeError("crash after confirm")

            with patch.object(channel, "basic_publish", publish_then_crash):
                with self.assertRaisesRegex(RuntimeError, "crash after confirm"):
                    with worker.connect() as db:
                        worker.relay_once(db, channel, queue)

            with worker.connect() as db:
                self.assertTrue(worker.relay_once(db, channel, queue))
                self.assertFalse(worker.relay_once(db, channel, queue))

            ids = []
            with patch.object(app, "complete", wraps=app.complete) as complete:
                for _ in range(2):
                    method, props, body = channel.basic_get(queue)
                    self.assertEqual(props.type, "JobCompleted")
                    ids.append(props.message_id)
                    app.handle(complete, props, body)
                    channel.basic_ack(method.delivery_tag)
                    self.assertEqual(self.client.get(self.path).json["status"], "DONE")
                complete.assert_called_once()
            self.assertEqual(ids[0], ids[1])

    def test_outbox_failure_rolls_back_cancellation(self):
        with patch.dict(app.app.config, TESTING=True):
            with patch.object(app, "emit", side_effect=RuntimeError("outbox failed")):
                with self.assertRaisesRegex(RuntimeError, "outbox failed"):
                    self.client.delete(self.path)
        self.assertEqual(self.client.get(self.path).json["status"], "ACCEPTED")

    def test_cancel_before_delivery(self):
        for _ in range(2):
            self.assertEqual(self.client.delete(self.path).json["status"], "CANCELLING")
        with app.connect() as db:
            self.assertEqual(db.execute("SELECT event_type FROM outbox ORDER BY created_at").fetchall(),
                             [("JobAccepted",), ("JobCancellationRequested",)])

        with worker.connect() as db:
            worker.cancel(db, self.task)
            worker.process(db, self.task)
            self.assertEqual(db.execute("SELECT event_type FROM outbox").fetchall(),
                             [("JobCancelled",)])
            self.assertEqual(db.execute("SELECT result FROM results").fetchall(), [(None,)])
        with app.connect() as db:
            app.cancelled(db, self.task)
        self.assertEqual(self.client.get(self.path).json, {"id": self.job_id, "status": "CANCELLED"})

    def test_cancel_completed_job(self):
        with worker.connect() as db:
            worker.process(db, self.task)
            event, = db.execute("SELECT payload FROM outbox").fetchone()
        with app.connect() as db:
            app.complete(db, event)
        self.assertEqual(self.client.get(self.path).json["status"], "DONE")
        self.client.delete(self.path)
        with worker.connect() as db:
            worker.cancel(db, self.task)
            self.assertEqual(db.execute("SELECT result FROM results").fetchone(), (None,))
        with app.connect() as db:
            app.cancelled(db, self.task)
            app.complete(db, event)
        self.assertEqual(self.client.get(self.path).json, {"id": self.job_id, "status": "CANCELLED"})
