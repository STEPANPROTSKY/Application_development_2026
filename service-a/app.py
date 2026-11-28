# service A: API приёма задач и результатов
# принимает POST /jobs, отвечает 202 Accepted
# GET /jobs/{id} возвращает статус и результат

import json
import uuid
import threading
import time
import pika
from flask import Flask, request, jsonify

app = Flask(__name__)

# хранилище задач в памяти. Формат: {job_id: {"text": "...", "status": "ACCEPTED" | "DONE", "result": None, "completedAt": None}}
JOBS = {}

# RabbitMQ параметры
RABBITMQ_HOST = 'rabbitmq'
RABBITMQ_USER = 'guest'
RABBITMQ_PASS = 'guest'


def _error(code, message):
    """утилита для формирования ошибки"""
    return {"code": code, "message": message}, code


def _dto(job_id):
    """преобразование внутреннего объекта в DTO для клиента"""
    job = JOBS.get(job_id)
    if not job:
        return None
    
    result = {
        "id": job_id,
        "status": job["status"],
    }
    
    if job["status"] == "DONE":
        result["result"] = job["result"]
        result["completedAt"] = job["completedAt"]
    
    return result


def publish_to_queue(queue_name, message):
    """отправить сообщение в очередь RabbitMQ"""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials,
        heartbeat=600,
        blocked_connection_timeout=300
    ))
    channel = connection.channel()
    
    # объявляем очередь как durable
    channel.queue_declare(queue=queue_name, durable=True, auto_delete=False)
    
    # публикуем с persistent delivery mode (2)
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    
    connection.close()


def consume_results():
    """фоновый консьюмер очереди results, обновляет статус задач на DONE"""
    def _consume():
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        connection = pika.BlockingConnection(pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            credentials=credentials,
            heartbeat=600,
            blocked_connection_timeout=300
        ))
        channel = connection.channel()
        
        queue_name = 'results'
        channel.queue_declare(queue=queue_name, durable=True, auto_delete=False)
        
        def callback(ch, method, properties, body):
            try:
                message = json.loads(body)
                job_id = message.get('jobId')
                result = message.get('result')
                completed_at = message.get('completedAt')
                
                # обновляем задачу
                if job_id in JOBS:
                    JOBS[job_id]['status'] = 'DONE'
                    JOBS[job_id]['result'] = result
                    JOBS[job_id]['completedAt'] = completed_at
                    print(f"[A] Job {job_id} marked as DONE with result: {result}")
                
                # подтверждаем обработку
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                print(f"[A] Error processing result: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue=queue_name, on_message_callback=callback)
        
        print("[A] Consumer started, waiting for results...")
        channel.start_consuming()
    
    thread = threading.Thread(target=_consume, daemon=True)
    thread.start()


@app.route('/jobs', methods=['POST'])
def create_job():
    """POST /jobs - принять задачу, отправить в очередь, вернуть 202"""
    data = request.get_json()
    
    if not data or 'text' not in data:
        return _error(400, "Требуется поле 'text'")
    
    text = data['text']
    if not isinstance(text, str) or not text.strip():
        return _error(400, "Поле 'text' должно быть непустой строкой")
    
    # генерируем UUID
    job_id = str(uuid.uuid4())
    
    # сохраняем в памяти
    JOBS[job_id] = {
        "text": text,
        "status": "ACCEPTED",
        "result": None,
        "completedAt": None
    }
    
    # отправляем в очередь tasks
    try:
        publish_to_queue('tasks', {
            'jobId': job_id,
            'text': text
        })
        print(f"[A] Job {job_id} created and published to tasks")
    except Exception as e:
        print(f"[A] Error publishing to queue: {e}")
        JOBS.pop(job_id, None)
        return _error(500, "Ошибка при отправке задачи в очередь")
    
    return jsonify({
        "id": job_id,
        "status": "ACCEPTED"
    }), 202


@app.route('/jobs/<job_id>', methods=['GET'])
def get_job(job_id):
    """GET /jobs/{id} - получить статус и результат"""
    if job_id not in JOBS:
        return _error(404, "Задача не найдена")
    
    return jsonify(_dto(job_id))


@app.route('/health', methods=['GET'])
def health():
    """liveness probe для Docker"""
    return jsonify({"status": "ok"}), 200


if __name__ == '__main__':
    # запускаем консьюмер результатов в фоне
    consume_results()
    
    # даём время на подключение к RabbitMQ
    time.sleep(2)
    
    # запускаем Flask
    app.run(host='0.0.0.0', port=8081, debug=False, threaded=True)
