# service B: обработчик задач
# слушает очередь tasks, обрабатывает с задержкой, публикует результат в results

import json
import time
import pika
from datetime import datetime

# RabbitMQ параметры
RABBITMQ_HOST = 'rabbitmq'
RABBITMQ_USER = 'guest'
RABBITMQ_PASS = 'guest'

# tracking processed jobs для идемпотентности (защита от дублей)
PROCESSED_JOBS = set()


def process_text(text):
    """обработка текста: подсчёт слов и преобразование в верхний регистр"""
    words = text.strip().split()
    word_count = len(words)
    transformed = text.upper()
    
    return {
        "wordCount": word_count,
        "transformed": transformed
    }


def publish_result(job_id, result):
    """отправить результат в очередь results"""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials,
        heartbeat=600,
        blocked_connection_timeout=300
    ))
    channel = connection.channel()
    
    # объявляем очередь как durable
    channel.queue_declare(queue='results', durable=True, auto_delete=False)
    
    # формируем событие JobCompleted
    message = {
        'jobId': job_id,
        'result': result,
        'completedAt': datetime.utcnow().isoformat() + 'Z'
    }
    
    # публикуем с persistent delivery mode (2)
    channel.basic_publish(
        exchange='',
        routing_key='results',
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    
    connection.close()


def consume_tasks():
    """слушать очередь tasks, обрабатывать, отправлять результаты"""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials,
        heartbeat=600,
        blocked_connection_timeout=300
    ))
    channel = connection.channel()
    
    queue_name = 'tasks'
    # объявляем очередь как durable
    channel.queue_declare(queue=queue_name, durable=True, auto_delete=False)
    
    def callback(ch, method, properties, body):
        """callback для обработки сообщения из очереди"""
        try:
            message = json.loads(body)
            job_id = message.get('jobId')
            text = message.get('text')
            
            # идемпотентность: проверяем, обрабатывали ли эту задачу
            if job_id in PROCESSED_JOBS:
                print(f"[B] Job {job_id} already processed, skipping (at-least-once protection)")
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            
            print(f"[B] Processing job {job_id}: '{text}'")
            
            # имитируем долгую обработку (2-3 секунды)
            time.sleep(3)
            
            # обрабатываем текст
            result = process_text(text)
            print(f"[B] Job {job_id} processed, result: {result}")
            
            # отправляем результат в очередь results
            publish_result(job_id, result)
            print(f"[B] Result published for job {job_id}")
            
            # только после успешной публикации результата отмечаем как обработано
            PROCESSED_JOBS.add(job_id)
            
            # подтверждаем обработку сообщения из очереди tasks
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
        except Exception as e:
            print(f"[B] Error processing message: {e}")
            # отправляем сообщение обратно в очередь для повторной попытки
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    
    # обрабатываем по одному сообщению за раз
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue_name, on_message_callback=callback)
    
    print("[B] Consumer started, waiting for tasks...")
    channel.start_consuming()


if __name__ == '__main__':
    # даём время на инициализацию RabbitMQ
    time.sleep(2)
    
    consume_tasks()
