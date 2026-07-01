from confluent_kafka import Producer
from confluent_kafka.serialization import IntegerSerializer, StringSerializer, SerializationContext, MessageField
import logging
import time
import uuid

# Настройка логирования
logger = logging.getLogger("Kafka producer")
logger.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s %(levelname)s: %(message)s')
# Для консоли
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

# Конфигурация продюсера
conf = {
    "bootstrap.servers": "kafka1:9093,kafka2:9093,kafka3:9093",
    # Гарантия доставки
    "acks": "all",
    # Повторы отправки при сетевых сбоях
    "retries": 5,
    # Пауза между повторными попытками в мc
    "retry.backoff.ms": 200,
	# Настройки SSL
	"security.protocol": "SSL",
    "ssl.ca.location": "/app/certs/ca.crt",  # Сертификат центра сертификации
    "ssl.certificate.location": "/app/certs/kafka-producer.crt",  # Сертификат клиента Kafka
    "ssl.key.location": "/app/certs/kafka-producer.key"  # Приватный ключ для клиента Kafka
}

# Функция обратного вызова для подтверждения доставки
def delivery_report(err, msg):
   if err is not None:
       logger.error(f"Сбой доставки сообщения: {err}")
   else:
       logger.info(f"Сообщение доставлено в топик {msg.topic()} и партицию {msg.partition()}")

# Создание продюсера
producer = Producer(conf)

# Имена топиков
topic1 = "topic-1"
topic2 = "topic-2"

# Определение сериализации ключа и значения
key_serializer = StringSerializer('utf-8')
value_serializer = StringSerializer('utf-8')

# Отправка сообщений в бесконечном цикле
logger.info("Продюсер начинает отправку")
try:
    while True:
        # Сообщение для отправки
        message_key = f"key-{uuid.uuid4()}"
        message_value = "Сообщение " + message_key

        # Отправка сообщения в первый топик
        producer.produce(
            topic = topic1,
            key = key_serializer(message_key, SerializationContext(topic1, MessageField.KEY)),
            value = value_serializer(message_value, SerializationContext(topic1, MessageField.VALUE)),
            on_delivery = delivery_report
        )
        producer.poll(0)

        # Отправка сообщения во второй топик
        producer.produce(
            topic = topic2,
            key = key_serializer(message_key, SerializationContext(topic2, MessageField.KEY)),
            value = value_serializer(message_value, SerializationContext(topic2, MessageField.VALUE)),
            on_delivery = delivery_report
        )
        producer.poll(0)

        time.sleep(3)
except Exception as e:
    logger.error(f"Произошла ошибка при отправке: {e}")
finally:
    # Ожидание завершения отправки всех сообщений
    producer.flush()
