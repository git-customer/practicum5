# Общее описание

В составе решения присутствует кластер Kafka и приложение на Python, выполняющее функции producer и consumer. Оба компонета работают на базе контейнеров docker.
Параметры кластера Kafka заданы в файле cluster/docker-compose.yml. Кластер состоит из 3 узлов broker, 1 узла zookeeper, а также узла kafka-ui.
Для сохранения состояния кластера при выключении настроены volumes на диске. Для кластера Kafka и приложения настроена общая сеть "kafka_shared_network", что позволяет отдельным контейнерам общаться между собой.
Параметры приложения Python заданы в файлах app/docker-compose.yml и app/Dockerfile.  
На кластере включено шифрование SSL и авторизация доступа при помощи ACL.


# Подготовка сертификатов

В составе решения в папке creds уже подготовлен необходимый набор сертификатов и хранилищ. При необходимости, их можно создать самостоятельно, используя команды из файла commands.txt


# Запуск Kafka-кластера

1. Установить docker по инструкции https://docs.docker.com/engine/install
2. Запустить контейнеры кластера Kafka. Если не указывать ключ -d, при запуске сразу будут видны логи, по которым можно убедиться в отсутствии ошибок.  
`cd cluster && sudo docker compose up -d`


# Проверка работы кластера Kafka в консоли сервера

1. Вывести список запущенных контейнеров.  
`sudo docker ps`  
2. Проверить доступность брокеров по SSL.  
`openssl s_client -connect localhost:9013 -tls1_3 -showcerts`  
3. Проверить список топиков. Команда должна вернуть пустой список, так как топики ещё не созданы.  
`sudo docker exec -it kafka1 kafka-topics --list --bootstrap-server localhost:9093 --command-config /etc/kafka/secrets/client-ssl.properties`  
4. Проверить логи конкретного контейнера и найти там значения, связанные с ssl.  
`sudo docker logs kafka1 | grep -i 'ssl'`



# Создание топиков

Для работы приложения необходимо создать топики "topic-1" и "topic-2":  
```
sudo docker exec -it kafka1 kafka-topics --bootstrap-server localhost:9093 --create --topic topic-1 --replication-factor 3 --partitions 1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-topics --bootstrap-server localhost:9093 --create --topic topic-2 --replication-factor 3 --partitions 1 --command-config /etc/kafka/secrets/client-ssl.properties
```


# Настройка ACL

Права настраиваются следующим образом: 
1. Для группы "ssl-consumer-group" выдаются права на чтение.
2. Топик "topic-1" доступен как для продюсеров, так и для консьюмеров.
3. В топик "topic-2" продюсеры могут отправлять сообщения, а консьюмеры не имеют доступа к чтению данных.  
```
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Read --group "ssl-consumer-group" --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Read --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Write --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Write --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
```


# Запуск приложения

Команда:  
`cd app && sudo docker compose up`

Примером успешного запуска будут логи в консоли об отправке и получении сообщений. При этом, как и планировалось, консьюмер не может читать из topic-2, о чём свидетельствует ошибка TOPIC_AUTHORIZATION_FAILED.  
```
[+] up 4/4
 ✔ Image app-producer       Built                                                                                                                                                        6.3s
 ✔ Image app-consumer       Built                                                                                                                                                        6.3s
 ✔ Container app-consumer-1 Created                                                                                                                                                      0.6s
 ✔ Container app-producer-1 Created                                                                                                                                                      0.6s
Attaching to consumer-1, producer-1
producer-1  | 2026-07-01 16:13:21,203 INFO: Продюсер начинает отправку
producer-1  | 2026-07-01 16:13:24,206 INFO: Сообщение доставлено в топик topic-2 и партицию 0
producer-1  | 2026-07-01 16:13:24,206 INFO: Сообщение доставлено в топик topic-1 и партицию 0
producer-1  | 2026-07-01 16:13:27,207 INFO: Сообщение доставлено в топик topic-1 и партицию 0
producer-1  | 2026-07-01 16:13:27,207 INFO: Сообщение доставлено в топик topic-2 и партицию 0
consumer-1  | 2026-07-01 16:13:27,654 INFO: Получено сообщение из топика topic-1: Сообщение key-407b28b7-dfc7-4ce0-835d-49492b0a66f0, offset=0
consumer-1  | 2026-07-01 16:13:27,674 ERROR: Ошибка при получении из топика topic-2: KafkaError{code=TOPIC_AUTHORIZATION_FAILED,val=29,str="Fetch from broker 2 failed: Broker: Topic authorization failed"}
consumer-1  | 2026-07-01 16:13:27,674 INFO: Получено сообщение из топика topic-1: Сообщение key-ce3f4ee7-ea45-43ca-b83c-3fab2c3dc3f7, offset=1
consumer-1  | 2026-07-01 16:13:27,796 INFO: Получено сообщение из топика topic-1: Сообщение key-f36db737-4340-40e9-be76-847d82da526a, offset=2
producer-1  | 2026-07-01 16:13:30,226 INFO: Сообщение доставлено в топик topic-2 и партицию 0
producer-1  | 2026-07-01 16:13:30,226 INFO: Сообщение доставлено в топик topic-1 и партицию 0
consumer-1  | 2026-07-01 16:13:30,349 INFO: Получено сообщение из топика topic-1: Сообщение key-f55dfb63-7730-4f37-9897-b6e6555ef5af, offset=3
producer-1  | 2026-07-01 16:13:33,228 INFO: Сообщение доставлено в топик topic-2 и партицию 0
producer-1  | 2026-07-01 16:13:33,229 INFO: Сообщение доставлено в топик topic-1 и партицию 0
consumer-1  | 2026-07-01 16:13:33,303 INFO: Получено сообщение из топика topic-1: Сообщение key-5672006e-6262-4420-bbd7-0667cc510878, offset=4
producer-1  | 2026-07-01 16:13:36,232 INFO: Сообщение доставлено в топик topic-1 и партицию 0
producer-1  | 2026-07-01 16:13:36,233 INFO: Сообщение доставлено в топик topic-2 и партицию 0
consumer-1  | 2026-07-01 16:13:36,291 INFO: Получено сообщение из топика topic-1: Сообщение key-3c919865-81c7-4c3c-aaa3-1b22de6359de, offset=5
producer-1  | 2026-07-01 16:13:39,235 INFO: Сообщение доставлено в топик topic-1 и партицию 0
producer-1  | 2026-07-01 16:13:39,235 INFO: Сообщение доставлено в топик topic-2 и партицию 0
consumer-1  | 2026-07-01 16:13:39,285 INFO: Получено сообщение из топика topic-1: Сообщение key-616646e2-a757-4865-acf3-d51bf285005b, offset=6
producer-1  | 2026-07-01 16:13:42,239 INFO: Сообщение доставлено в топик topic-2 и партицию 0
producer-1  | 2026-07-01 16:13:42,239 INFO: Сообщение доставлено в топик topic-1 и партицию 0
consumer-1  | 2026-07-01 16:13:42,278 INFO: Получено сообщение из топика topic-1: Сообщение key-450e31dc-14ae-436f-b2c7-981d0a1a0894, offset=7
```
