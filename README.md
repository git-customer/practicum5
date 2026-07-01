# Общее описание.

В составе решения присутствует кластер Kafka и приложение на Python, выполняющее функции producer и consumer. Оба компонета работают на базе контейнеров docker.
Параметры кластера Kafka заданы в файле cluster/docker-compose.yml. Кластер состоит из 3 узлов broker, 1 узла zookeeper, а также узла kafka-ui.
Для сохранения состояния кластера при выключении настроены volumes на диске. Для кластера Kafka и приложения настроена общая сеть "kafka_shared_network", что позволяет отдельным контейнерам общаться между собой.
Параметры приложения Python заданы в файлах app/docker-compose.yml и app/Dockerfile.


# Подготовка сертификатов.

В составе решения в папке creds уже подготовлен необходимый набор сертификатов и хранилищ. При необходимости, их можно создать самостоятельно, используя команды из файла commands.txt


# Запуск Kafka-кластера.

1. Установить docker по инструкции https://docs.docker.com/engine/install
2. Запустить контейнеры кластера Kafka. Если не указывать ключ -d, при запуске сразу будут видны логи, по которым можно убедиться в отсутствии ошибок.  
`cd cluster && sudo docker compose up -d`


# Проверка работы кластера Kafka в консоли сервера.

1. Вывести список запущенных контейнеров.  
`sudo docker ps`  
2. Проверить список топиков. Команда должна вернуть пустой список, так как топики ещё не созданы.  
`sudo docker exec -it kafka1 kafka-topics --list --bootstrap-server localhost:9093 --command-config /etc/kafka/secrets/client-ssl.properties`  
3. Проверить логи конкретного контейнера и найти там значения настроенных параметров, например папок логов.  
`sudo docker logs kafka1 | grep -i 'ssl'`



# Создание топиков.

Для работы приложения необходимо создать топики "topic-1" и "topic-2":  
```
sudo docker exec -it kafka1 kafka-topics --bootstrap-server localhost:9093 --create --topic topic-1 --replication-factor 3 --partitions 1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-topics --bootstrap-server localhost:9093 --create --topic topic-2 --replication-factor 3 --partitions 1 --command-config /etc/kafka/secrets/client-ssl.properties
```


# Настройка ACL для топиков.

Права настраиваются следующим образом: 
1. topic-1 доступен как для продюсеров, так и для консьюмеров.
2. В topic-2 продюсеры могут отправлять сообщения, а консьюмеры не имеют доступа к чтению данных.
```
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Read --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-consumer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Write --topic topic-1 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Describe --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
sudo docker exec -it kafka1 kafka-acls --bootstrap-server localhost:9093 --add --allow-principal "User:CN=kafka-producer,L=Moscow,OU=Practice,O=Yandex,C=RU" --operation Write --topic topic-2 --command-config /etc/kafka/secrets/client-ssl.properties
```


# Запуск приложения.

Команда:  
`cd app && sudo docker compose up`

Примером успешного запуска будут логи в консоли об отправке и получении сообщений.  
```

```
