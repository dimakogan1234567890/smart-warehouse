# Smart Warehouse — ДЗ №6

Система на Python обрабатывает события склада через Kafka и сохраняет состояние в кластере Cassandra из трёх нод. Реализованы восемь типов событий, защита от дублей, обработка устаревших событий, DLQ, мониторинг и две версии Avro-схемы.

## Состав проекта

| Файл | Назначение |
|---|---|
| `app/wms.py` | Producer, HTTP API, команды отправки событий |
| `app/consumer.py` | Consumer group, ручной commit, DLQ, журнал обработки |
| `app/domain.py` | Проверка событий и расчёт состояния |
| `app/processor.py` | Идемпотентность и восстановление |
| `app/storage.py` | Запросы Cassandra и LOGGED BATCH |
| `app/broker.py` | Avro, Schema Registry, подтверждение публикации |
| `app/init.py`, `migrations/` | Автоматическое создание топиков, схем и таблиц |
| `app/monitoring.py`, `monitoring/` | Метрики, алерты, Grafana |
| `schemas/`, `examples/` | Avro V1/V2 и пример события |
| `tests/`, `run_tests.py` | Модульные и интеграционные проверки |

## Запуск в Windows CMD

Команды выполняются из распакованной папки `smart-warehouse-dz6`. Требуется Docker Desktop в режиме Linux containers с Docker Compose. Для полного стенда ориентир — 8 ГБ памяти, доступной Docker; первый запуск трёх нод занимает несколько минут. Python на Windows нужен только для `run_tests.py` и локальных тестов: сервисы работают внутри контейнеров.

```cmd
docker compose up -d --build
docker compose ps -a
docker compose logs -f consumer
```

`docker compose up` также поднимает весь стенд, оставляя логи в текущем окне. Современная команда `docker compose` соответствует `docker-compose` из условия. Контейнер `init` создаёт топики, регистрирует схемы, применяет миграции и завершается с кодом 0. Повторный запуск не обнуляет остатки.

| Адрес | Назначение |
|---|---|
| http://localhost:8000/health | Проверка Kafka и Cassandra со стороны consumer |
| http://localhost:8000/metrics | Метрики consumer |
| http://localhost:8082/events | HTTP POST событий в WMS |
| http://localhost:8081/subjects | Schema Registry |
| http://localhost:9090 | Prometheus; алерты на странице `/alerts` |
| http://localhost:3000/d/warehouse | Grafana: логин `admin`, пароль `warehouse-demo` |

Порты опубликованы только на localhost. Стенд использует демонстрационные настройки без TLS. Имена контейнеров Cassandra фиксированы для команд из задания. Остановка с сохранением данных:

```cmd
docker compose down
```

## Обработка и восстановление

WMS сериализует событие в Avro и публикует его в `warehouse-events` с `acks=all` и идемпотентным producer. Подтверждение WMS означает запись в Kafka. Consumer группы `warehouse-state-consumer` читает событие при отключённых автоматическом commit и автоматическом сохранении offset.

По `event_id` проверяется журнал. Для нового события рассчитываются абсолютные значения остатков и сохраняется неизменяемый план через `IF NOT EXISTS`. Затем один `LOGGED BATCH` обновляет остатки, агрегаты, занятость зон, заказ, аудит и отметку обработки с `QUORUM`. Только после успешного BATCH выполняется синхронный commit Kafka. В лог записываются `event_id`, `event_type`, `partition`, `offset`, результат.

При повторной доставке применяется сохранённый план с исходным Cassandra timestamp. Количества записываются абсолютными значениями, поэтому повтор не прибавляет товар второй раз. Более старый план не перезаписывает новые значения. Даже при видимой отметке обработки BATCH повторяется: отметка могла стать видна раньше остальных строк. Хеш содержимого не позволяет использовать тот же `event_id` для другого события.

При недоступности инфраструктуры commit не выполняется, обработка повторяется. После 120 секунд ошибок процесс завершается и перезапускается Docker. Следующее событие не обрабатывается до завершения текущего.

Топик имеет **одну партицию и одного активного обработчика**. Это последовательность для всего склада, включая заказы с несколькими товарами. Она исключает конкурентный read-modify-write общих агрегатов. Увеличение числа партиций и запуск независимых групп записи требуют другой схемы координации.

`LOGGED BATCH` обеспечивает завершение всех мутаций, но **не даёт изоляции между разными партициями**, как SQL-транзакция. Во время выполнения или восстановления внешний читатель может временно увидеть часть изменений. Обработчик устраняет незавершённое обновление повтором сохранённого BATCH. Абсолютно одновременная видимость всех таблиц не заявляется.

## Модель Cassandra

| Таблица | Partition key | Clustering key | Запрос |
|---|---|---|---|
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остаток товара в одной или всех его зонах |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары зоны |
| `inventory_by_product` | `product_id` | — | Общие доступное и зарезервированное количества |
| `orders` | `order_id` | — | Статус и позиции заказа |
| `zones` / `zone_state` | `zone_id` | — | Вместимость / занятое количество |
| `events_by_product_day` | `(product_id, event_day)` | `timestamp_us DESC, event_id` | История товара за день |
| `processed_events` / `event_journal` | `event_id` | — | Результат / план восстановления |
| `state_meta` / `schema_migrations` | `name` / `version` | — | Timestamp записи / применённые миграции |

Таблицы соответствуют запросам, JOIN и `ALLOW FILTERING` не используются. Агрегаты денормализованы; история разделена по дням. Предполагаются ограниченные размеры склада и дневного потока; автоматическое архивирование журнала не реализовано.

Keyspace `warehouse`: `NetworkTopologyStrategy`, `dc1: 3`. Чтения и записи выполняются с `QUORUM`: при RF=3 требуются две реплики, а пересечение кворумов позволяет читать последние подтверждённые записи. `ONE` быстрее и доступнее, но может вернуть устаревший остаток; для расчёта нового состояния это нежелательно. `ALL` требует доступности всех трёх реплик.

## События

Обязательные поля: `event_id`, `event_type`, `timestamp` в ISO 8601 с часовым поясом. `quantity` — положительное целое, для пересчёта допускается ноль. Идентификаторы ограничены 128 символами, заказ — восемью позициями для небольшого BATCH.

| Событие | Изменение |
|---|---|
| `PRODUCT_RECEIVED` | `available += quantity` |
| `PRODUCT_SHIPPED` | `available -= quantity` |
| `PRODUCT_MOVED` | Перенос доступного количества из `from_zone` в `to_zone` |
| `PRODUCT_RESERVED` | `available -= quantity`, `reserved += quantity` |
| `PRODUCT_RELEASED` | Снятие ручного резерва: `reserved -= quantity`, `available += quantity` |
| `INVENTORY_COUNTED` | `available = quantity`, резерв сохраняется |
| `ORDER_CREATED` | Создание заказа `CREATED`, резервирование всех позиций |
| `ORDER_COMPLETED` | Статус `COMPLETED`, отгрузка резерва; available не меняется |

Отрицательные остатки, неизвестные зоны, нехватка товара и превышение вместимости отклоняются целиком. Создаются `ZONE-A`, `ZONE-B`, `ZONE-C` вместимостью по 1 000 000 единиц. Ручной резерв учитывается отдельно внутри общего: `PRODUCT_RELEASED` не снимает резерв заказа. Повторное завершение заказа с новым `event_id` отклоняется.

Порядок проверяется по timestamp товара в целом, а для заказа — также по timestamp заказа. Событие применяется только при строго более новом времени. Если хотя бы одна затронутая сущность имеет более новое или равное время, всё событие получает результат `STALE`. Равные timestamp разных событий тоже считаются устаревшими. Это правило соответствует примеру задания и намеренно отбрасывает запоздавшие дельты; оно не восстанавливает истинную историю операций.

## Примеры и запросы

Базовый цикл использует уникальные артикул и заказ, печатает их идентификаторы и ожидаемые остатки:

```cmd
docker compose exec wms python -m app.wms demo
```

После цикла: зона A — доступно 25, резерв 30; зона B — доступно 20, резерв 0. Всего доступно 45, резерв 30, заказ завершён.

```cmd
docker compose exec wms python -m app.wms send --type PRODUCT_RECEIVED --product SKU-001 --quantity 100
docker compose exec wms python -m app.wms send --type PRODUCT_RESERVED --product SKU-001 --quantity 30
docker compose exec wms python -m app.wms send --type PRODUCT_MOVED --product SKU-001 --from-zone ZONE-A --to-zone ZONE-B --quantity 20
docker compose exec wms python -m app.wms send --type PRODUCT_SHIPPED --product SKU-001 --quantity 10
```

```cmd
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
```

В `inventory_by_product` хранится агрегат; список зон — в `inventory_by_product_zone`. Результат запроса проверяется после соответствующего сообщения об обработке в логах consumer.

Полное событие передаётся файлом через HTTP, без экранирования JSON в CMD:

```cmd
curl.exe -X POST http://localhost:8082/events -H "Content-Type: application/json" --data-binary @examples/received.json
curl.exe -X POST http://localhost:8082/events -H "Content-Type: application/json" --data-binary @examples/received.json
```

Два запроса отправляют один `event_id`: результат для `SKU-EXAMPLE` — 100, не 200. Новое самостоятельное событие имеет новые `event_id` и более поздний `timestamp`.

## DLQ

Ошибки данных отправляются в `warehouse-events-dlq`. Запись содержит исходное событие, полный Avro payload в base64, ключ, заголовки, причину, код ошибки, время и исходные partition/offset. При повреждении Avro исходные байты сохраняются. Commit выполняется только после подтверждения публикации в DLQ. При сбое между публикацией и commit возможен дубль DLQ; ключ `topic:partition:offset` позволяет его распознать.

```cmd
docker compose exec wms python -m app.wms send --type PRODUCT_SHIPPED --product SKU-BAD --quantity -5
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic warehouse-events-dlq --from-beginning --timeout-ms 10000
docker compose exec wms python -m app.wms send --product SKU-AFTER-DLQ --quantity 10
```

Ошибка количества не останавливает цикл. Недоступность Kafka, Schema Registry или Cassandra обрабатывается повтором без commit, а не отправкой корректного события в DLQ.

## Schema Evolution

Обе версии имеют имя `warehouse.WarehouseEvent` и зарегистрированы в subject `warehouse-events-value`. V2 добавляет `supplier_id` типа `["null", "string"]` с `default: null`; стратегия — `BACKWARD`.

Producer указывает ID схемы в Confluent wire format. Consumer получает соответствующую writer schema из Registry и кэширует её. Для V1 явно устанавливается `supplier_id=None`, для V2 используется переданное значение. Поле записывается в обе таблицы остатков и обозначает поставщика последней принятой партии в зоне. Миграция `002_supplier.cql` добавляет колонки без удаления данных.

```cmd
docker compose exec wms python -m app.wms send --product SKU-V1 --quantity 10 --version 1
docker compose exec wms python -m app.wms send --product SKU-V2 --quantity 20 --version 2 --supplier SUP-001
curl.exe http://localhost:8081/subjects/warehouse-events-value/versions
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V1' AND zone_id='ZONE-A';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V2' AND zone_id='ZONE-A';"
```

Ожидаются версии `[1,2]`, `null` для V1 и `SUP-001` для V2. Старые события продолжают обрабатываться после новых.

Добавление следующей версии:

1. Создание совместимой Avro-схемы с defaults и миграции для новых колонок.
2. Проверка через `/compatibility/subjects/warehouse-events-value/versions/latest`.
3. Регистрация через `/subjects/warehouse-events-value/versions`.
4. Обновление `app/broker.py`, записи новых полей и тестов совместного потока. Текущий producer принимает только V1/V2; V3 требует изменения кода.

## Кластер и мониторинг

```cmd
docker exec cassandra-1 nodetool status
docker compose exec wms python -m app.wms send --product SKU-FAILOVER --quantity 200
docker stop cassandra-2
docker compose exec wms python -m app.wms send --type PRODUCT_SHIPPED --product SKU-FAILOVER --quantity 50
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT total_available FROM warehouse.inventory_by_product WHERE product_id='SKU-FAILOVER';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ONE; SELECT total_available FROM warehouse.inventory_by_product WHERE product_id='SKU-FAILOVER';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ALL; SELECT total_available FROM warehouse.inventory_by_product WHERE product_id='SKU-FAILOVER';"
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

После обработки отгрузки `QUORUM` возвращает 150. При одной отключённой ноде `ONE` доступен, но теоретически может читать устаревшую реплику; `ALL` завершается ошибкой. После восстановления ожидаются три ноды `UN`; присоединение занимает время. При длительном простое сверх окна hints требуется repair. Автоматический тест ожидает результаты обработки перед проверками.

На `/metrics` публикуются `consumer_lag{partition}`, `events_processed_total{event_type}`, `event_processing_duration_seconds`, `cassandra_write_errors_total`. Дополнительно `events_outcome_total` различает `APPLIED`, `DUPLICATE`, `STALE`, `DLQ`. Счётчики относятся к текущему процессу и сбрасываются после рестарта. Это эксплуатационные метрики: сбой между commit и обновлением счётчика может дать пропуск наблюдения.

Lag — разница между верхней границей Kafka offset и committed offset группы; последний указывает на следующее сообщение. При отсутствии commit используется начало партиции. Отдельный `lag-exporter` измеряет lag без вступления в consumer group и работает при остановке consumer. Grafana использует его ряд, чтобы не учитывать одинаковую метрику дважды.

```cmd
docker compose stop consumer
docker compose exec wms python -m app.wms burst --count 50
```

После 15 секунд превышения порога 20 событий срабатывает `WarehouseConsumerLag` на странице Prometheus `/alerts`. Дополнительные правила отслеживают недоступность consumer, ошибки Cassandra и невозможность измерить lag. Внешняя доставка уведомлений не настроена.

```cmd
docker compose start consumer
curl.exe http://localhost:8000/health
curl.exe http://localhost:8000/metrics
```

После восстановления lag снижается. `/health` возвращает 200 при готовом обработчике и доступности Kafka/Cassandra; при потере соединения или ошибке обработки — 503. Проверка Cassandra использует `QUORUM`, поэтому потеря одной ноды не делает исправный сервис неготовым.

## Проверки и ограничения

Модульные тесты не требуют внешних библиотек и сервисов:

```cmd
python -m unittest discover -s tests -p test_unit.py -v
```

Проверки поднятого стенда:

```cmd
docker compose run --rm --no-deps tests
```

Полный автоматический сценарий запускает стенд, проверяет операции, таблицы, дубли, порядок, DLQ, V1/V2 и метрики, затем перезапускает consumer, проверяет lag/алерт при остановке и отключает одну ноду Cassandra. В блоках `finally` остановленные сервисы запускаются обратно:

```cmd
python run_tests.py
```

Kafka использует один broker: демонстрируется отказоустойчивость Cassandra, а не Kafka. Данные находятся в named volumes. Журнал не имеет TTL, чтобы старые дубли не применялись повторно. Очистка отдельных таблиц при сохранённом журнале или Kafka нарушает согласованность восстановления.

## Соответствие заданию

| Пункт | Реализация |
|---|---|
| 1 | Consumer group, at-least-once, ручной commit, логи |
| 2 | Таблицы под запросы, осмысленные ключи, без JOIN |
| 3 | Восемь операций и постоянное состояние Cassandra |
| 4 | Проверка event_id, журнал, безопасный повтор плана |
| 5 | Единый LOGGED BATCH; ограничения изоляции описаны |
| 6 | Проверка timestamp, результат STALE |
| 7 | DLQ с исходными данными и метаданными |
| 8 | Три ноды, RF=3, QUORUM, сценарий отказа и сравнение ONE/QUORUM/ALL |
| 9 | Метрики, health, независимый lag-exporter, Grafana, алерты |
| 10 | Avro V1/V2, BACKWARD, Schema Registry, миграция supplier_id |

Технические основания: [Cassandra BATCH](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html), [управление offset](https://docs.confluent.io/kafka-clients/python/current/overview.html), [совместимость Avro-схем](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).
