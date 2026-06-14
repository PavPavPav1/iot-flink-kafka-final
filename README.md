# Финальный проект: потоковая обработка IoT-событий

Проект реализует учебный pipeline со слайда: Python-генератор публикует IoT
измерения в Kafka, Apache Flink читает поток в event time, обогащает события
справочником типов устройств из PostgreSQL, считает минутные агрегаты и пишет
результат обратно в Kafka.

```text
IoT generator -> Kafka topic -> Flink Table source
                               + PostgreSQL lookup table
                               + Table API -> DataStream -> Table API
                               + tumbling event-time window 1 minute
                               -> Kafka metrics topic
```

## Что реализовано

- генератор сообщений раз в секунду;
- Kafka topic с событиями устройств;
- PostgreSQL DDL/DML для справочника типов устройств;
- Flink Kafka source на SQL/Table API;
- Flink JDBC lookup source для PostgreSQL;
- переход между Table API и DataStream API;
- расчёт `AVG(temperature)` и точной медианы `humidity` по каждой минуте;
- Kafka sink с JSON-результатами;
- unit-тесты для генератора и расчёта метрик.

## Формат событий

Входной топик `iot.device.events`:

```json
{
  "device_type_id": 2,
  "event_time": "2026-06-14T10:15:21.124Z",
  "temperature": 26.4,
  "humidity": 71.2
}
```

Выходной топик `iot.device.minute_metrics`:

```json
{
  "window_minute": "2026-06-14T10:15:00.000Z",
  "device_type": "Датчик теплицы",
  "avg_temperature": 25.83,
  "median_humidity": 70.6
}
```

## Быстрый запуск

```bash
cp .env.example .env
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d --build
./scripts/create_topics.sh
./scripts/submit_flink_job.sh
./scripts/run_generator.sh
```

В отдельном терминале можно смотреть результаты:

```bash
./scripts/consume_metrics.sh
```

Первый агрегат появится после завершения минутного окна и продвижения
watermark, обычно через 60-70 секунд.

## Проверка

```bash
source .venv/bin/activate
pytest -q
```

Проверить PostgreSQL:

```bash
docker exec final-iot-postgres psql -U iot_user -d iot_registry \
  -c "SELECT * FROM device_type ORDER BY id;"
```

Проверить Flink:

```bash
docker exec final-iot-flink-jobmanager flink list
open http://localhost:8081
```

## Как устроен Flink job

`src/flink_job.py` создаёт три таблицы:

- `kafka_iot_events` читает JSON из Kafka и назначает watermark
  `event_time - 5 seconds`;
- `pg_device_type` работает как JDBC lookup-таблица;
- `kafka_minute_metrics` публикует JSON-агрегаты.

После lookup join поток дополнительно переводится из Table API в DataStream API
и обратно. Это сделано явно, потому что такое требование есть в задании. Далее
SQL-запрос строит tumbling window на одну минуту и считает среднюю температуру и
медиану влажности.

Медиана считается точным способом через сортировку массива значений внутри
окна. Для учебного проекта это нормально и прозрачно; в production-потоке с
большими окнами лучше использовать приближённые percentile-функции или
специализированный aggregate function.

