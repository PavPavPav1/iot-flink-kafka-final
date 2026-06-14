import logging

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import DataTypes, EnvironmentSettings, Schema, StreamTableEnvironment

from src.settings import FlinkSettings


LOGGER = logging.getLogger(__name__)


def create_kafka_source_sql(settings: FlinkSettings) -> str:
    return f"""
    CREATE TABLE kafka_iot_events (
        device_type_id INT,
        event_time TIMESTAMP_LTZ(3),
        temperature DOUBLE,
        humidity DOUBLE,
        proc_time AS PROCTIME(),
        WATERMARK FOR event_time AS event_time - INTERVAL '{settings.watermark_delay_seconds}' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{settings.source_topic}',
        'properties.bootstrap.servers' = '{settings.kafka_servers}',
        'properties.group.id' = 'iot-final-flink',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true',
        'json.timestamp-format.standard' = 'ISO-8601'
    )
    """


def create_postgres_lookup_sql(settings: FlinkSettings) -> str:
    return f"""
    CREATE TABLE pg_device_type (
        id INT,
        type_code STRING,
        type_name STRING,
        PRIMARY KEY (id) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{settings.jdbc_url}',
        'table-name' = 'device_type',
        'username' = '{settings.postgres_user}',
        'password' = '{settings.postgres_password}',
        'lookup.cache.max-rows' = '100',
        'lookup.cache.ttl' = '10 min'
    )
    """


def create_kafka_sink_sql(settings: FlinkSettings) -> str:
    return f"""
    CREATE TABLE kafka_minute_metrics (
        window_minute TIMESTAMP_LTZ(3),
        device_type STRING,
        avg_temperature DOUBLE,
        median_humidity DOUBLE
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{settings.sink_topic}',
        'properties.bootstrap.servers' = '{settings.kafka_servers}',
        'format' = 'json',
        'json.timestamp-format.standard' = 'ISO-8601'
    )
    """


def run_job(settings: FlinkSettings) -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(settings.parallelism)
    env.enable_checkpointing(30_000)

    table_env = StreamTableEnvironment.create(
        env,
        EnvironmentSettings.new_instance().in_streaming_mode().build(),
    )
    table_env.get_config().set("table.local-time-zone", "UTC")

    table_env.execute_sql(create_kafka_source_sql(settings))
    table_env.execute_sql(create_postgres_lookup_sql(settings))
    table_env.execute_sql(create_kafka_sink_sql(settings))

    enriched = table_env.sql_query(
        """
        SELECT
            e.device_type_id,
            d.type_name,
            e.event_time,
            e.temperature,
            e.humidity
        FROM kafka_iot_events AS e
        JOIN pg_device_type FOR SYSTEM_TIME AS OF e.proc_time AS d
          ON e.device_type_id = d.id
        WHERE e.temperature BETWEEN -100.0 AND 100.0
          AND e.humidity BETWEEN 0.0 AND 100.0
        """
    )

    # Required by the task: Table API -> DataStream API -> Table API.
    stream = table_env.to_data_stream(enriched)
    clean_schema = (
        Schema.new_builder()
        .column("device_type_id", DataTypes.INT())
        .column("type_name", DataTypes.STRING())
        .column("event_time", DataTypes.TIMESTAMP_LTZ(3))
        .column("temperature", DataTypes.DOUBLE())
        .column("humidity", DataTypes.DOUBLE())
        .watermark(
            "event_time",
            f"event_time - INTERVAL '{settings.watermark_delay_seconds}' SECOND",
        )
        .build()
    )
    clean_table = table_env.from_data_stream(stream, clean_schema)
    table_env.create_temporary_view("clean_iot_events", clean_table)

    table_env.execute_sql(
        """
        INSERT INTO kafka_minute_metrics
        WITH aggregated AS (
            SELECT
                window_start,
                type_name,
                AVG(temperature) AS avg_temperature,
                ARRAY_SORT(ARRAY_AGG(humidity)) AS humidity_values
            FROM TABLE(
                TUMBLE(TABLE clean_iot_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
            )
            GROUP BY window_start, type_name
        )
        SELECT
            window_start,
            type_name,
            ROUND(avg_temperature, 2),
            ROUND(
                CASE
                    WHEN MOD(CARDINALITY(humidity_values), 2) = 1 THEN
                        humidity_values[CAST((CARDINALITY(humidity_values) + 1) / 2 AS INT)]
                    ELSE
                        (
                            humidity_values[CAST(CARDINALITY(humidity_values) / 2 AS INT)]
                            + humidity_values[CAST(CARDINALITY(humidity_values) / 2 + 1 AS INT)]
                        ) / 2
                END,
                2
            )
        FROM aggregated
        """
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_job(FlinkSettings.from_env())


if __name__ == "__main__":
    main()
