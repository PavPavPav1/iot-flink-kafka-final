from dataclasses import dataclass
import os


@dataclass(frozen=True)
class GeneratorSettings:
    bootstrap_servers: str = "localhost:9092"
    topic: str = "iot.device.events"
    interval_seconds: float = 1.0

    @classmethod
    def from_env(cls) -> "GeneratorSettings":
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            topic=os.getenv("IOT_EVENTS_TOPIC", cls.topic),
            interval_seconds=float(os.getenv("IOT_GENERATOR_INTERVAL", cls.interval_seconds)),
        )


@dataclass(frozen=True)
class FlinkSettings:
    kafka_servers: str = "kafka:19092"
    source_topic: str = "iot.device.events"
    sink_topic: str = "iot.device.minute_metrics"
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "iot_registry"
    postgres_user: str = "iot_user"
    postgres_password: str = "iot_password"
    watermark_delay_seconds: int = 5
    parallelism: int = 1

    @classmethod
    def from_env(cls) -> "FlinkSettings":
        return cls(
            kafka_servers=os.getenv("KAFKA_INTERNAL_BOOTSTRAP_SERVERS", cls.kafka_servers),
            source_topic=os.getenv("IOT_EVENTS_TOPIC", cls.source_topic),
            sink_topic=os.getenv("IOT_METRICS_TOPIC", cls.sink_topic),
            postgres_host=os.getenv("POSTGRES_HOST", cls.postgres_host),
            postgres_port=int(os.getenv("POSTGRES_PORT", cls.postgres_port)),
            postgres_db=os.getenv("POSTGRES_DB", cls.postgres_db),
            postgres_user=os.getenv("POSTGRES_USER", cls.postgres_user),
            postgres_password=os.getenv("POSTGRES_PASSWORD", cls.postgres_password),
            watermark_delay_seconds=int(os.getenv("WATERMARK_DELAY_SECONDS", cls.watermark_delay_seconds)),
            parallelism=int(os.getenv("FLINK_PARALLELISM", cls.parallelism)),
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

