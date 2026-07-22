import os
from dotenv import load_dotenv

load_dotenv()

def _require(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Required environment variable '{name}' is not set")

    return value

def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))

def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))

def _list(name: str, default: str = "") -> list[str]:
    raw = os.environ.get(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


class Settings:
    def __init__(self) -> None:
        # KAFKA
        self.kafka_bootstrap_servers = _require("KAFKA_BOOTSTRAP_SERVERS")
        self.kafka_topic_pattern = _require("KAFKA_TOPIC_PATTERN")
        self.kafka_group_id = os.environ.get("KAFKA_GROUP_ID", "sync_measurement_service")
        self.kafka_dlq_topic = os.environ.get("KAFKA_DLQ_TOPIC", "dlq")
        self.kafka_metadata_max_age_ms = _int("KAFKA_METADATA_MAX_AGE", 30_000)
        self.kafka_max_poll_records = _int("KAFKA_MAX_POLL_RECORDS", 200)

        self.kafka_security_protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        self.kafka_sasl_mechanism = os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256")
        self.kafka_username = _require("KAFKA_USERNAME")
        self.kafka_password = _require("KAFKA_PASSWORD")

        # PG
        self.pg_host = _require("PG_HOST")
        self.pg_port = _int("PG_PORT", 5432)
        self.pg_database = _require("PG_DATABASE")
        self.pg_user = _require("PG_USER")
        self.pg_password = _require("PG_PASSWORD")
        self.pg_pool_min_size = _int("PG_POOL_MIN_SIZE", 4)
        self.pg_pool_max_size = _int("PG_POOL_MAX_SIZE", 20)
        self.pg_conn_timeout_s = _float("PG_CONN_TIMEOUT_S", 10.0)

        self.ignored_deveuis = _list("IGNORED_DEVEUIS")
        self.sensor_cache_ttl_s = _float("SENSOR_CACHE_TTL_S", 300.0)

        # Observe
        self.log_level = os.environ.get("LOG_LEVEL", "INFO")
        self.metrics_port = _int("METRICS_PORT", 8000)
        self.health_port = _int("HEALTH_PORT", 8080)


def load_settings() -> Settings:
    return Settings()