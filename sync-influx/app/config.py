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


class Settings:
    def __init__(self) -> None:
        self.kafka_bootstrap_servers = _require("KAFKA_BOOTSTRAP_SERVERS").split(",")

        self.source_topic_pattern = _require("SOURCE_TOPIC_PATTERN")

        self.group_id = os.environ.get("KAFKA_GROUP_ID", "influx-service")

        self.kafka_username = os.environ.get("KAFKA_USERNAME") or None
        self.kafka_password = os.environ.get("KAFKA_PASSWORD") or None
        self.security_protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        self.sasl_mechanism = os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256")

        self.auto_offset_reset = os.environ.get("KAFKA_AUTO_OFFSET_RESET", "latest")

        self.dlq_topic = os.environ.get("DLQ_TOPIC", "raw-ingest-dlq")

        self.influx_url = _require("INFLUX_URL")
        self.influx_token = _require("INFLUX_TOKEN")
        self.influx_org = _require("INFLUX_ORG")

        self.max_write_retries = _int("MAX_WRITE_RETRIES", 3)
        self.retry_backoff_base_s = _float("RETRY_BACKOFF_BASE_S", 0.5)

        self.profile_mapping_path = os.environ.get("PROFILE_MAPPING_PATH")

        self.log_level = os.environ.get("LOG_LEVEL", "INFO")
        self.metrics_port = _int("METRICS_PORT", 8000)
        self.health_port = _int("HEALTH_PORT", 8080)


def load_settings() -> Settings:
    return Settings()