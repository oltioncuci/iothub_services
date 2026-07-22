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
        self.source_topic = _require("SOURCE_TOPIC")
        self.group_id = os.environ.get("KAFKA_GROUP_ID", "kafkaRouter")
 
        # self.kafka_user_con = _require("KAFKA_USER_CON")
        # self.kafka_pw_con = _require("KAFKA_PW_CON")
        # self.kafka_user_pro = _require("KAFKA_USER_PRO")
        # self.kafka_pw_pro = _require("KAFKA_PW_PRO")
 
        # self.security_protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        # self.sasl_mechanism = os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256")
 
        self.raw_ingest_dlq_topic = os.environ.get("RAW_INGEST_DLQ_TOPIC", "raw-ingest-dlq")
        self.service_name = os.environ.get("SERVICE_NAME", "router")
 
        self.tenant_topic_suffix = os.environ.get("TENANT_TOPIC_SUFFIX", "-topic")
 
        self.max_send_retries = _int("MAX_SEND_RETRIES", 3)
        self.retry_backoff_base_s = _float("RETRY_BACKOFF_BASE_S", 0.5)
 
        self.log_level = os.environ.get("LOG_LEVEL", "INFO")
        self.metrics_port = _int("METRICS_PORT", 8000)
        self.health_port = _int("HEALTH_PORT", 8080)
 
 
def load_settings() -> Settings:
    return Settings()