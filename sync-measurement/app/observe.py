import json
import logging
import sys
import time

from prometheus_client import Counter, Histogram, Gauge

# Logging

class JsonFormatter(logging.Formatter):
    _STANDARD_ATTRS = {
        "args", "msg", "levelname", "levelno", "pathname", "filename",
        "module", "exc_info", "exc_text", "stack_info", "lineno",
        "funcName", "created", "msecs", "relativeCreated", "thread",
        "threadName", "processName", "process", "name", "message",
    }

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage()
        }

        for key, value in record.__dict__.items():
            if key not in self._STANDARD_ATTRS:
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)

def configure_logging(level: str = "INFO") -> logging.Logger:
    root = logging.getLogger()
    root.setLevel(level.upper())

    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(JsonFormatter())

    root.handlers.clear()
    root.addHandler(handler)

    logging.getLogger("aiokafka").setLevel(logging.WARNING)

    return logging.getLogger("measurement-service")

# Metrics

messages_consumed_total = Counter(
    "measurement_messages_consumed_total",
    "Kafka messages received from the consumer.",
    ["topic"],
)
 
messages_processed_total = Counter(
    "measurement_messages_processed_total",
    "Messages fully processed, by outcome.",
    ["outcome"],
)
 
readings_inserted_total = Counter(
    "measurement_readings_inserted_total",
    "Individual sensor readings inserted into SensorMeasurement.",
)
 
readings_skipped_total = Counter(
    "measurement_readings_skipped_total",
    "Individual sensor readings skipped within a message.",
    ["reason"],
)
 
processing_duration_seconds = Histogram(
    "measurement_processing_duration_seconds",
    "Time to fully process one Kafka message end to end.",
)
 
db_operation_duration_seconds = Histogram(
    "measurement_db_operation_duration_seconds",
    "Time spent in DB calls.",
    ["operation"],
)
 
in_flight_messages = Gauge(
    "measurement_in_flight_messages",
    "Messages currently being processed (0 or 1 — processing is sequential).",
)
 
sensor_cache_size = Gauge(
    "measurement_sensor_cache_size",
    "Number of devEuis currently cached in the sensor lookup cache.",
)
 
dlq_messages_total = Counter(
    "measurement_dlq_messages_total",
    "Messages sent to the dead-letter topic.",
    ["reason"],
)