import json
import logging
import sys
import time

from prometheus_client import Counter, Histogram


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
            "message": record.getMessage(),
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
    return logging.getLogger("influx-service")


messages_consumed_total = Counter(
    "influx_messages_consumed_total",
    "Kafka messages received from the consumer.",
)

points_written_total = Counter(
    "influx_points_written_total",
    "Points successfully written to InfluxDB.",
    ["measurement"],
)

messages_skipped_total = Counter(
    "influx_messages_skipped_total",
    "Messages skipped or rejected, by reason.",
    ["reason"],  # no_numeric_fields | invalid_envelope
)

write_retries_total = Counter(
    "influx_write_retries_total",
    "Retry attempts made against a transient InfluxDB write failure.",
)

dlq_messages_total = Counter(
    "influx_dlq_messages_total",
    "Messages sent to the DLQ.",
    ["failure_type"],
)

processing_duration_seconds = Histogram(
    "influx_processing_duration_seconds",
    "Time to fully process one Kafka message end to end.",
)

write_duration_seconds = Histogram(
    "influx_write_duration_seconds",
    "Time spent in the InfluxDB write call.",
)