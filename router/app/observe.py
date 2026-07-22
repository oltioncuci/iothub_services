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
    return logging.getLogger("router")


messages_routed_total = Counter(
    "router_messages_routed_total",
    "Messages successfully routed to a tenant topic.",
    ["destination_topic"],
)

envelope_invalid_total = Counter(
    "router_envelope_invalid_total",
    "Messages rejected for a structurally invalid envelope.",
)

send_retries_total = Counter(
    "router_send_retries_total",
    "Retry attempts made against a transient send failure.",
)

dlq_messages_total = Counter(
    "router_dlq_messages_total",
    "Messages sent to raw-ingest-dlq.",
    ["failure_type"],
)

processing_duration_seconds = Histogram(
    "router_processing_duration_seconds",
    "Time to fully route one message (validate + send).",
)