import json
import logging
import time as time_module
from typing import Any

from aiokafka import AIOKafkaProducer

logger = logging.getLogger("router.dlq")

def build_dlq_envelope(
    *,
    original_topic: str,
    partition: int,
    offset: int,
    service_name: str,
    failure_type: str,
    reason: str,
    raw_value: bytes
) -> dict[str, Any]:
    return {
        "source_service": service_name,
        "failure_type": failure_type,
        "reason": reason,
        "original_topic": original_topic, # delete later
        "original_partition": partition,
        "original_offset": offset,
        "failed_at": time_module.time(),
        "raw_value": raw_value.decode("utf-8", errors="replace"),
    }


class DeadLetterProducer:
    def __init__(
        self,
        bootstrap_servers: list[str],
        topic: str,
        # security_protocol: str,
        # sasl_mechanism: str,
        # sasl_plain_username: str,
        # sasl_plain_password: str,
    ):
        self._topic = topic
        kwargs  = dict(
            bootstrap_servers=bootstrap_servers,
            # security_protocol=security_protocol,
            # sasl_mechanism=sasl_mechanism,
            # sasl_plain_username=sasl_plain_username,
            # sasl_plain_password=sasl_plain_password,
            enable_idempotence=True,
        )

        # if security_protocol in ("SASL_SSL", "SSL"):
        #     import ssl
        #     kwargs["ssl_context"] = ssl.create_default_context()
        self._producer = AIOKafkaProducer(**kwargs)

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()
        

    async def send(self, envelope: dict[str, Any]) -> None:
        await self._producer.send_and_wait(self._topic, json.dumps(envelope).encode("utf-8"))
        logger.info(
            "sent_to_dlq",
            extra={"failure_type": envelope["failure_type"], "original_topic": envelope["original_topic"]},
        )