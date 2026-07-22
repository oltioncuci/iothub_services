import json
import logging
import ssl
import time
import uuid

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

import observe as obs
from db import DB
from processor import InvalidMessage, SensorLookupCache, process_message

logger = logging.getLogger("measurement-service.consumer")

def _ssl_context_for(security_protocol: str) -> ssl.SSLContext | None:
    if security_protocol in ("SASL_SSL", "SSL"):
        return ssl.create_default_context()
    return None

class DeadLetterProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        security_protocol: str,
        sasl_mechanism: str,
        sasl_plain_username: str,
        sasl_plain_password: str
    ):
        self._topic = topic
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            security_protocol=security_protocol,
            ssl_context=_ssl_context_for(security_protocol),
            sasl_mechanism=sasl_mechanism,
            sasl_plain_username=sasl_plain_username,
            sasl_plain_password=sasl_plain_password
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def send(self, original_topic: str, raw_value: bytes, reason: str) -> None:
        envelope = {
            "source_service": "sync-measurement",
            "original_topic": original_topic,
            "reason": reason,
            "failed_at": time.time(),
            "raw_value": raw_value.decode("utf-8", errors="replace")
        }

        try:
            await self._producer.send_and_wait(self._topic, json.dumps(envelope).encode("utf-8"))
            obs.dlq_messages_total.labels(reason=reason).inc()
        except Exception:
            logger.exception("dlq_send_failed", extra={"original_topic": original_topic, "reason": reason})


class MeasurementConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic_pattern: str,
        group_id: str,
        max_poll_records: int,
        metadata_max_age_ms: int,
        security_protocol: str,
        sasl_mechanism: str,
        sasl_plain_username: str,
        sasl_plain_password: str,
        db: DB,
        dlq: DeadLetterProducer,
        sensor_cache: SensorLookupCache,
        ignored_deveuis: list[str], 
    ):
        self._consumer = AIOKafkaConsumer(
            bootstrap_servers=bootstrap_servers,
            group_id=f"sync-measurement-1223",
            enable_auto_commit=False,
            max_poll_records=max_poll_records,
            metadata_max_age_ms=metadata_max_age_ms,
            auto_offset_reset="earliest",
            security_protocol=security_protocol,
            ssl_context=_ssl_context_for(security_protocol),
            sasl_mechanism=sasl_mechanism,
            sasl_plain_username=sasl_plain_username,
            sasl_plain_password=sasl_plain_password
        )

        self._topic_pattern = topic_pattern
        self._db = db
        self._dlq = dlq
        self._sensor_cache = sensor_cache
        self._ignored_deveuis = ignored_deveuis
        self._running = False

    def is_running(self) -> None:
        return self._running

    async def start(self) -> None:
        self._consumer.subscribe(pattern=self._topic_pattern)
        await self._consumer.start()
        self._running = True
        logger.info("consumer_started", extra={"topic_pattern": self._topic_pattern})

    async def stop(self) -> None:
        self._running = False
        await self._consumer.stop()
        logger.info("consumer_stopped")

    async def run(self) -> None:
        async for message in self._consumer:
            obs.messages_consumed_total.labels(topic=message.topic).inc()
            obs.in_flight_messages.inc()
            try:
                await self._handle_message(message)
            finally:
                obs.in_flight_messages.dec()

            await self._consumer.commit()

    async def _handle_message(self, message) -> None:
        try:
            outcome = await process_message(
                message.value,
                self._db,
                self._sensor_cache,
                self._ignored_deveuis,
            )
            obs.messages_processed_total.labels(outcome=outcome).inc()
        except InvalidMessage as ex:
            logger.error(
                "invalid_message",
                extra={"topic": message.topic, "partition": message.partition,
                       "offset": message.offset, "reason": str(ex)},
            )
            obs.messages_processed_total.labels(outcome="invalid").inc()
            await self._dlq.send(message.topic, message.value, reason=f"invalid: {ex}")