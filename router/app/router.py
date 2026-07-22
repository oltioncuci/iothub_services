import asyncio
import logging
import ssl
import time

import observe as obs
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from dlq import DeadLetterProducer, build_dlq_envelope
from schemas import ChirpstackEnvelope, EnvelopeValidationError, destination_topic, validate_envelope

logger = logging.getLogger("router")

def _ssl_context_for(security_protocol: str) -> ssl.SSLContext | None:
    if security_protocol in ("SASL_SSL", "SSL"):
        return ssl.create_default_context()
    return None

class Router:
    def __init__(
        self,
        bootstrap_servers: list[str],
        source_topic: str,
        group_id: str,
        # security_protocol: str,
        # sasl_mechanism: str,
        # kafka_user_con: str,
        # kafka_pw_con: str,
        # kafka_user_pro: str,
        # kafka_pw_pro: str,
        dlq: DeadLetterProducer,
        tenant_topic_suffix: str,
        max_send_retries: int,
        retry_backoff_base_s: float 
    ):
        self._consumer = AIOKafkaConsumer(
            source_topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            # security_protocol=security_protocol,
            # ssl_context=_ssl_context_for(security_protocol),
            # sasl_mechanism=sasl_mechanism,
            # sasl_plain_username=kafka_user_con,
            # sasl_plain_password=kafka_pw_con,
        )

        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            # security_protocol=security_protocol,
            # ssl_context=_ssl_context_for(security_protocol),
            # sasl_mechanism=sasl_mechanism,
            # sasl_plain_username=kafka_user_pro,
            # sasl_plain_password=kafka_pw_pro,
            enable_idempotence=True,
        )
        self._dlq = dlq
        self._tenant_topic_suffix = tenant_topic_suffix
        self._max_send_retries = max_send_retries
        self._retry_backoff_base_s = retry_backoff_base_s
        self._running = False

    def is_running(self) -> bool:
        return self._running

    async def start(self) -> None:
        await self._consumer.start()
        await self._producer.start()
        self._running = True
        logger.info("router_started")

    async def stop(self) -> None:
        self._running = False
        await self._consumer.stop()
        await self._producer.stop()
        logger.info("router_stopped")

    async def run(self) -> None:
        async for message in self._consumer:
            await self._handle_message(message)
            await self._consumer.commit()

    async def _handle_message(self, message) -> None:
        start = time.monotonic()

        try:
            envelope = validate_envelope(message.value)
        except EnvelopeValidationError as ex:
            obs.envelope_invalid_total.inc()
            logger.error(
                "invalid_envelope",
                extra={"topic": message.topic, "partition": message.partition,
                       "offset": message.offset, "reason": str(ex)},
            )
            await self._send_to_dlq(message, failure_type="invalid_envelope", reason=str(ex))
            return

        dest_topic = destination_topic(envelope, self._tenant_topic_suffix)
        await self._send_with_retry(message, envelope, dest_topic)

        obs.processing_duration_seconds.observe(time.monotonic() - start)

    async def _send_with_retry(self, message, envelope: ChirpstackEnvelope, dest_topic: str) -> None:
        attempt = 0
        while True:
            try:
                await self._producer.send_and_wait(dest_topic, message.value)
            except Exception as ex:
                attempt += 1
                if attempt > self._max_send_retries:
                    logger.error(
                        "send_failed_after_retries",
                        extra={"destination_topic": dest_topic, "attempts": attempt, "reason": str(ex)},
                    )
                    await self._send_to_dlq(
                        message,
                        failure_type="downstream_dependency_error",
                        reason=f"send to {dest_topic} failed after {attempt} attempts: {ex}",
                    )
                    return
                obs.send_retries_total.inc()
                backoff = self._retry_backoff_base_s * (2 ** (attempt - 1))
                logger.warning(
                    "send_retry",
                    extra={"destination_topic": dest_topic, "attempt": attempt, "backoff_s": backoff},
                )
                await asyncio.sleep(backoff)
            else:
                obs.messages_routed_total.labels(destination_topic=dest_topic).inc()
                logger.info(
                    "routed",
                    extra={"dev_eui": envelope.deviceInfo.devEui, "destination_topic": dest_topic},
                )
                return
 
    async def _send_to_dlq(self, message, failure_type: str, reason: str) -> None:
        envelope = build_dlq_envelope(
            original_topic=message.topic,
            partition=message.partition,
            offset=message.offset,
            service_name="router",
            failure_type=failure_type,
            reason=reason,
            raw_value=message.value,
        )
        try:
            await self._dlq.send(envelope)
            obs.dlq_messages_total.labels(failure_type=failure_type).inc()
        except Exception:
            logger.exception("dlq_send_failed", extra={"original_topic": message.topic, "failure_type": failure_type})