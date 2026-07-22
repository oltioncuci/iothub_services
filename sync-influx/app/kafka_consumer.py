import logging
import ssl

from aiokafka import AIOKafkaConsumer

import observe as obs
from processor import Processor

logger = logging.getLogger("influx-service.consumer")


def _ssl_context_for(security_protocol: str) -> ssl.SSLContext | None:
    if security_protocol in ("SASL_SSL", "SSL"):
        return ssl.create_default_context()
    return None


class KafkaConsumer:
    def __init__(
        self,
        bootstrap_servers: list[str],
        topic_pattern: str,
        group_id: str,
        auto_offset_reset: str,
        security_protocol: str,
        sasl_mechanism: str,
        username: str | None,
        password: str | None,
        processor: Processor,
    ):
        kwargs = dict(
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=False,
        )
        if username and password:
            kwargs.update(
                security_protocol=security_protocol,
                ssl_context=_ssl_context_for(security_protocol),
                sasl_mechanism=sasl_mechanism,
                sasl_plain_username=username,
                sasl_plain_password=password,
            )
        else:
            kwargs["security_protocol"] = "PLAINTEXT"

        self._consumer = AIOKafkaConsumer(**kwargs)
        self._topic_pattern = topic_pattern
        self._processor = processor
        self._running = False

    def is_running(self) -> bool:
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
            obs.messages_consumed_total.inc()
            if message.value is None:
                await self._consumer.commit()
                continue
            await self._processor.process_message(message)
            await self._consumer.commit()