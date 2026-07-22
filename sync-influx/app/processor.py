import asyncio
import json
import logging
import ssl
import time
import time as time_module
from typing import Any

from aiokafka import AIOKafkaProducer

import observe as obs
from influxdb import InfluxDB, ProfileMapping, build_point
from schemas import (
    BusinessRuleError,
    ObjectShapeError,
    extract_numeric_fields,
    validate_envelope,
)

logger = logging.getLogger("influx-service.processor")
dlq_logger = logging.getLogger("influx-service.dlq")


def build_dlq_envelope(
    *,
    original_topic: str,
    partition: int,
    offset: int,
    service_name: str,
    failure_type: str,
    reason: str | list[dict[str, Any]],
    raw_value: bytes,
) -> dict[str, Any]:
    return {
        "source_service": service_name,
        "failure_type": failure_type,
        "reason": reason,
        "original_topic": original_topic,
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
        security_protocol: str,
        sasl_mechanism: str,
        sasl_plain_username: str | None,
        sasl_plain_password: str | None,
    ):
        self._topic = topic
        kwargs = dict(
            bootstrap_servers=bootstrap_servers,
            enable_idempotence=True,
            security_protocol=security_protocol,
            sasl_mechanism=sasl_mechanism,
            sasl_plain_username=sasl_plain_username,
            sasl_plain_password=sasl_plain_password,
        )

        if security_protocol in ("SASL_SSL", "SSL"):
            kwargs["ssl_context"] = ssl.create_default_context()
        self._producer = AIOKafkaProducer(**kwargs)

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def send(self, envelope: dict[str, Any]) -> None:
        await self._producer.send_and_wait(self._topic, json.dumps(envelope).encode("utf-8"))
        dlq_logger.info(
            "sent_to_dlq",
            extra={"failure_type": envelope["failure_type"], "original_topic": envelope["original_topic"]},
        )


def _describe_write_error(ex: Exception) -> str:
    status = getattr(ex, "status", None)
    reason = getattr(ex, "reason", None)
    body = getattr(ex, "body", None)
    if status is not None:
        return f"HTTP {status} {reason}: {body}"
    return f"{type(ex).__name__}: {ex}"


class Processor:
    def __init__(
        self,
        influx: InfluxDB,
        dlq: DeadLetterProducer,
        profile_mapping: ProfileMapping,
        max_write_retries: int,
        retry_backoff_base_s: float,
    ):
        self._influx = influx
        self._dlq = dlq
        self._profile_mapping = profile_mapping
        self._max_write_retries = max_write_retries
        self._retry_backoff_base_s = retry_backoff_base_s

    async def process_message(self, message) -> None:
        start = time.monotonic()

        try:
            envelope = validate_envelope(message.value)
        except ObjectShapeError as ex:
            obs.messages_skipped_total.labels(reason="invalid_envelope").inc()
            logger.error(
                "invalid_envelope",
                extra={"topic": message.topic, "partition": message.partition,
                       "offset": message.offset, "reason": str(ex)},
            )
            await self._send_to_dlq(message, failure_type="object_shape_invalid", reason=ex.errors)
            return

        try:
            numeric_fields, skipped = extract_numeric_fields(envelope.object)
        except BusinessRuleError as ex:
            obs.messages_skipped_total.labels(reason="no_numeric_fields").inc()
            logger.warning(
                "no_numeric_fields",
                extra={"dev_eui": envelope.deviceInfo.devEui, "reason": str(ex)},
            )
            await self._send_to_dlq(message, failure_type="business_rule_failed", reason=ex.errors)
            return

        if skipped:
            logger.info(
                "skipped_non_numeric_fields",
                extra={"dev_eui": envelope.deviceInfo.devEui, "skipped_keys": skipped},
            )

        bucket_name = envelope.deviceInfo.tenantName.strip().lower()
        point, measurement = build_point(envelope, numeric_fields, self._profile_mapping)

        await self._write_with_retry(message, envelope, bucket_name, point, measurement)

        obs.processing_duration_seconds.observe(time.monotonic() - start)

    async def _write_with_retry(self, message, envelope, bucket_name: str, point, measurement: str) -> None:
        attempt = 0
        while True:
            write_start = time.monotonic()
            try:
                await self._influx.write(bucket_name, point)
            except Exception as ex:
                attempt += 1
                error_detail = _describe_write_error(ex)
                if attempt > self._max_write_retries:
                    logger.error(
                        "write_failed_after_retries",
                        extra={"bucket": bucket_name, "attempts": attempt, "reason": error_detail},
                    )
                    await self._send_to_dlq(
                        message,
                        failure_type="downstream_dependency_error",
                        reason=f"write to bucket {bucket_name} failed after {attempt} attempts: {error_detail}",
                    )
                    return
                obs.write_retries_total.inc()
                backoff = self._retry_backoff_base_s * (2 ** (attempt - 1))
                logger.warning(
                    "write_retry",
                    extra={"bucket": bucket_name, "attempt": attempt, "backoff_s": backoff},
                )
                await asyncio.sleep(backoff)
            else:
                obs.write_duration_seconds.observe(time.monotonic() - write_start)
                obs.points_written_total.labels(measurement=measurement).inc()
                logger.info(
                    "point_written",
                    extra={"dev_eui": envelope.deviceInfo.devEui, "bucket": bucket_name},
                )
                return

    async def _send_to_dlq(self, message, failure_type: str, reason) -> None:
        envelope = build_dlq_envelope(
            original_topic=message.topic,
            partition=message.partition,
            offset=message.offset,
            service_name="influx-service",
            failure_type=failure_type,
            reason=reason,
            raw_value=message.value,
        )
        try:
            await self._dlq.send(envelope)
            obs.dlq_messages_total.labels(failure_type=failure_type).inc()
        except Exception:
            logger.exception(
                "dlq_send_failed",
                extra={"original_topic": message.topic, "failure_type": failure_type},
            )