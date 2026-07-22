import json
import logging
import time
import re

from dateutil import parser as date_parser

import observe as obs
from db import DB

logger = logging.getLogger("measurement-service.processor")

_FRACTIONAL_SECONDS_RE = re.compile(r"(\.\d{7,})")

def _normalize_timestamp(time_str: str) -> str:
    return _FRACTIONAL_SECONDS_RE.sub(lambda m: m.group(1)[:7], time_str)

class InvalidMessage(Exception):
    """Payload is structurally invalid — not a transient failure, don't retry."""

class SensorLookupCache:
    def __init__(self, ttl_seconds: float):
        self._ttl = ttl_seconds
        self._store: dict[str, tuple[dict, float]] = {}

    def get(self, deveui: str) -> dict | None:
        entry = self._store.get(deveui)
        if entry is None:
            return None
        lookup, expires_at = entry
        if time.monotonic() >= expires_at:
            self._store.pop(deveui, None)
            return None
        
        return lookup


    def set(self, deveui: str, lookup: dict) -> None:
        self._store[deveui] = (lookup, time.monotonic() + self._ttl)

    def invalidate(self, dev_eui: str) -> None:
        self._store.pop(dev_eui, None)
 
    def size(self) -> int:
        return len(self._store)

def normalize_key(key) -> str:
    return str(key or "").strip().lower().replace(" ", "_")

def clean_value(payload_key, raw_value):
    normalized_key = normalize_key(payload_key)

    if normalized_key == "alarm":
        return 0 if str(raw_value).upper() == "FALSE" else 1

    if normalized_key == "battery":
        return str(raw_value).replace("%", "")

    return raw_value

def build_sensor_lookup(sensor_rows: list[tuple]) -> dict:
    lookup = {}
    for name, code, sensor_id in sensor_rows:
        if name:
            lookup[normalize_key(name)] = sensor_id
        if code:
            lookup[normalize_key(code)] = sensor_id
    return lookup

def parse_message(raw_bytes: bytes) -> dict:
    try:
        values = json.loads(raw_bytes)
    except json.JSONDecodeError as ex:
        raise InvalidMessage(f"not valid JSON: {ex}") from ex

    if not isinstance(values, dict):
        raise InvalidMessage("payload is not a JSON object")

    missing = [k for k in ("time", "deviceInfo", "object") if k not in values]
    if missing:
        raise InvalidMessage(f"missing required keys: {missing}")

    if not isinstance(values["object"], dict):
        raise InvalidMessage("'object' is not a JSON Object")

    deveui = values["deviceInfo"].get("devEui")
    if not deveui:
        raise InvalidMessage("deviceInfo.devEui missing")

    try:
        date_parser.isoparse(_normalize_timestamp(values["time"]))
    except (ValueError, TypeError) as ex:
        raise InvalidMessage(f"invalid time field: {ex}") from ex

    return values

# async def process_message(
#     raw_bytes: bytes,
#     db: DB,
#     sensor_cache: SensorLookupCache,
#     ignored_deveuis: set[str]
# ) -> str:
#     start = time.monotonic()
#     values = parse_message(raw_bytes)

#     deveui = values["deviceInfo"]["devEui"]
#     measurement_time = date_parser.isoparse(_normalize_timestamp(values["time"]))
#     payload_object = values["object"]

#     log_extra = {"dev_eui": deveui}

#     if deveui in ignored_deveuis:
#         logger.info("ignored_device", extra=log_extra)
#         return "ignored_device"

#     lookup = sensor_cache.get(deveui)
#     if lookup is None:
#         db_start = time.monotonic()
#         sensor_rows = await db.get_sensors(deveui)
#         obs.db_operation_duration_seconds.labels(operation="get_sensors").observe(
#             time.monotonic() - db_start
#         )
#         if not sensor_rows:
#             logger.warning("no_sensors_for_device", extra=log_extra)
#             return "no_sensors"
#         lookup = build_sensor_lookup(sensor_rows)
#         sensor_cache.set(deveui, lookup)
#         obs.sensor_cache_size.set(sensor_cache.size())

#     rows = []
#     for payload_key, raw_value in payload_object.items():
#         sensor_id = lookup.get(normalize_key(payload_key))
 
#         if sensor_id is None:
#             obs.readings_skipped_total.labels(reason="no_sensor_match").inc()
#             logger.warning(
#                 "no_sensor_match",
#                 extra={**log_extra, "payload_key": payload_key},
#             )
#             continue
 
#         if raw_value is None:
#             obs.readings_skipped_total.labels(reason="null_value").inc()
#             continue
 
#         rows.append((sensor_id, clean_value(payload_key, raw_value), measurement_time))
 
#     if not rows:
#         logger.warning("no_matching_readings", extra=log_extra)
#         return "no_matching_readings"
 
#     db_start = time.monotonic()
#     inserted_count, total_count = await db.insert_measurements(rows)
#     obs.db_operation_duration_seconds.labels(operation="insert_measurements").observe(
#         time.monotonic() - db_start
#     )
 
#     if total_count == 0:
#         outcome = "not_inserted"
#     elif inserted_count < total_count:
#         outcome = "partial"
#         obs.readings_inserted_total.inc(inserted_count)
#     else:
#         outcome = "inserted"
#         obs.readings_inserted_total.inc(total_count)
 
#     logger.info(
#         "message_processed",
#         extra={**log_extra, "outcome": outcome, "total": total_count},
#     )
#     obs.processing_duration_seconds.observe(time.monotonic() - start)
#     return outcome
async def process_message(
    raw_bytes: bytes,
    db: DB,
    sensor_cache: SensorLookupCache,
    ignored_deveuis: set[str]
) -> str:
    start = time.monotonic()
    values = parse_message(raw_bytes)

    deveui = values["deviceInfo"]["devEui"]
    measurement_time = date_parser.isoparse(_normalize_timestamp(values["time"]))
    payload_object = values["object"]

    log_extra = {"dev_eui": deveui}

    if deveui in ignored_deveuis:
        logger.info("ignored_device", extra=log_extra)
        return "ignored_device"

    lookup = sensor_cache.get(deveui)
    if lookup is None:
        db_start = time.monotonic()
        sensor_rows = await db.get_sensors(deveui)
        obs.db_operation_duration_seconds.labels(operation="get_sensors").observe(
            time.monotonic() - db_start
        )
        if not sensor_rows:
            logger.warning("no_sensors_for_device", extra=log_extra)
            return "no_sensors"
        lookup = build_sensor_lookup(sensor_rows)
        sensor_cache.set(deveui, lookup)
        obs.sensor_cache_size.set(sensor_cache.size())

    rows = []
    unmatched_keys = []

    for payload_key, raw_value in payload_object.items():
        sensor_id = lookup.get(normalize_key(payload_key))

        if sensor_id is None:
            obs.readings_skipped_total.labels(reason="no_sensor_match").inc()
            unmatched_keys.append(payload_key)
            continue

        if raw_value is None:
            obs.readings_skipped_total.labels(reason="null_value").inc()
            continue

        rows.append((sensor_id, clean_value(payload_key, raw_value), measurement_time))

    if unmatched_keys:
        logger.warning(
            "no_sensor_match",
            extra={**log_extra, "unmatched_keys": unmatched_keys, "unmatched_count": len(unmatched_keys)},
        )

    if not rows:
        logger.warning("no_matching_readings", extra=log_extra)
        return "no_matching_readings"

    db_start = time.monotonic()
    inserted_count, total_count = await db.insert_measurements(rows)
    obs.db_operation_duration_seconds.labels(operation="insert_measurements").observe(
        time.monotonic() - db_start
    )

    if total_count == 0:
        outcome = "not_inserted"
    elif inserted_count < total_count:
        outcome = "partial"
        obs.readings_inserted_total.inc(inserted_count)
    else:
        outcome = "inserted"
        obs.readings_inserted_total.inc(total_count)

    logger.info(
        "message_processed",
        extra={**log_extra, "outcome": outcome, "total": total_count},
    )
    obs.processing_duration_seconds.observe(time.monotonic() - start)
    return outcome