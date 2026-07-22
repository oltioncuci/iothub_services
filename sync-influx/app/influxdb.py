import json
import logging

from influxdb_client import Point, WritePrecision
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync

from schemas import InfluxEnvelope, parse_measurement_time

logger = logging.getLogger("influx-service.db")
profile_mapping_logger = logging.getLogger("influx-service.profile_mapping")


class ProfileMapping:
    def __init__(self, path: str):
        self._path = path
        self._data: dict = {"device_profile_mapping": {}, "sensor_group_mapping": {}}
        self._load()

    def _load(self) -> None:
        try:
            with open(self._path) as f:
                self._data = json.load(f)
        except (OSError, json.JSONDecodeError) as ex:
            profile_mapping_logger.error(
                "profile_mapping_load_failed",
                extra={"path": self._path, "error": str(ex)},
            )
            return

        profile_mapping_logger.info(
            "profile_mapping_loaded",
            extra={
                "path": self._path,
                "device_profiles": len(self._data.get("device_profile_mapping", {})),
                "sensor_groups": len(self._data.get("sensor_group_mapping", {})),
            },
        )

    def device_profile_for(self, device_profile_name: str) -> str:
        return self._data.get("device_profile_mapping", {}).get(device_profile_name, "Other")

    def sensor_group_for(self, device_profile_name: str) -> str:
        return self._data.get("sensor_group_mapping", {}).get(device_profile_name, "other")


def build_point(envelope: InfluxEnvelope, numeric_fields: dict[str, float], mapping: ProfileMapping) -> tuple[Point, str]:
    device_profile = envelope.deviceInfo.deviceProfileName or ""
    measurement = mapping.device_profile_for(device_profile)
    sensor_group = mapping.sensor_group_for(device_profile)

    point = Point(measurement)

    if device_profile:
        point.tag("DeviceProfile", device_profile)
    point.tag("devEui", envelope.deviceInfo.devEui)
    point.tag("tenantName", envelope.deviceInfo.tenantName)
    if envelope.deviceInfo.deviceName:
        point.tag("deviceName", envelope.deviceInfo.deviceName)
    point.tag("sensorGroup", sensor_group)

    for field_name, field_value in numeric_fields.items():
        point.field(field_name, field_value)

    measurement_time = parse_measurement_time(envelope.time)
    point.time(measurement_time, WritePrecision.NS)

    return point, measurement


class InfluxDB:
    def __init__(self, url: str, token: str, org: str):
        self.url = url
        self.org = org
        self.client: InfluxDBClientAsync | None = None
        self.write_api = None
        self._token = token

    async def initialize(self) -> None:
        try:
            self.client = InfluxDBClientAsync(url=self.url, token=self._token, org=self.org)
            self.write_api = self.client.write_api()
            logger.info("influxdb_client_initialized")
        except Exception:
            if self.client:
                await self.client.close()
            logger.exception("influxdb_client_init_failed")
            raise

    async def health_check(self) -> bool:
        try:
            return await self.client.ping()
        except Exception:
            logger.exception("influxdb_health_check_failed")
            return False

    async def write(self, bucket_name: str, point: Point) -> None:
        await self.write_api.write(bucket=bucket_name, org=self.org, record=point)

    async def close(self) -> None:
        try:
            if self.client:
                await self.client.close()
            logger.info("influxdb_client_closed")
        except Exception:
            logger.exception("influxdb_client_close_failed")