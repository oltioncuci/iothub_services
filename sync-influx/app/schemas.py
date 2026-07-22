import re

from dateutil import parser as date_parser
from pydantic import BaseModel, Field, ValidationError

_FRACTIONAL_SECONDS_RE = re.compile(r"(\.\d{7,})")


def normalize_timestamp(time_str: str) -> str:
    return _FRACTIONAL_SECONDS_RE.sub(lambda m: m.group(1)[:7], time_str)


class _StructuredError(Exception):
    default_type = "invalid"

    def __init__(self, message: str, errors: list[dict] | None = None):
        super().__init__(message)
        self.errors = errors if errors is not None else [{"loc": "", "type": self.default_type, "msg": message}]


class ObjectShapeError(_StructuredError):
    default_type = "invalid"


class BusinessRuleError(_StructuredError):
    default_type = "business_rule"


class DeviceInfo(BaseModel):
    tenantName: str = Field(min_length=1)
    devEui: str = Field(min_length=1)
    deviceProfileName: str | None = None
    deviceName: str | None = None


class InfluxEnvelope(BaseModel):
    time: str = Field(min_length=1)
    deviceInfo: DeviceInfo
    object: dict


def _format_pydantic_errors(ex: ValidationError) -> list[dict]:
    return [
        {"loc": ".".join(str(part) for part in err["loc"]), "type": err["type"], "msg": err["msg"]}
        for err in ex.errors()
    ]


def validate_envelope(raw_bytes: bytes) -> InfluxEnvelope:
    try:
        return InfluxEnvelope.model_validate_json(raw_bytes)
    except ValidationError as ex:
        errors = _format_pydantic_errors(ex)
        summary = "; ".join(f"{e['loc']}: {e['msg']}" for e in errors)
        raise ObjectShapeError(summary, errors) from ex
    except ValueError as ex:
        raise ObjectShapeError(f"not valid JSON: {ex}") from ex


def parse_measurement_time(time_str: str):
    return date_parser.isoparse(normalize_timestamp(time_str))


def extract_numeric_fields(obj: dict) -> tuple[dict[str, float], list[str]]:
    numeric_fields: dict[str, float] = {}
    skipped: list[str] = []

    for key, value in obj.items():
        try:
            numeric_fields[key] = float(value)
        except (TypeError, ValueError):
            skipped.append(key)

    if not numeric_fields:
        raise BusinessRuleError(
            "object has no numeric fields to write",
            errors=[{"loc": "object", "type": "no_numeric_fields", "msg": f"skipped keys: {skipped}"}],
        )

    return numeric_fields, skipped