from pydantic import BaseModel, Field, ValidationError

class EnvelopeValidationError(Exception):
    """Envelope is structurally invalid — permanent failure, don't retry, DLQ immediately"""

    def __init__(self, message: str, errors: list[dict] | None = None):
        super().__init__(message)
        self.errors = errors if errors is not None else [{"loc": "", "type": "invalid", "msg": message}]

def _format_pydantic_errors(ex: ValidationError) -> list[dict]:
    return [
        {
            "loc": ".".join(str(part) for part in err["loc"]),
            "type": err["type"],
            "msg": err["msg"],
        }
        for err in ex.errors()
    ]

class DeviceInfo(BaseModel):
    tenantName: str = Field(min_length=1)
    devEui: str = Field(min_length=1)
    tenantId: str | None = None
    applicationId: str | None = None
    deviceProfileName: str = Field(min_length=1)

class ChirpstackEnvelope(BaseModel):
    time: str = Field(min_length=1)
    deviceInfo: DeviceInfo
    object: dict

def validate_envelope(raw_bytes: bytes) -> ChirpstackEnvelope:
    try:
        return ChirpstackEnvelope.model_validate_json(raw_bytes)
    except ValidationError as ex:
        errors = _format_pydantic_errors(ex)
        summary = "; ".join(f"{e['loc']}: {e['msg']}" for e in errors)
        raise EnvelopeValidationError(summary, errors) from ex
    except ValueError as ex:
        raise EnvelopeValidationError(f"not_valid_JSON: {ex}") from ex

def destination_topic(envelope: ChirpstackEnvelope, suffix: str) -> str:
    return f"{envelope.deviceInfo.tenantName.strip().lower()}{suffix}"