import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from pydantic import ValidationError
from schemas.canonical_event import CanonicalEvent


@dataclass
class ValidationResult:
    is_valid: bool
    event: Optional[CanonicalEvent] = None
    reason_code: Optional[str] = None
    error_detail: Optional[str] = None


def validate_raw_message(raw_bytes: bytes) -> ValidationResult:
    """
    Validates incoming raw bytes against the CanonicalEvent schema.
    - Unknown fields are ignored (backward-compatible additions).
    - Missing required fields or bad JSON are flagged for the DLQ.
    """
    try:
        raw_dict: Dict[str, Any] = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return ValidationResult(
            is_valid=False,
            reason_code="INVALID_JSON",
            error_detail=str(exc),
        )

    try:
        # CanonicalEvent uses Pydantic BaseModel (unknown fields ignored by default)
        event = CanonicalEvent.model_validate(raw_dict)
        return ValidationResult(is_valid=True, event=event)
    except ValidationError as exc:
        errors = exc.errors()
        missing = [e for e in errors if e.get("type") == "missing"]
        reason = "MISSING_REQUIRED_FIELD" if missing else "SCHEMA_VALIDATION_FAILED"
        return ValidationResult(
            is_valid=False,
            reason_code=reason,
            error_detail=exc.json(),
        )