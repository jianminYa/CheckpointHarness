import hmac
import ipaddress
import json
import re
from pathlib import Path
from typing import Any

from fastapi import Depends, HTTPException, Request, status

from checkpoint_harness.config import WorkerSettings, get_worker_settings

TASK_ID_PATTERN = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
SECRET_PATTERNS = (
    re.compile(r"(?i)(--(?:api-?key|token|password|secret)(?:=|\s+))([^\s\"']+)"),
    re.compile(r"(?i)((?:password|secret|api_?key|token)=)([^\s&;]+)"),
    re.compile(r"(?i)(Bearer\s+)([^\s\"']+)"),
    re.compile(r"\b(?:sk|tp)-[A-Za-z0-9_-]{6,}\b"),
)


def validate_task_id(task_id: str) -> str:
    if not TASK_ID_PATTERN.fullmatch(task_id):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "invalid task id")
    return task_id


def validate_run_id(run_id: str) -> str:
    if not TASK_ID_PATTERN.fullmatch(run_id):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "invalid run id")
    return run_id


def validate_review_id(review_id: str) -> str:
    if not TASK_ID_PATTERN.fullmatch(review_id):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "invalid review id")
    return review_id


def redact_text(value: str) -> str:
    safe = value
    for pattern in SECRET_PATTERNS[:3]:
        safe = pattern.sub(lambda match: f"{match.group(1)}[REDACTED]", safe)
    safe = SECRET_PATTERNS[3].sub("[REDACTED]", safe)
    return safe


def redact_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return {str(key): redact_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [redact_value(item) for item in value]
    return value


def safe_json_dump(path: Path, value: dict[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(redact_value(value), ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)


async def require_worker_auth(
    request: Request,
    settings: WorkerSettings = Depends(get_worker_settings),
) -> None:
    peer = request.client.host if request.client else ""
    try:
        if not ipaddress.ip_address(peer).is_loopback:
            raise ValueError
    except ValueError as exc:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "loopback access required") from exc
    authorization = request.headers.get("authorization", "")
    expected = f"Bearer {settings.worker_shared_secret}"
    if not hmac.compare_digest(authorization, expected):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid worker credentials")
