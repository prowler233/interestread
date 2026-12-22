"""在消息及归档边界清理凭据，保留事实正文和非敏感用量字段。"""
import re

SECRET_FIELD = re.compile(r"^(?:api_?key|access_token|refresh_token|authorization|cookie|set-cookie|password|passwd|secret|credential|credentials)$", re.I)
BEARER = re.compile(r"\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+", re.I)


def redact_context(value, secrets=()):
    if isinstance(value, str):
        for secret in secrets:
            if secret:
                value = value.replace(secret, "[REDACTED]")
        return BEARER.sub(r"\1 [REDACTED]", value)
    if isinstance(value, dict):
        return {key: "[REDACTED]" if SECRET_FIELD.fullmatch(str(key)) else redact_context(item, secrets)
                for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_context(item, secrets) for item in value]
    return value
