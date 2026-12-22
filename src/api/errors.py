"""统一错误响应；保留 detail 兼容旧客户端，公开信息不依赖 Trace 服务。"""
import re
from time import perf_counter
from uuid import UUID, uuid4
from fastapi.responses import JSONResponse
from src.contracts.errors import ErrorCode, error_info
from src.telemetry.tracing import redact, trace_id

HTTP_CODES = {400: ErrorCode.INVALID_INPUT, 401: ErrorCode.AUTH_REQUIRED, 403: ErrorCode.ACCESS_DENIED,
              404: ErrorCode.NOT_FOUND, 405: ErrorCode.INVALID_INPUT, 409: ErrorCode.CONFLICT,
              413: ErrorCode.INVALID_INPUT, 422: ErrorCode.INVALID_INPUT, 425: ErrorCode.CONFLICT,
              429: ErrorCode.RATE_LIMIT, 502: ErrorCode.SOURCE_UNAVAILABLE, 503: ErrorCode.UNKNOWN,
              504: ErrorCode.TIMEOUT}


def error_run_id(request):
    if not hasattr(request.state, "error_run_id"):
        try:
            request.state.error_run_id = UUID(str(request.path_params.get("run_id")))
        except (ValueError, TypeError):
            request.state.error_run_id = UUID(request.state.request_id) if getattr(request.state, "request_id", None) else uuid4()
    return request.state.error_run_id


def error_response(request, code, status, *, detail=None, headers=None):
    info = error_info(code)
    # 路由提供的中文业务提示可以保留；英文堆栈、SQL 或裸标识不直接当作解释。
    if isinstance(detail, str) and len(detail) <= 500 and re.search(r"[\u4e00-\u9fff]", detail) and not any(
            term in detail.lower() for term in ("traceback", "select ", "insert ", "update ", "delete from ")):
        info = info.model_copy(update={"message": redact(detail)})
    tid = trace_id(error_run_id(request))
    request_id = getattr(request.state, "request_id", error_run_id(request).hex)
    elapsed = (perf_counter() - getattr(request.state, "started_at", perf_counter())) * 1000
    payload = {"detail": detail if isinstance(detail, list) else info.message, "request_id": request_id,
               "error": info.model_dump(mode="json"), "trace_id": tid}
    return JSONResponse(payload, status_code=status, headers={**(headers or {}),
        "X-Error-Code": str(info.code), "X-Trace-ID": tid, "X-Request-ID": request_id,
        "Server-Timing": f"app;dur={max(0, elapsed):.3f}", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store"})


VALIDATION_MESSAGES = {"missing": "必填项未填写", "string_too_short": "输入内容过短", "string_too_long": "输入内容过长",
    "string_pattern_mismatch": "格式不符合要求", "literal_error": "请选择允许的选项", "enum": "请选择允许的选项",
    "greater_than_equal": "数值小于允许范围", "less_than_equal": "数值大于允许范围", "int_parsing": "请输入整数",
    "json_invalid": "请求内容不是有效的 JSON", "extra_forbidden": "不支持这个字段", "value_error": "字段内容无效"}


def validation_details(exc):
    return [{"loc": [part if isinstance(part, int) or re.fullmatch(r"[A-Za-z0-9_\-]{1,64}", str(part)) else "字段"
                      for part in error["loc"]],
             "msg": VALIDATION_MESSAGES.get(error["type"], "字段类型或内容不符合要求"), "type": error["type"]}
            for error in exc.errors()[:20]]
