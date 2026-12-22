"""稳定、可公开的错误分类；不将原始异常、凭据或堆栈用作用户提示。"""
from enum import StrEnum
from pydantic import BaseModel, ConfigDict


class ErrorCode(StrEnum):
    UNKNOWN = "UNKNOWN_ERROR"
    INVALID_INPUT = "INVALID_INPUT"
    AUTH_REQUIRED = "AUTH_REQUIRED"
    ACCESS_DENIED = "ACCESS_DENIED"
    NOT_FOUND = "NOT_FOUND"
    CONFLICT = "STATE_CONFLICT"
    RATE_LIMIT = "RATE_LIMITED"
    DATABASE = "DATABASE_UNAVAILABLE"
    STORAGE = "CONTEXT_STORAGE_UNAVAILABLE"
    CORRUPT_STATE = "CONTEXT_STATE_CORRUPT"
    CONTEXT_CAPACITY = "CONTEXT_STORAGE_FULL"
    CONTEXT_OVERFLOW = "MODEL_CONTEXT_TOO_LONG"
    TIMEOUT = "OPERATION_TIMEOUT"
    MODEL_AUTH = "MODEL_AUTH_FAILED"
    MODEL_PAYMENT = "MODEL_BALANCE_INSUFFICIENT"
    MODEL_OUTPUT = "MODEL_OUTPUT_INVALID"
    MODEL_UNAVAILABLE = "MODEL_UNAVAILABLE"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    SOURCE_GONE = "SOURCE_GONE"
    SOURCE_ACCESS = "SOURCE_ACCESS_DENIED"
    SOURCE_FORMAT = "SOURCE_FORMAT_INVALID"
    SOURCE_NETWORK = "SOURCE_NETWORK_ERROR"
    SOURCE_RATE_LIMIT = "SOURCE_RATE_LIMITED"
    PLATFORM_LOGIN = "PLATFORM_LOGIN_REQUIRED"
    DEVICE_OFFLINE = "DEVICE_OFFLINE"
    COMMAND_UNAVAILABLE = "DEVICE_COMMAND_UNAVAILABLE"
    CREDENTIALS = "SERVICE_CREDENTIALS_UNAVAILABLE"
    TOKEN_LIMIT = "ANSWER_TOKEN_BUDGET_REACHED"
    COST_LIMIT = "COST_BUDGET_REACHED"
    LOOP_LIMIT = "AGENT_LOOP_LIMIT_REACHED"
    EXPIRED = "CONVERSATION_EXPIRED"
    INTERRUPTED = "WORKER_INTERRUPTED"
    CANCELLED = "TASK_CANCELLED"
    EVIDENCE = "INSUFFICIENT_EVIDENCE"
    POLICY = "EXECUTION_POLICY_BLOCKED"
    PROCESSING = "PROCESSING_FAILED"


class ErrorInfo(BaseModel):
    model_config = ConfigDict(frozen=True)
    code: ErrorCode
    category: str
    title: str
    message: str
    suggestion: str
    retryable: bool = False


# 分类、标题、可读原因、操作建议、是否可以在条件恢复后重试。
CATALOG = {
    ErrorCode.UNKNOWN: ("system", "操作未完成", "服务遇到未预期的错误。", "请稍后重试；若持续失败，展开技术详情或提供错误编号。", True),
    ErrorCode.INVALID_INPUT: ("input", "输入内容有误", "提交的参数不符合要求。", "请检查标出的字段后重新提交。", False),
    ErrorCode.AUTH_REQUIRED: ("authentication", "登录验证失败", "登录凭据不正确，或登录状态已失效。", "请检查用户名和密码，或重新登录。", False),
    ErrorCode.ACCESS_DENIED: ("permission", "没有操作权限", "当前账户无权执行此操作。", "请确认账户、来源或设备授权。", False),
    ErrorCode.NOT_FOUND: ("resource", "内容不存在", "请求的内容不存在，或当前账户无法访问。", "请返回列表刷新后重新选择。", False),
    ErrorCode.CONFLICT: ("state", "当前状态不允许操作", "任务状态已变化，无法完成本次操作。", "请刷新任务状态后重试。", False),
    ErrorCode.RATE_LIMIT: ("capacity", "请求过于频繁", "请求频率或并发任务数量已达到限制。", "请等待后重试，或等待当前任务完成。", True),
    ErrorCode.DATABASE: ("storage", "数据库暂不可用", "服务无法读取或保存业务数据。", "请稍后重试；部署者需检查数据库连接和服务状态。", True),
    ErrorCode.STORAGE: ("storage", "会话存储暂不可用", "无法读取或保存 Agent 上下文，调查已停止新增调用。", "请检查 Redis 连接，恢复后继续原任务。", True),
    ErrorCode.CORRUPT_STATE: ("storage", "会话状态损坏", "已保存的上下文格式无效，系统没有清空对话重新开始。", "请查看技术详情并检查 Redis 数据；必要时重新发起调查。", False),
    ErrorCode.CONTEXT_CAPACITY: ("capacity", "上下文存储空间不足", "工具结果或会话状态超过配置的存储容量。", "请缩小单次读取范围，或由部署者调整归档容量后恢复任务。", False),
    ErrorCode.CONTEXT_OVERFLOW: ("model", "模型上下文过长", "自动压缩和有限重试后，输入仍超出模型允许的窗口。", "请减少本轮材料，或检查模型窗口和压缩阈值配置。", False),
    ErrorCode.TIMEOUT: ("timeout", "操作超时", "调查、模型或工具没有在规定时间内完成。", "请检查网络和服务状态，适当缩小调查范围后重试。", True),
    ErrorCode.MODEL_AUTH: ("model", "模型凭据无效或无权限", "模型服务拒绝了当前分析凭据或模型访问权限。", "请到“API 密钥”检查分析 Key、服务商及模型权限，再恢复任务。", False),
    ErrorCode.MODEL_PAYMENT: ("model", "模型账户余额不足", "模型服务拒绝请求，账户余额或计费额度不足。", "请检查服务商账户余额和计费状态，处理后恢复任务。", False),
    ErrorCode.MODEL_OUTPUT: ("model", "模型回答格式或引用无效", "模型多次返回了无法校验的结构、引用或任务结果。", "请尝试更换支持结构化输出的模型，或缩小调查问题。", False),
    ErrorCode.MODEL_UNAVAILABLE: ("model", "模型服务调用失败", "分析模型在有限重试后仍未成功响应。", "请检查模型服务和网络状态，稍后恢复任务。", True),
    ErrorCode.SOURCE_UNAVAILABLE: ("source", "资讯来源访问失败", "来源未成功返回可处理的数据。", "请检查来源可用性、登录状态和访问授权，稍后重试或更换来源。", True),
    ErrorCode.SOURCE_GONE: ("source", "来源地址已失效", "来源返回 404 或 410，当前地址不存在或内容已被移除。", "请在信息源页面核对并更新订阅地址，或移除失效来源后重新运行 Workflow。", False),
    ErrorCode.SOURCE_ACCESS: ("source", "来源拒绝访问", "来源拒绝了当前请求，可能需要登录、访问授权或完成平台验证。", "请在本机检查来源访问权限和登录状态；确认可访问后重新运行。", False),
    ErrorCode.SOURCE_FORMAT: ("source", "来源返回格式无效", "返回内容不是有效的订阅或预期数据格式，可能返回了网页、验证页或接口结构已变化。", "请检查来源地址和本机访问结果，更新来源适配器或更换订阅地址。", False),
    ErrorCode.SOURCE_NETWORK: ("source", "无法连接资讯来源", "连接来源时发生网络、域名解析、TLS 或连接中断错误。", "请检查本机网络和来源是否可访问，恢复后重新运行。", True),
    ErrorCode.SOURCE_RATE_LIMIT: ("source", "来源限制了请求频率", "来源返回了请求过于频繁的提示，本次未取得数据。", "请等待来源限流恢复，降低采集并发或频率后重新运行。", True),
    ErrorCode.PLATFORM_LOGIN: ("device", "来源平台需要登录", "本机采集端无法使用当前平台登录状态。", "请在本机登录对应平台，并在信息源页面刷新状态。", False),
    ErrorCode.DEVICE_OFFLINE: ("device", "本机采集端未连接", "服务无法与本机采集客户端或浏览器连接通信。", "请启动或重连本机客户端，再检查信息源页面的设备状态。", True),
    ErrorCode.COMMAND_UNAVAILABLE: ("device", "本机采集命令不可用", "所需的 OpenCLI 命令未安装或当前版本不支持。", "请检查 OpenCLI 安装、版本及已授权的命令能力。", False),
    ErrorCode.CREDENTIALS: ("authentication", "服务凭据不可用", "所需的个人分析或搜索凭据未配置或无法读取。", "请到“API 密钥”检查对应用途的服务商凭据。", False),
    ErrorCode.TOKEN_LIMIT: ("capacity", "本轮回答达到 Token 预算", "本轮自动执行已达到显式配置的硬预算。", "请缩小本轮问题或调整单次回答预算；64k 压缩阈值不属于此限制。", False),
    ErrorCode.COST_LIMIT: ("capacity", "达到费用预算", "本次调查已达到配置的费用预算。", "请检查费用与模型单价配置，再决定是否发起新调查。", False),
    ErrorCode.LOOP_LIMIT: ("capacity", "本轮调查达到循环保护限制", "自动执行达到轮数、递归或恢复次数限制，已停止继续调用。", "请查看已有结果，针对未解决部分继续提问，或检查循环配置。", False),
    ErrorCode.EXPIRED: ("state", "会话已过恢复期限", "任务的执行时限或上下文保留期限已过。", "请查看保留的报告，重新发起调查。", False),
    ErrorCode.INTERRUPTED: ("execution", "任务执行进程中断", "执行进程退出，任务未能正常结束。", "请确认 Worker 已启动，在恢复期限内继续原任务。", True),
    ErrorCode.CANCELLED: ("state", "任务已取消", "调查已按取消请求停止。", "如需重新调查，请创建新任务。", False),
    ErrorCode.EVIDENCE: ("evidence", "调查证据尚不充分", "仍有待核实的问题，或没有取得足够的可引用证据。", "请查看报告中的限制，补充来源或继续追问。", False),
    ErrorCode.POLICY: ("permission", "执行被策略阻止", "工具或结束操作未通过服务器执行策略。", "请检查账户授权、调查范围和扩展策略设置。", False),
    ErrorCode.PROCESSING: ("processing", "数据处理失败", "数据解析、筛选或保存阶段未成功完成。", "请查看出错阶段和技术详情，检查来源格式或处理配置。", True),
}


def error_info(code=ErrorCode.UNKNOWN):
    try:
        code = ErrorCode(code)
    except (ValueError, TypeError):
        code = ErrorCode.UNKNOWN
    category, title, message, suggestion, retryable = CATALOG[code]
    return ErrorInfo(code=code, category=category, title=title, message=message, suggestion=suggestion, retryable=retryable)


class AppError(Exception):
    """可直接在业务代码抛出的公开错误类；技术 cause 通过 raise ... from exc 保留。"""
    def __init__(self, code: ErrorCode, *, status_code=400):
        self.info = error_info(code)
        self.status_code = status_code
        super().__init__(self.info.message)


STOP_CODES = {
    "token_budget": ErrorCode.TOKEN_LIMIT, "cost_budget": ErrorCode.COST_LIMIT,
    "context_budget": ErrorCode.CONTEXT_OVERFLOW, "context_attempts_exhausted": ErrorCode.CONTEXT_OVERFLOW,
    "max_turns": ErrorCode.LOOP_LIMIT, "recursion_limit": ErrorCode.LOOP_LIMIT, "max_resumes": ErrorCode.LOOP_LIMIT,
    "no_progress": ErrorCode.EVIDENCE, "no_new_evidence": ErrorCode.EVIDENCE,
    "unresolved_questions": ErrorCode.EVIDENCE, "insufficient_evidence": ErrorCode.EVIDENCE,
    "deadline": ErrorCode.TIMEOUT, "trace_expired": ErrorCode.EXPIRED, "conversation_expired": ErrorCode.EXPIRED,
    "checkpoint_unavailable": ErrorCode.STORAGE, "worker_interrupted": ErrorCode.INTERRUPTED,
    "cancelled": ErrorCode.CANCELLED, "hook_blocked": ErrorCode.POLICY, "hook_error": ErrorCode.POLICY,
    "model_payment_required": ErrorCode.MODEL_PAYMENT, "model_access_denied": ErrorCode.MODEL_AUTH,
    "model_attempts_exhausted": ErrorCode.MODEL_UNAVAILABLE, "model_permanent_error": ErrorCode.MODEL_UNAVAILABLE,
    "format_attempts_exhausted": ErrorCode.MODEL_OUTPUT, "completion_attempts_exhausted": ErrorCode.MODEL_OUTPUT,
    "model_or_runtime_error": ErrorCode.UNKNOWN,
    "context_archive_budget": ErrorCode.CONTEXT_CAPACITY, "context_archive_entry_budget": ErrorCode.CONTEXT_CAPACITY,
    "context_state_budget": ErrorCode.CONTEXT_CAPACITY,
}


def stop_error(reason):
    return error_info(STOP_CODES.get(reason, ErrorCode.UNKNOWN))


def classify_failure(error_type, stage="run", http_status=None, key="", reason="", *, provider_code=""):
    """只使用类型、状态码和已知停止码分类，不公开原始异常文本。"""
    if reason in STOP_CODES:
        return STOP_CODES[reason]
    if error_type == "CheckpointCorrupt": return ErrorCode.CORRUPT_STATE
    if error_type == "CheckpointUnavailable": return ErrorCode.STORAGE
    if error_type == "CredentialUnavailable": return ErrorCode.CREDENTIALS
    if error_type in ("HookBlocked", "HookFailed"): return ErrorCode.POLICY
    if error_type in ("ToolVersionMismatch", "ToolCallConflict", "RunInProgress"): return ErrorCode.CONFLICT
    if error_type in ("OperationalError", "IntegrityError", "SQLAlchemyError", "PendingWriteError"): return ErrorCode.DATABASE
    if error_type in ("OpenCliAuthError", "DeviceTokenInvalid"): return ErrorCode.PLATFORM_LOGIN
    if error_type in ("OpenCliConnectionUnavailable", "DeviceUnavailable", "DeviceJobTimeout", "LocalFetchUnavailable", "LocalCollectionUnavailable"): return ErrorCode.DEVICE_OFFLINE
    if error_type == "OpenCliCommandUnavailable": return ErrorCode.COMMAND_UNAVAILABLE
    source_stage = stage in ("fetch", "parse", "search", "content")
    if source_stage:
        if error_type in ("SourceFormatError", "JSONDecodeError", "UnicodeDecodeError", "ExpatError", "ValidationError"):
            return ErrorCode.SOURCE_FORMAT
        if http_status in (404, 410): return ErrorCode.SOURCE_GONE
        if http_status in (401, 403): return ErrorCode.SOURCE_ACCESS
        if http_status == 429: return ErrorCode.SOURCE_RATE_LIMIT
        if provider_code in ("FORBIDDEN", "ACCESS_DENIED", "PERMISSION_DENIED", "CAPTCHA_REQUIRED"):
            return ErrorCode.SOURCE_ACCESS
        if provider_code in ("RATE_LIMITED", "RATE_LIMIT", "TOO_MANY_REQUESTS"):
            return ErrorCode.SOURCE_RATE_LIMIT
        if error_type in ("ConnectError", "NetworkError", "ReadError", "WriteError", "RemoteProtocolError", "ProxyError", "UnsupportedProtocol", "InvalidURL"):
            return ErrorCode.SOURCE_NETWORK
    if http_status == 402: return ErrorCode.MODEL_PAYMENT
    if http_status in (401, 403): return ErrorCode.MODEL_AUTH if stage == "run" or "model" in key else ErrorCode.PLATFORM_LOGIN
    if http_status == 429: return ErrorCode.RATE_LIMIT
    if http_status is not None and http_status >= 500 and stage == "run": return ErrorCode.MODEL_UNAVAILABLE
    if error_type in ("TimeoutError", "TimeoutException", "ReadTimeout", "ConnectTimeout", "WriteTimeout", "PoolTimeout"): return ErrorCode.TIMEOUT
    if error_type in ("ValidationError", "InvalidModelOutput", "CompletionIssue"): return ErrorCode.MODEL_OUTPUT if stage in ("run", "enrich") else ErrorCode.INVALID_INPUT
    if stage in ("fetch", "search", "content") or error_type in ("HTTPStatusError", "ConnectError"): return ErrorCode.SOURCE_UNAVAILABLE
    if stage in ("parse", "filter", "enrich", "store", "statistics"): return ErrorCode.PROCESSING
    if error_type == "ModelAttemptsExhausted": return ErrorCode.MODEL_UNAVAILABLE
    return ErrorCode.UNKNOWN


SOURCE_ERROR_CODES = frozenset({ErrorCode.SOURCE_UNAVAILABLE, ErrorCode.SOURCE_GONE, ErrorCode.SOURCE_ACCESS,
    ErrorCode.SOURCE_FORMAT, ErrorCode.SOURCE_NETWORK, ErrorCode.SOURCE_RATE_LIMIT, ErrorCode.RATE_LIMIT, ErrorCode.TIMEOUT,
    ErrorCode.PLATFORM_LOGIN, ErrorCode.DEVICE_OFFLINE, ErrorCode.COMMAND_UNAVAILABLE})


def source_failure_code(code=None, *, error_type="", http_status=None):
    """设备只可回传已定义的来源错误；旧客户端按类型和状态码兼容分类。"""
    try:
        candidate = ErrorCode(code)
        if candidate in SOURCE_ERROR_CODES:
            return candidate
    except (TypeError, ValueError):
        pass
    candidate = classify_failure(error_type, "fetch", http_status)
    return candidate if candidate in SOURCE_ERROR_CODES else ErrorCode.SOURCE_UNAVAILABLE
