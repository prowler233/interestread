"""来源解析和本机采集共用的错误类型。"""
import re


class SourceError(ValueError):
    """适合直接显示的来源错误原因。"""



class SourceFormatError(SourceError):
    """来源响应不符合订阅或适配器要求的结构。"""



class OpenCliError(SourceError):
    """OpenCLI 命令执行失败。"""



class OpenCliAuthError(OpenCliError):
    """OpenCLI 未登录或登录态失效。"""



class OpenCliCommandUnavailable(OpenCliError):
    """当前命令或输出格式不可用，继续换关键词也无法运行。"""



def opencli_auth_failure(detail):
    return bool(re.search(
        r"(?i)(not logged|未登录|请先登录|login required|sign in|unauthori[sz]ed|"
        r"\b401\b|auth.*(?:fail|expire)|登录.*(?:失效|过期))", detail))



class NoValidItemsError(SourceError):
    """来源返回了条目，但没有条目通过校验。"""

