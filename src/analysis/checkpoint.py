"""Redis 中的运行上下文与追问种子；SQL 保留执行权、账本和可重建的业务记录。"""
import json
import hashlib
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import Field, RedisDsn, SecretStr, TypeAdapter, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from redis.asyncio import Redis, RedisCluster
from redis.exceptions import RedisError

from src.db.database import ExecutionLost
from src.analysis.agent.models import AgentLimit


class CheckpointUnavailable(RuntimeError):
    """运行状态不可持久化时停止调用，不退回本机内存。"""


class CheckpointCorrupt(CheckpointUnavailable):
    """状态损坏时明确停止，不用空字典替代已有对话。"""


def decode_state(raw, kind):
    if raw is None:
        return None
    try:
        if len(raw.encode()) > (65536 if kind == "stats" else CheckpointSettings().max_state_bytes):
            raise ValueError()
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError()
        if kind in ("checkpoint", "seed"):
            history = value["history"]
            if not isinstance(history, list) or any(not isinstance(m, dict)
                    or m.get("role") not in ("user", "assistant", "tool")
                    or not isinstance(m.get("content"), dict) for m in history):
                raise ValueError()
            if not isinstance(value.get("memory", {}), dict):
                raise ValueError()
        if kind == "checkpoint" and (type(value["cursor"]) is not int or value["cursor"] < 0):
            raise ValueError()
        if kind == "seed" and any(not isinstance(value.get(k), dict) for k in ("usage", "evidence")):
            raise ValueError()
        if kind == "seed" and any(type(value["usage"].get(k)) is not int or value["usage"][k] < 0
                for k in ("budget_tokens", "input_tokens", "output_tokens", "unknown_calls")):
            raise ValueError()
        if kind == "stats" and any(key in value and (type(value[key]) is not int or value[key] < 0)
                for key in ("tokens_upper_bound", "compression_threshold")):
            raise ValueError()
        return value
    except (ValueError, TypeError, KeyError):
        raise CheckpointCorrupt("Agent Redis 状态格式无效") from None


class CheckpointSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[2] / ".env",
        env_prefix="AGENT_CHECKPOINT_", extra="ignore", hide_input_in_errors=True)
    redis_url: SecretStr | None = None
    cluster: bool = False
    timeout: float = Field(default=5, gt=0, le=30)
    max_archive_bytes: int = Field(default=16777216, ge=1024, le=1073741824)
    max_archive_entry_bytes: int = Field(default=2097152, ge=256, le=16777216)
    max_state_bytes: int = Field(default=8388608, ge=512, le=134217728)

    @field_validator("redis_url")
    @classmethod
    def valid_url(cls, value):
        if value is not None:
            TypeAdapter(RedisDsn).validate_python(value.get_secret_value())
        return value


# 两个键在同一个 cluster slot；旧 Worker 不能覆盖较新的执行版本。
SAVE = """
local previous = tonumber(redis.call('GET', KEYS[1]) or '-1')
if previous > tonumber(ARGV[1]) then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
redis.call('SET', KEYS[3], ARGV[4], 'EX', ARGV[3])
return 1
"""

ARCHIVE = """
local old = redis.call('HSTRLEN', KEYS[1], ARGV[1])
local stored = redis.call('GET', KEYS[2])
local total = tonumber(stored or '0')
if not stored then
    for _, field in ipairs(redis.call('HKEYS', KEYS[1])) do
        total = total + redis.call('HSTRLEN', KEYS[1], field)
    end
end
local next = total - old + string.len(ARGV[2])
if next > tonumber(ARGV[4]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('SET', KEYS[2], next, 'EX', ARGV[3])
return 1
"""


class AgentCheckpoint:
    def __init__(self, session_id):
        self.prefix = f"interetread:agent:{{{session_id}}}"

    @asynccontextmanager
    async def client(self):
        settings = CheckpointSettings()
        url = settings.redis_url
        if url is None:
            from config.api_settings import QueueSettings
            url = QueueSettings().redis_url
        cls = RedisCluster if settings.cluster else Redis
        client = cls.from_url(url.get_secret_value(), decode_responses=True,
            socket_connect_timeout=settings.timeout, socket_timeout=settings.timeout)
        try:
            yield client
        except (RedisError, OSError, TimeoutError):
            raise CheckpointUnavailable("Agent Redis 会话存储不可用") from None
        finally:
            await client.aclose()

    async def load(self):
        async with self.client() as client:
            raw = await client.get(self.prefix + ":checkpoint")
        return decode_state(raw, "checkpoint")

    async def save(self, version, value, ttl):
        encoded = json.dumps(value, ensure_ascii=False, default=str, allow_nan=False)
        if len(encoded.encode()) > CheckpointSettings().max_state_bytes:
            raise AgentLimit("context_state_budget")
        decode_state(encoded, "checkpoint")
        async with self.client() as client:
            saved = await client.eval(SAVE, 3, self.prefix + ":version", self.prefix + ":checkpoint", self.prefix + ":stats",
                version, encoded, max(1, int(ttl)),
                json.dumps(value.get("context_stats", {})))
        if not saved:
            raise ExecutionLost("Redis 检查点执行版本已失效")

    async def seed(self, value=None, *, ttl=86400):
        async with self.client() as client:
            key = self.prefix + ":seed"
            if value is not None:
                encoded = json.dumps(value, ensure_ascii=False, allow_nan=False)
                if len(encoded.encode()) > CheckpointSettings().max_state_bytes:
                    raise AgentLimit("context_state_budget")
                decode_state(encoded, "seed")
                await client.set(key, encoded, ex=max(1, int(ttl)))
                return
            raw = await client.get(key)
        return decode_state(raw, "seed")

    async def stats(self):
        async with self.client() as client:
            raw = await client.get(self.prefix + ":stats")
        return decode_state(raw, "stats") or {}

    async def archive(self, kind, value, ttl):
        if kind not in ("tool", "history"):
            raise ValueError("未知上下文归档类型")
        encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)
        settings = CheckpointSettings()
        if len(encoded.encode()) > settings.max_archive_entry_bytes:
            raise AgentLimit("context_archive_entry_budget")
        field = kind + ":" + hashlib.sha256(encoded.encode()).hexdigest()
        async with self.client() as client:
            saved = await client.eval(ARCHIVE, 2, self.prefix + ":archive", self.prefix + ":archive_bytes",
                field, encoded, max(1, int(ttl)), settings.max_archive_bytes)
        if not saved:
            raise AgentLimit("context_archive_budget")
        return field

    async def read_archive(self, field):
        async with self.client() as client:
            raw = await client.hget(self.prefix + ":archive", field)
        if raw is None:
            return None
        try:
            value = json.loads(raw)
            if not isinstance(value, dict if field.startswith("tool:") else list):
                raise ValueError()
            return value
        except (ValueError, TypeError):
            raise CheckpointCorrupt("Agent Redis 归档格式无效") from None

    async def clear(self):
        async with self.client() as client:
            await client.delete(*(self.prefix + suffix for suffix in (":version", ":checkpoint", ":seed", ":stats", ":archive", ":archive_bytes")))
