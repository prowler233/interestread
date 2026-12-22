"""把旧全局 AI 凭据迁入明确账户，确认入库后清理原字段；不自动复制分析 Key 到搜索。"""
import asyncio
import json
import os
import stat
import tempfile
from io import StringIO
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken
from dotenv import dotenv_values
from dotenv.parser import parse_stream
from pydantic import SecretStr
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
import yaml

from config.llm_settings import load_llm_settings
from src.db.database import now
from src.db.tables import user_credentials, users
from src.contracts.schemas import CredentialBody

OLD_FIELDS = {"FILTER_AI__API_KEY", "FILTER_AI__URL", "AGENT_AI__API_KEY", "AGENT_AI__URL",
              "SEARCH_AI__API_KEY", "WEB_SEARCH_API_KEY"}
MASTER_FIELD = "USER_CREDENTIALS_ENCRYPTION_KEY"


def read_sources(root):
    """固定文件读取，不输出密钥，不将分析 Key 推定为搜索 Key。"""
    root = Path(root).resolve()
    env_path, agent_path = root / ".env", root / "config/agent.yaml"
    if any(p.is_symlink() for p in (env_path, agent_path)):
        raise ValueError("迁移文件不能是符号链接")
    originals = {p: p.read_bytes() for p in (env_path, agent_path) if p.exists()}
    env_text = originals.get(env_path, b"").decode("utf-8-sig")
    bindings = list(parse_stream(StringIO(env_text)))
    if any(b.error for b in bindings):
        raise ValueError("环境文件解析失败，未迁移或清理")
    env = {k.upper(): v for k, v in dotenv_values(stream=StringIO(env_text), interpolate=False).items()}
    # 导出的旧凭据无法由本命令清理，先停止以免重启后继续存在歧义。
    if any(os.environ.get(k) for k in OLD_FIELDS):
        raise ValueError("请先移除进程环境中导出的旧 AI 凭据配置，再迁移项目文件")
    try:
        agent = yaml.safe_load(originals.get(agent_path, b"{}")) or {}
    except yaml.YAMLError:
        raise ValueError("旧 agent.yaml 格式无效，未输出配置内容") from None
    if not isinstance(agent, dict) or not isinstance(agent.get("ai", {}), dict):
        raise ValueError("旧 agent.yaml 格式无效")
    ai = dict(agent.get("ai", {}))
    provider = os.environ.get("AGENT_AI__PROVIDER") or ai.get("provider", "deepseek")
    catalog = load_llm_settings()
    profile = catalog.providers.get(provider)
    credentials = {}
    def one(values):
        candidates = {v for v in values if v}
        if len(candidates) > 1:
            raise ValueError("旧凭据存在冲突，未覆盖数据库或清理原字段")
        value = next(iter(candidates), None)
        if value is not None:
            CredentialBody(api_key=SecretStr(value))
        return value
    analysis = one([env.get("FILTER_AI__API_KEY"), env.get("AGENT_AI__API_KEY"), ai.get("api_key")])
    if analysis:
        from urllib.parse import urlsplit
        if profile is None or not profile.enabled:
            raise ValueError("旧分析服务商未在服务器目录启用")
        for address in (env.get("FILTER_AI__URL"), env.get("AGENT_AI__URL"), ai.get("url")):
            if not address:
                continue
            parsed = urlsplit(address)
            if parsed.scheme != "https" or parsed.hostname != profile.endpoint.host or parsed.username or parsed.password:
                raise ValueError("旧分析连接与服务器服务商不一致，未迁移密钥")
        credentials[("analysis", provider)] = analysis
    search = one([env.get("SEARCH_AI__API_KEY"), env.get("WEB_SEARCH_API_KEY")])
    if search:
        credentials[("search", catalog.search.provider)] = search
    cleaned_env = "".join(b.original.string for b in bindings if (b.key or "").upper() not in OLD_FIELDS)
    for name in ("url", "api_key"):
        ai.pop(name, None)
    cleaned = {env_path: cleaned_env.encode("utf-8")}
    if agent_path in originals:
        agent["ai"] = ai
        cleaned[agent_path] = yaml.safe_dump(agent, allow_unicode=True, sort_keys=False).encode("utf-8")
    master = os.environ.get(MASTER_FIELD) or env.get(MASTER_FIELD)
    return env_path, originals, cleaned, credentials, master


def replace_file(path, expected, content):
    """逐文件原子替换；并发修改时拒绝覆盖，临时文件不放在项目之外。"""
    if path.is_symlink() or (path.read_bytes() if path.exists() else None) != expected:
        raise ValueError("迁移期间配置文件已改变，未覆盖新内容")
    mode = stat.S_IMODE(path.stat().st_mode) if path.exists() else 0o600
    descriptor, temporary = tempfile.mkstemp(prefix=".credential-migration-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, mode)
        if (path.read_bytes() if path.exists() else None) != expected:
            raise ValueError("迁移期间配置文件已改变，未覆盖新内容")
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


async def migrate_ai_credentials(sessions, username, root):
    """先保存主密钥，再事务核对并保存凭据，最后清理源；任何中断都可安全重跑。"""
    env_path, originals, cleaned, sources, master = await asyncio.to_thread(read_sources, root)
    async with sessions.begin() as session:
        user = (await session.execute(select(users).where(users.c.username == username).with_for_update())).mappings().one_or_none()
        if user is None or user["disabled_at"] is not None:
            raise ValueError("目标账户不存在或不可用")
        if not master:
            if (await session.execute(select(func.count()).select_from(user_credentials))).scalar_one():
                raise ValueError("已有加密凭据但主密钥缺失，禁止生成新主密钥")
            master = Fernet.generate_key().decode()
            original = originals.get(env_path)
            def with_master(content):
                bindings = parse_stream(StringIO(content.decode("utf-8-sig")))
                text = "".join(b.original.string for b in bindings if (b.key or "").upper() != MASTER_FIELD)
                return (text.rstrip("\n") + "\n\n# 用户凭据加密主密钥；不能丢失或直接替换。\n" +
                        MASTER_FIELD + "=" + master + "\n").encode()
            content = with_master(original or b"")
            await asyncio.to_thread(replace_file, env_path, original, content)
            originals[env_path] = content
            cleaned[env_path] = with_master(cleaned[env_path])
        try:
            crypt = Fernet(master.encode("ascii"))
        except (ValueError, UnicodeError):
            raise ValueError("加密主密钥无效，未迁移凭据") from None
        for (purpose, provider), key in sources.items():
            row = (await session.execute(select(user_credentials).where(user_credentials.c.user_id == user["id"],
                user_credentials.c.purpose == purpose, user_credentials.c.provider == provider).with_for_update())).mappings().one_or_none()
            payload = {"user_id": str(user["id"]), "purpose": purpose, "provider": provider, "api_key": key}
            if row:
                try:
                    existing = json.loads(crypt.decrypt(row["encrypted_key"].encode()))
                except (InvalidToken, ValueError, TypeError):
                    raise ValueError("已有个人凭据不可解密，未覆盖或清理源") from None
                if existing != payload:
                    raise ValueError("已有个人凭据与旧全局配置冲突，未覆盖或清理源")
            else:
                await session.execute(insert(user_credentials).values(user_id=user["id"], purpose=purpose, provider=provider,
                    encrypted_key=crypt.encrypt(json.dumps(payload).encode()).decode(), updated_at=now()))
    # 数据库已确认保存；清理失败时原 Key 仍在文件，主密钥保留，重跑只会核对而不覆盖。
    for path, content in cleaned.items():
        expected = originals.get(path)
        if expected != content:
            await asyncio.to_thread(replace_file, path, expected, content)
    return {"username": username, "migrated": [{"purpose": p, "provider": v} for p, v in sources],
            "encryption_master_configured": True, "files_cleaned": True}
