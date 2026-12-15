"""账户、会话及个人偏好服务；用户会话尚不授予共享业务数据访问权。"""
import asyncio
import hashlib
import secrets
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import delete, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src.db.database import now
from src.db.tables import account_codes, user_preferences, user_sessions, users
from src.schemas import UserPreferencesBody, UserRead

PASSWORD_ITERATIONS = 600000


def neutral_preferences():
    """新账户的中性初值；不读取文件、环境或其他用户的偏好。"""
    return UserPreferencesBody(default_task_type="agent", source_ids=[], keyword={"include": [], "exclude": []})


def resolve_preferences(preferences):
    personal = preferences.model_dump(mode="json", exclude_none=True) if hasattr(preferences, "model_dump") else {
        key: value for key, value in (preferences or {}).items() if value is not None}
    return UserPreferencesBody.model_validate({**neutral_preferences().model_dump(mode="json"), **personal})


class UsernameTaken(ValueError):
    """规范化后的用户名已被占用。"""


class InvalidSession(ValueError):
    """凭据错误、会话过期或账户不可用。"""


class SessionIdentity(BaseModel):
    model_config = ConfigDict(frozen=True)
    user: UserRead
    token_hash: str
    expires_at: datetime
    is_admin: bool
    recovery_email: str | None


def hash_password(password, *, salt=None):
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PASSWORD_ITERATIONS)
    return f"pbkdf2_sha256${PASSWORD_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password, encoded):
    algorithm, iterations, salt, expected = encoded.split("$")
    if algorithm != "pbkdf2_sha256" or int(iterations) != PASSWORD_ITERATIONS:
        return False
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), int(iterations))
    return secrets.compare_digest(actual.hex(), expected)


# 未知用户仍执行相同成本的校验，避免直接通过处理时间区分用户名。
DUMMY_PASSWORD_HASH = f"pbkdf2_sha256${PASSWORD_ITERATIONS}${'00' * 16}${'00' * 32}"


def token_digest(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def initial_preferences():
    """仅在新建账户时预选可用的知乎热榜，后续允许保存空选择。"""
    from config.crawl_settings import CrawlSettings
    from yaml import YAMLError
    preferences = neutral_preferences()
    try:
        if any(s.adapter == "newsnow" and s.enabled and s.id == "zhihu" for s in CrawlSettings.load().iter_sources()):
            preferences.source_ids = ["zhihu"]
    except (ValueError, OSError, YAMLError):
        pass
    return preferences


async def register_user(sessions, credentials):
    initial = await asyncio.to_thread(initial_preferences)
    password_hash = await asyncio.to_thread(hash_password, credentials.password.get_secret_value())
    async with sessions.begin() as session:
        row = (await session.execute(pg_insert(users).values(id=uuid4(), username=credentials.username,
            password_hash=password_hash, created_at=now()).on_conflict_do_nothing(
                index_elements=[users.c.username]).returning(users))).mappings().one_or_none()
        if row is None:
            raise UsernameTaken
        await session.execute(insert(user_preferences).values(user_id=row["id"],
            preferences=initial.model_dump(mode="json", exclude_none=True), updated_at=now()))
        return UserRead.model_validate(row)


async def login(sessions, credentials, ttl_seconds):
    async with sessions() as session:
        user = (await session.execute(select(users).where(
            users.c.username == credentials.username))).mappings().one_or_none()
    valid = await asyncio.to_thread(verify_password, credentials.password.get_secret_value(),
                                   user["password_hash"] if user else DUMMY_PASSWORD_HASH)
    if not valid or user is None or user["disabled_at"] is not None:
        raise InvalidSession
    return await issue_session(sessions, user, ttl_seconds)


async def local_admin_session(sessions):
    """仅供本机测试入口。没有唯一的有效管理员时，保留正常密码登录。"""
    async with sessions() as session:
        admins = (await session.execute(select(users).where(
            users.c.is_admin.is_(True), users.c.disabled_at.is_(None)).limit(2))).mappings().all()
    if len(admins) != 1:
        raise InvalidSession
    return await issue_session(sessions, admins[0], 1800, local=True)


async def issue_session(sessions, user, ttl_seconds, *, local=False):
    token = ("local-test." if local else "") + secrets.token_urlsafe(32)
    timestamp = now()
    expires = timestamp + timedelta(seconds=ttl_seconds)
    async with sessions.begin() as session:
        # 与账户停用并发时重新核对账户状态，再发放会话。
        active = (await session.execute(select(users).where(users.c.id == user["id"],
            users.c.disabled_at.is_(None), users.c.password_hash == user["password_hash"]).with_for_update())).first()
        if active is None or (local and not active.is_admin):
            raise InvalidSession
        if local:
            from src.service.admin_service import audit
            await audit(session, user["username"], user["username"], "local_test_login")
        await session.execute(delete(user_sessions).where(user_sessions.c.user_id == user["id"],
                                                         user_sessions.c.expires_at <= timestamp))
        await session.execute(insert(user_sessions).values(token_hash=token_digest(token), user_id=user["id"],
            created_at=timestamp, expires_at=expires))
    return {"access_token": token, "expires_at": expires}


async def change_password(sessions, identity, body):
    """在事务外计算哈希，再原子核对旧密码版本、替换密码并撤销所有会话。"""
    owner = identity.user.id
    async with sessions() as session:
        previous = await session.scalar(select(users.c.password_hash).where(users.c.id == owner))
    if not previous or not await asyncio.to_thread(verify_password, body.current_password.get_secret_value(), previous):
        raise InvalidSession
    replacement = await asyncio.to_thread(hash_password, body.new_password.get_secret_value())
    async with sessions.begin() as session:
        changed = await session.scalar(update(users).where(users.c.id == owner, users.c.disabled_at.is_(None),
            users.c.password_hash == previous, select(user_sessions.c.token_hash).where(
                user_sessions.c.user_id == owner, user_sessions.c.token_hash == identity.token_hash,
                user_sessions.c.expires_at > now()).exists()).values(password_hash=replacement).returning(users.c.id))
        if not changed:
            raise InvalidSession
        await revoke_access(session, owner)


async def revoke_access(session, owner):
    """凭据变更或账户停用时，一并作废此前签发的邮件验证码。"""
    await session.execute(delete(account_codes).where(account_codes.c.user_id == owner))
    await session.execute(delete(user_sessions).where(user_sessions.c.user_id == owner))


async def reset_password(sessions, credentials):
    """仅供服务器运维命令使用。保留账户归属和设置，撤销该账户所有会话。"""
    replacement = await asyncio.to_thread(hash_password, credentials.password.get_secret_value())
    async with sessions.begin() as session:
        owner = await session.scalar(update(users).where(
            users.c.username == credentials.username, users.c.disabled_at.is_(None)
        ).values(password_hash=replacement).returning(users.c.id))
        if owner is None:
            raise InvalidSession
        await revoke_access(session, owner)


async def authenticate_session(sessions, token):
    if not token or len(token) > 256:
        raise InvalidSession
    digest = token_digest(token)
    async with sessions() as session:
        row = (await session.execute(select(users, user_sessions.c.expires_at).join(user_sessions).where(
            user_sessions.c.token_hash == digest, user_sessions.c.expires_at > now(),
            users.c.disabled_at.is_(None)))).mappings().one_or_none()
    if row is None:
        raise InvalidSession
    return SessionIdentity(user=UserRead.model_validate(row), token_hash=digest, expires_at=row["expires_at"],
                           is_admin=row["is_admin"], recovery_email=row["recovery_email"])


async def logout(sessions, identity):
    async with sessions.begin() as session:
        await session.execute(delete(user_sessions).where(user_sessions.c.token_hash == identity.token_hash,
                                                         user_sessions.c.user_id == identity.user.id))


async def get_preferences(sessions, user_id: UUID):
    async with sessions() as session:
        preferences = (await session.execute(select(user_preferences.c.preferences).where(
            user_preferences.c.user_id == user_id))).scalar_one_or_none()
    return UserPreferencesBody.model_validate(preferences or {})


class InvalidSourceSelection(ValueError):
    """不允许新增离线、未登录或未授权的个人设备能力。"""


async def save_preferences(sessions, user_id: UUID, preferences: UserPreferencesBody):
    selected = {key for key in preferences.source_ids or [] if key.startswith("device-")}
    if selected:
        from src.service.personal_source_service import directory, usable_keys, device_source
        previous = await get_preferences(sessions, user_id)
        _, devices = await directory(sessions, user_id)
        allowed = {device_source(d, key).id for d in devices for key in usable_keys(d).intersection(d["authorized"])}
        if selected - set(previous.source_ids or []) - allowed:
            raise InvalidSourceSelection
    values = preferences.model_dump(mode="json", exclude_none=True)
    async with sessions.begin() as session:
        await session.execute(pg_insert(user_preferences).values(user_id=user_id, preferences=values,
            updated_at=now()).on_conflict_do_update(index_elements=[user_preferences.c.user_id],
                set_={"preferences": values, "updated_at": now()}))
    return preferences
