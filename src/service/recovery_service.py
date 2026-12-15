"""仅向验证过的恢复邮箱发放重置码。通知邮箱不作为身份依据。"""
import asyncio
import logging
import secrets
import smtplib
import ssl
from datetime import timedelta
from email.message import EmailMessage

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert

from config.connect_settings import ConnectSettings
from src.db.database import now
from src.db.tables import account_codes as codes, users, user_sessions
from src.service.account_service import InvalidSession, hash_password, verify_password, token_digest, revoke_access

logger = logging.getLogger(__name__)


class MailUnavailable(Exception):
    """邮件通道未配置或无法投递。"""


def send_code(email, code, purpose):
    settings = ConnectSettings()
    if not settings.smtp_enabled:
        raise MailUnavailable
    action = {"bind": "绑定恢复邮箱", "register": "注册账户", "reset": "重置登录密码"}[purpose]
    message = EmailMessage()
    message["Subject"] = f"InterestRead · {action}"
    message["From"] = settings.smtp_from_email
    message["To"] = email
    message.set_content(f"你正在{action}。验证码为 {code}，10 分钟内有效，仅可使用一次。\n"
                        "请勿向他人提供验证码。若非本人操作，请忽略本邮件。")
    with smtplib.SMTP_SSL(settings.smtp_host, settings.smtp_port, timeout=settings.smtp_timeout,
                          context=ssl.create_default_context()) as server:
        server.login(settings.smtp_username, settings.smtp_password.get_secret_value())
        server.send_message(message)


async def issue(sessions, username, *, binding=None, identity=None):
    purpose = "bind" if binding else "reset"
    candidate = select(users).where(users.c.username == username.lower(), users.c.disabled_at.is_(None))
    if binding:
        async with sessions() as session:
            previous = await session.scalar(select(users.c.password_hash).where(users.c.id == identity.user.id))
        if not previous or not await asyncio.to_thread(verify_password, binding.current_password.get_secret_value(), previous):
            raise InvalidSession
        candidate = candidate.where(users.c.id == identity.user.id, users.c.password_hash == previous,
            select(user_sessions.c.token_hash).where(user_sessions.c.user_id == identity.user.id,
                user_sessions.c.token_hash == identity.token_hash, user_sessions.c.expires_at > now()).exists())
    async with sessions.begin() as session:
        user = (await session.execute(candidate.with_for_update())).mappings().one_or_none()
        if not user or not (binding or user["recovery_email"]):
            if binding:
                raise InvalidSession
            return
        email = binding.email if binding else user["recovery_email"]
        code = secrets.token_hex(8).upper()
        values = dict(digest=token_digest(code), email=email, expires_at=now()+timedelta(minutes=10))
        await session.execute(insert(codes).values(user_id=user["id"], purpose=purpose, **values)
            .on_conflict_do_update(index_elements=[codes.c.user_id, codes.c.purpose], set_=values))
    try:
        await asyncio.to_thread(send_code, email, code, purpose)
    except (MailUnavailable, OSError, ValueError, smtplib.SMTPException) as exc:
        logger.warning("恢复邮件投递失败 %s", type(exc).__name__)
        async with sessions.begin() as session:
            await session.execute(delete(codes).where(codes.c.user_id == user["id"], codes.c.purpose == purpose,
                                                     codes.c.digest == values["digest"]))
        if binding:
            raise MailUnavailable from None


async def redeem(sessions, body, *, identity=None):
    purpose = "bind" if identity else "reset"
    digest = token_digest(body.code.get_secret_value().strip().upper())
    target = users.c.id == identity.user.id if identity else users.c.username == body.username.lower()
    async with sessions.begin() as session:
        user = (await session.execute(select(users.c.id, users.c.recovery_email).where(
            target, users.c.disabled_at.is_(None)).with_for_update())).one_or_none()
        if not user:
            raise InvalidSession
        email = await session.scalar(delete(codes).where(codes.c.user_id == user.id, codes.c.purpose == purpose,
            codes.c.digest == digest, codes.c.expires_at > now()).returning(codes.c.email))
        if not email:
            raise InvalidSession
        if identity:
            await session.execute(update(users).where(users.c.id == user.id).values(recovery_email=email))
            await session.execute(delete(codes).where(codes.c.user_id == user.id))
        else:
            if email != user.recovery_email:
                raise InvalidSession
            replacement = await asyncio.to_thread(hash_password, body.new_password.get_secret_value())
            await session.execute(update(users).where(users.c.id == user.id).values(password_hash=replacement))
            await revoke_access(session, user.id)


async def registration(email, code=None):
    from redis.asyncio import Redis
    from redis.exceptions import RedisError
    from config.api_settings import QueueSettings
    config = QueueSettings()
    email = email.lower()
    key = f"{config.queue_name}:signup:{token_digest(email)}"
    try:
        async with Redis.from_url(config.redis_url.get_secret_value(), socket_timeout=4) as client:
            if code is not None:
                valid = await client.eval("""
                    if redis.call('GET',KEYS[1]) == ARGV[1] then
                        return redis.call('DEL',KEYS[1])
                    end
                    return 0
                """, 1, key, token_digest(code.strip().upper()))
                if not valid:
                    raise InvalidSession
                return
            value = secrets.token_hex(8).upper()
            await asyncio.to_thread(send_code, email, value, "register")
            await client.set(key, token_digest(value), ex=600)
    except (RedisError, OSError, smtplib.SMTPException, MailUnavailable):
        raise MailUnavailable from None
