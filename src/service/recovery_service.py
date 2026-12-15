"""仅向验证过的恢复邮箱发放重置码。通知邮箱不作为身份依据。"""
import asyncio
import logging
import re
import secrets
import smtplib
import ssl
from datetime import timedelta
from email.message import EmailMessage
from html import escape

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert

from config.connect_settings import ConnectSettings
from src.db.database import now
from src.db.tables import account_codes as codes, users, user_sessions
from src.service.account_service import InvalidSession, hash_password, verify_password, token_digest, revoke_access

logger = logging.getLogger(__name__)


class MailUnavailable(Exception):
    """邮件通道未配置或无法投递。"""


CODE_PATTERN = re.compile(r"^[0-9]{5}$")


def generate_code():
    """使用密码学安全随机数生成五位数字，保留前导零。"""
    return f"{secrets.randbelow(100_000):05d}"


def validate_code(code):
    """严格校验五位数字验证码；不合法时按无效验证码处理。"""
    if not isinstance(code, str) or not CODE_PATTERN.fullmatch(code):
        raise InvalidSession
    return code


def code_message(email, code, purpose, sender=None):
    action = {"bind": "绑定恢复邮箱", "register": "注册账户", "reset": "重置登录密码"}[purpose]
    message = EmailMessage()
    message["Subject"] = f"InterestRead · {action}"
    message["From"] = sender if sender is not None else ConnectSettings().smtp_from_email
    message["To"] = email
    text = (
        f"InterestRead\n\n你正在{action}。\n\n"
        f"验证码：{code}\n\n"
        "有效期 10 分钟，仅可使用一次。\n"
        "请勿向他人提供验证码。若非本人操作，请忽略本邮件。\n"
    )
    safe_code = escape(code)
    safe_action = escape(action)
    html = f"""<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:#f4f6fb;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI','Microsoft YaHei',sans-serif;color:#202439;">
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f4f6fb;padding:32px 12px;">
    <tr><td align="center">
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:560px;background:#ffffff;border-radius:16px;padding:32px;border:1px solid #e4e8f2;">
        <tr><td style="font-size:20px;font-weight:700;color:#554bce;padding-bottom:8px;">InterestRead</td></tr>
        <tr><td style="font-size:14px;color:#696f85;padding-bottom:24px;">你的资讯研究与订阅工作台</td></tr>
        <tr><td style="font-size:17px;font-weight:600;padding-bottom:12px;">你正在{safe_action}</td></tr>
        <tr><td style="padding:18px 0 8px;text-align:center;">
          <div style="display:inline-block;background:#f0efff;border:1px solid #d9d5ff;border-radius:12px;padding:16px 28px;font-size:34px;font-weight:700;letter-spacing:10px;color:#3e36a8;font-family:Consolas,Menlo,monospace;">{safe_code}</div>
        </td></tr>
        <tr><td align="center" style="font-size:14px;color:#696f85;padding:8px 0 24px;">验证码 10 分钟内有效，仅可使用一次</td></tr>
        <tr><td style="background:#fff8ee;border-left:4px solid #e8a24a;border-radius:8px;padding:12px 14px;font-size:13px;line-height:1.7;color:#5d4a30;">
          <strong>安全提示：</strong>请勿向任何人透露此验证码，InterestRead 工作人员不会向你索取验证码。<br>
          若非本人操作，请忽略本邮件，你的账户仍然安全。
        </td></tr>
        <tr><td style="font-size:12px;color:#8a90a6;padding-top:24px;">此邮件由 InterestRead 自动发送，请勿直接回复。</td></tr>
      </table>
    </td></tr>
  </table>
</body>
</html>"""
    message.set_content(text, charset="utf-8")
    message.add_alternative(html, subtype="html", charset="utf-8")
    return message


def send_code(email, code, purpose):
    settings = ConnectSettings()
    if not settings.smtp_enabled:
        raise MailUnavailable
    message = code_message(email, code, purpose, settings.smtp_from_email)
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
        code = generate_code()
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
    digest = token_digest(validate_code(body.code.get_secret_value()))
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
                """, 1, key, token_digest(validate_code(code)))
                if not valid:
                    raise InvalidSession
                return
            value = generate_code()
            await asyncio.to_thread(send_code, email, value, "register")
            await client.set(key, token_digest(value), ex=600)
    except (RedisError, OSError, smtplib.SMTPException, MailUnavailable):
        raise MailUnavailable from None
