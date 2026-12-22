"""后台只公开运维所需的统计与账户状态。管理员权限由服务器终端授予。"""
import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

from sqlalchemy import func, insert, select, update

from src.db.database import now
from src.db.tables import admin_actions, processing_runs as runs, users, user_sessions
from src.accounts.auth import revoke_access
from src.tasks.limits import check_rate

REGISTRATION_FILE = Path(__file__).resolve().parents[2] / "config" / "registration.json"


class ProtectedAccount(Exception):
    """管理账户不能从网页停用或修改。"""


class UnverifiedAccount(Exception):
    """目标用户没有可用的恢复邮箱。"""


def registration_enabled(settings):
    if not settings.registration_enabled:
        return False
    try:
        return json.loads(REGISTRATION_FILE.read_text(encoding="utf-8")) == {"enabled": True}
    except FileNotFoundError:
        return True
    except (OSError, ValueError):
        return False


async def audit(session, actor, target, action):
    await session.execute(insert(admin_actions).values(id=uuid4(), occurred_at=now(),
        actor=actor, target=target, action=action))


async def set_registration(sessions, actor, settings, enabled):
    if enabled and not settings.registration_enabled:
        raise ValueError("服务器未允许开放注册")
    async with sessions.begin() as session:
        from src.db.mysql import transaction_lock
        await transaction_lock(session, 'registration')
        await audit(session, actor, "registration", "open" if enabled else "close")
        with NamedTemporaryFile(mode="w", dir=REGISTRATION_FILE.parent, delete=False) as file:
            json.dump({"enabled": enabled}, file)
        Path(file.name).replace(REGISTRATION_FILE)


async def set_role(sessions, username, enabled):
    async with sessions.begin() as session:
        user = (await session.execute(select(users.c.id, users.c.username, users.c.is_admin).where(
            users.c.username == username.lower(), users.c.disabled_at.is_(None)).with_for_update())).one_or_none()
        if not user:
            raise ValueError("账户不存在或已停用")
        if user.is_admin == enabled:
            return
        await session.execute(update(users).where(users.c.id == user.id).values(is_admin=enabled))
        await revoke_access(session, user.id)
        await audit(session, "服务器终端", user.username, "grant" if enabled else "demote")


async def manage_user(sessions, actor, user_id, action, limits=None):
    async with sessions.begin() as session:
        target = (await session.execute(select(users.c.username, users.c.is_admin, users.c.disabled_at,
                                               users.c.recovery_email.is_not(None).label("verified"))
            .where(users.c.id == user_id).with_for_update())).one_or_none()
        if not target:
            raise LookupError
        if target.is_admin:
            raise ProtectedAccount
        if action == "recovery":
            if target.disabled_at or not target.verified:
                raise UnverifiedAccount
            await check_rate("recovery-user", target.username, 4, 3600)
        if action in ("disable", "enable"):
            await session.execute(update(users).where(users.c.id == user_id)
                .values(disabled_at=now() if action == "disable" else None))
        if action in ("disable", "logout"):
            await revoke_access(session, user_id)
        if action == "quota":
            await session.execute(update(users).where(users.c.id == user_id).values(**limits.model_dump()))
        await audit(session, actor, target.username, action)
        return target.username


async def overview(sessions, settings, limit, offset, query):
    async with sessions() as session:
        counts = dict((await session.execute(select(runs.c.status, func.count())
                      .group_by(runs.c.status))).all())
        total, enabled = (await session.execute(select(func.count(users.c.id),
            func.count().filter(users.c.disabled_at.is_(None))))).one()
        columns = (users.c.id, users.c.username, users.c.created_at, users.c.disabled_at,
                   users.c.is_admin, users.c.active_limit, users.c.daily_limit,
                   users.c.recovery_email.is_not(None).label("verified"))
        accounts = select(*columns)
        matches = total
        if query:
            condition = users.c.username.icontains(query, autoescape=True)
            accounts = accounts.where(condition)
            matches = await session.scalar(select(func.count(users.c.id)).where(condition))
        rows = (await session.execute(accounts.order_by(users.c.created_at.desc(), users.c.id)
                .limit(limit).offset(offset))).mappings().all()
        log = (await session.execute(select(admin_actions).order_by(admin_actions.c.occurred_at.desc())
               .limit(30))).mappings().all()
        recent = (await session.execute(select(runs.c.id, runs.c.status, runs.c.started_at, users.c.username)
            .select_from(runs.outerjoin(users, runs.c.owner_id == users.c.id))
            .order_by(runs.c.started_at.desc()).limit(20))).mappings().all()
        online = await session.scalar(select(func.count(func.distinct(user_sessions.c.user_id)))
                                      .where(user_sessions.c.expires_at > now()))
    return {"items": [dict(r) for r in rows], "total": matches, "accounts": total, "enabled": enabled,
            "signed_in": online, "runs": counts, "recent": [dict(r) for r in recent],
            "audit": [dict(r) for r in log], "registration_enabled": registration_enabled(settings),
            "can_open": settings.registration_enabled, "active_limit": settings.active_runs,
            "daily_limit": settings.daily_runs}
