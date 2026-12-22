"""向配置了通知邮箱的任务所有者投递终态通知。"""
import asyncio
import logging
import smtplib
from datetime import timedelta
from email.errors import HeaderParseError
from email.headerregistry import Address
from email.message import EmailMessage

from sqlalchemy import delete, select, update

from src.notifications.settings import MailSettings
from src.db.database import now
from src.db.mysql import insert
from src.db.tables import processing_runs, run_notification_outbox, user_preferences, users
from src.notifications.mail import send_message

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 5
STATUS_LABELS = {"success": "已完成", "partial": "部分完成", "failed": "执行失败", "cancelled": "已取消"}


async def queue_terminal_notification(session, run_id):
    """在任务结案事务内写入通知发件箱；仅通知启用账户的有效邮箱。"""
    run = processing_runs.c
    row = (await session.execute(select(run.status, run.owner_id, run.execution_version)
                                 .where(run.id == run_id))).mappings().one_or_none()
    if row is None or row["owner_id"] is None or row["status"] not in STATUS_LABELS:
        return
    preference = await session.scalar(
        select(user_preferences.c.preferences)
        .join(users, users.c.id == user_preferences.c.user_id)
        .where(user_preferences.c.user_id == row["owner_id"], users.c.disabled_at.is_(None)))
    email = (preference or {}).get("notification_email")
    if not isinstance(email, str) or not email.strip():
        return
    await session.execute(insert(run_notification_outbox).values(
        run_id=run_id, execution_version=row["execution_version"], status=row["status"],
        available_at=now()).on_conflict_do_nothing())


def task_message(row, sender, recipient):
    label = "AI 调查" if row["task_type"] == "agent" else "Workflow 采集"
    outcome = STATUS_LABELS[row["status"]]
    message = EmailMessage()
    message["From"] = sender
    message["To"] = recipient
    message["Subject"] = f"InterestRead · {label}{outcome}"
    message.set_content(
        f"你的 {label}任务{outcome}。\n\n"
        f"任务 ID：{row['run_id']}\n"
        "详情可在 InterestRead 工作台的任务记录中查看。"
    )
    return message


async def deliver_one(sessions, settings):
    """同一条通知由持有行锁的投递者处理，SMTP 失败时保留重试时间。"""
    queue = run_notification_outbox.c
    run = processing_runs.c
    pref = user_preferences.c
    owner = users.c
    async with sessions.begin() as session:
        row = (await session.execute(select(
            run_notification_outbox, run.config_snapshot["execution"]["task_type"].astext.label("task_type"),
            pref.preferences["notification_email"].astext.label("email"), owner.disabled_at,
        ).join(processing_runs, run.id == queue.run_id)
            .join(users, owner.id == run.owner_id)
            .outerjoin(user_preferences, pref.user_id == owner.id)
            .where(queue.available_at <= now())
            .order_by(queue.available_at, queue.run_id, queue.execution_version)
            .with_for_update(of=run_notification_outbox, skip_locked=True).limit(1))).mappings().one_or_none()
        if row is None:
            return False

        key = (queue.run_id == row["run_id"], queue.execution_version == row["execution_version"])
        if row["email"] and row["disabled_at"] is None:
            try:
                recipient = Address(addr_spec=row["email"])
            except (ValueError, HeaderParseError):
                logger.warning("任务通知收件地址无效，任务 %s", row["run_id"])
            else:
                try:
                    await asyncio.to_thread(send_message, settings, task_message(row, settings.smtp_from_email, recipient))
                except (OSError, ValueError, smtplib.SMTPException) as exc:
                    attempts = row["attempts"] + 1
                    logger.warning("任务通知投递失败，任务 %s，第 %d 次尝试，%s",
                                   row["run_id"], attempts, type(exc).__name__)
                    if attempts < MAX_ATTEMPTS:
                        await session.execute(update(run_notification_outbox).where(*key).values(
                            attempts=attempts, available_at=now() + timedelta(seconds=30 * 2 ** (attempts - 1))))
                        return True
        await session.execute(delete(run_notification_outbox).where(*key))
        return True


async def notification_loop(sessions):
    try:
        settings = MailSettings()
    except ValueError:
        logger.warning("任务通知 SMTP 配置无效")
        return
    if not settings.smtp_enabled:
        return
    while True:
        try:
            if await deliver_one(sessions, settings):
                continue
        except Exception as exc:
            logger.warning("任务通知队列处理失败 %s", type(exc).__name__)
        await asyncio.sleep(5)
