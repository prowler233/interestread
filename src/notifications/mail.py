"""复用服务器的 SMTP 发件配置。"""
import smtplib
import ssl


class MailUnavailable(Exception):
    """邮件通道未启用。"""


def send_message(settings, message):
    if not settings.smtp_enabled:
        raise MailUnavailable
    with smtplib.SMTP_SSL(settings.smtp_host, settings.smtp_port, timeout=settings.smtp_timeout,
                          context=ssl.create_default_context()) as server:
        server.login(settings.smtp_username, settings.smtp_password.get_secret_value())
        server.send_message(message)
