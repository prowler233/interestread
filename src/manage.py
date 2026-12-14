"""账户运维：创建中性用户，或将旧文件个人设置迁入已有账户后清理。"""
import argparse
import asyncio
import json
from getpass import getpass
from pathlib import Path

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.connect_settings import DatabaseSettings
from src.db.database import initialize_database
from src.schemas import AccountCredentials
from src.service.account_service import InvalidSession, UsernameTaken, reset_password
from src.service.settings_service import create_user_with_preferences
from src.service.preference_migration_service import migrate_personal_settings


async def execute(args, credentials=None):
    url = DatabaseSettings().sqlalchemy_url()
    if args.migrate:
        await asyncio.to_thread(initialize_database, url)
    engine = create_async_engine(url, hide_parameters=True)
    try:
        sessions = async_sessionmaker(engine)
        if args.command in ("grant-admin", "revoke-admin"):
            from src.service.admin_service import set_role
            await set_role(sessions, args.username, args.command == "grant-admin")
            print("账户角色已确认，发生变更时需要重新登录。")
        elif args.command == "migrate-personal-settings":
            result = await migrate_personal_settings(sessions, args.username, Path(__file__).resolve().parents[1])
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "migrate-ai-credentials":
            from src.service.credential_migration_service import migrate_ai_credentials
            result = await migrate_ai_credentials(sessions, args.username, Path(__file__).resolve().parents[1])
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "reset-password":
            await reset_password(sessions, credentials)
            print(f"已重置 {credentials.username} 的密码，原有会话已全部撤销。")
        elif args.command == "create-user":
            user, _ = await create_user_with_preferences(sessions, credentials)
            print(f"已创建用户 {user.username}；个人设置采用中性初值，请通过 PUT /api/me/preferences 选择来源和关键词。")
    finally:
        await engine.dispose()


def main():
    parser = argparse.ArgumentParser(description="创建用户、重置密码或迁移旧个人配置。")
    parser.add_argument("command", choices=("create-user", "reset-password", "grant-admin", "revoke-admin",
                                            "migrate-personal-settings", "migrate-ai-credentials"))
    parser.add_argument("--username", required=True)
    parser.add_argument("--password-file", type=Path, help="可选单行密码文件；省略则交互输入，不接受命令行明文密码")
    parser.add_argument("--migrate", action="store_true", help="先应用已有数据库迁移")
    args = parser.parse_args()
    if args.command == "reset-password" and args.password_file:
        parser.error("重置密码请在服务器终端交互输入。")
    if args.command in ("migrate-personal-settings", "migrate-ai-credentials", "grant-admin", "revoke-admin"):
        try:
            asyncio.run(execute(args))
        except ValueError as exc:
            parser.exit(1, str(exc) + "\n")
        return
    try:
        if args.command == "reset-password":
            import sys
            if not sys.stdin.isatty():
                parser.error("请在交互式终端执行密码重置。")
            password = getpass("新密码（12～256 个字符）：")
            if password != getpass("再次输入新密码："):
                parser.exit(2, "两次密码不一致，未修改。\n")
        else:
            password = (args.password_file.read_text(encoding="utf-8-sig").rstrip("\r\n")
                    if args.password_file else getpass("登录密码（至少 12 个字符）："))
        if "\n" in password or "\r" in password:
            raise ValueError("密码文件必须只有一行")
        credentials = AccountCredentials(username=args.username, password=password)
    except (ValueError, ValidationError, OSError):
        parser.exit(2, "无法读取有效凭据：用户名须符合账户规则，密码须为 12～256 字符；未输出原始输入。\n")
    try:
        asyncio.run(execute(args, credentials))
    except UsernameTaken:
        parser.exit(1, "用户名已存在，未覆盖原密码或个人设置。\n")
    except InvalidSession:
        parser.exit(1, "账户不存在或已停用，未修改。\n")


if __name__ == "__main__":
    main()
