"""按用户、服务商和用途隔离的加密凭据，不回退到系统 Key。"""
import json
from cryptography.fernet import Fernet, InvalidToken
from pydantic import SecretStr
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from config.credential_settings import CredentialSettings
from config.llm_settings import load_llm_settings
from src.db.database import now
from src.db.tables import user_credentials, users
from src.contracts.schemas import CredentialRead


class CredentialUnavailable(ValueError):
    """凭据缺失、不可解密或账户已禁用。"""


def cipher():
    try:
        return Fernet(CredentialSettings().encryption_key.get_secret_value().encode("ascii"))
    except (ValueError, UnicodeError):
        raise CredentialUnavailable("服务器尚未配置有效的用户凭据加密主密钥") from None


def validate_provider(purpose, provider):
    catalog = load_llm_settings()
    if purpose == "analysis":
        profile = catalog.providers.get(provider)
        if profile is None or not profile.enabled:
            raise ValueError("服务器未启用此分析服务商")
    elif provider != catalog.search.provider or not catalog.search.enabled:
        raise ValueError("服务器未启用此搜索服务商")


async def save_credential(sessions, owner_id, purpose, provider, body):
    validate_provider(purpose, provider)
    payload = {"user_id": str(owner_id), "purpose": purpose, "provider": provider, "api_key": body.api_key.get_secret_value()}
    encrypted = cipher().encrypt(json.dumps(payload).encode()).decode()
    stamp = now()
    async with sessions.begin() as session:
        await session.execute(insert(user_credentials).values(user_id=owner_id, purpose=purpose,
            provider=provider, encrypted_key=encrypted, updated_at=stamp).on_conflict_do_update(
                index_elements=[user_credentials.c.user_id, user_credentials.c.purpose, user_credentials.c.provider],
                set_={"encrypted_key": encrypted, "updated_at": stamp}))
    return CredentialRead(purpose=purpose, provider=provider, configured=True, updated_at=stamp)


async def list_credentials(sessions, owner_id):
    async with sessions() as session:
        rows = (await session.execute(select(user_credentials.c.purpose, user_credentials.c.provider,
            user_credentials.c.updated_at).where(user_credentials.c.user_id == owner_id).order_by(
                user_credentials.c.purpose, user_credentials.c.provider))).mappings().all()
    return [CredentialRead(**row, configured=True) for row in rows]


async def delete_credential(sessions, owner_id, purpose, provider):
    async with sessions.begin() as session:
        await session.execute(delete(user_credentials).where(user_credentials.c.user_id == owner_id,
            user_credentials.c.purpose == purpose, user_credentials.c.provider == provider))


async def read_credential(sessions, owner_id, purpose, provider):
    """仅业务入口可解密；加密载荷绑定用户、用途和服务商以阻止密文串用。"""
    if owner_id is None:
        raise CredentialUnavailable("个人模型凭据需要用户账户")
    async with sessions() as session:
        encrypted = (await session.execute(select(user_credentials.c.encrypted_key).join(
            users, users.c.id == user_credentials.c.user_id).where(user_credentials.c.user_id == owner_id,
            user_credentials.c.purpose == purpose, user_credentials.c.provider == provider,
            users.c.disabled_at.is_(None)))).scalar_one_or_none()
    if encrypted is None:
        raise CredentialUnavailable(f"请先配置 {provider} 的{'分析' if purpose == 'analysis' else '搜索'} API Key")
    try:
        payload = json.loads(cipher().decrypt(encrypted.encode()))
        if any(payload.get(k) != v for k, v in (("user_id", str(owner_id)), ("purpose", purpose), ("provider", provider))):
            raise ValueError
        return SecretStr(payload["api_key"])
    except (InvalidToken, ValueError, KeyError, TypeError):
        raise CredentialUnavailable("用户凭据无法解密，请检查主密钥或重新保存凭据") from None
