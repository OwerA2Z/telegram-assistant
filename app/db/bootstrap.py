from sqlalchemy import inspect, select, text

from app.core.config import get_settings
from app.db.base import Base, register_models
from app.db.session import async_session_factory, engine
from app.models.account import Account, AccountType
from app.services.account_service import AccountService
from app.services.admin_user_service import AdminUserService
from app.services.system_setting_service import SystemSettingService

settings = get_settings()


async def _backfill_account_api_credentials(db) -> None:
    # 历史版本把 Telethon API 凭据放在全局 .env，这里只在账号未填写时做一次兜底迁移。
    legacy_api_id = settings.TELEGRAM_API_ID
    legacy_api_hash = (settings.TELEGRAM_API_HASH or "").strip()
    if not legacy_api_id or not legacy_api_hash:
        return

    await db.execute(
        text(
            "UPDATE accounts "
            "SET api_id = CASE WHEN api_id IS NULL OR api_id = 0 THEN :api_id ELSE api_id END, "
            "    api_hash = CASE WHEN api_hash IS NULL OR api_hash = '' THEN :api_hash ELSE api_hash END "
            "WHERE account_type = 'user' "
            "AND ((api_id IS NULL OR api_id = 0) OR (api_hash IS NULL OR api_hash = ''))"
        ),
        {"api_id": legacy_api_id, "api_hash": AccountService._encrypt_api_hash(legacy_api_hash)},
    )


async def _backfill_bot_token_account(db, owner_user_id: int | None) -> None:
    # 历史版本把 Bot Token 配在全局 .env，这里在目标管理员尚未拥有 Bot 账号时自动导入一次。
    legacy_bot_token = (settings.BOT_TOKEN or "").strip()
    if not owner_user_id or not legacy_bot_token:
        return

    result = await db.execute(
        select(Account).where(
            Account.owner_user_id == owner_user_id,
            Account.account_type == AccountType.BOT,
        )
    )
    if result.scalar_one_or_none():
        return

    account = await AccountService.create(
        db,
        owner_user_id=owner_user_id,
        account_type=AccountType.BOT,
        name="默认 Bot",
        bot_token=legacy_bot_token,
    )
    account.is_active = True
    await db.flush()


def _ensure_columns(sync_conn) -> None:
    inspector = inspect(sync_conn)
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def ensure_owner_column(table_name: str) -> None:
        if table_name in table_columns and "owner_user_id" not in table_columns[table_name]:
            sync_conn.execute(
                text(
                    f"ALTER TABLE {table_name} "
                    "ADD COLUMN owner_user_id INTEGER"
                )
            )

    ensure_owner_column("accounts")
    ensure_owner_column("groups")
    ensure_owner_column("tasks")
    ensure_owner_column("bot_reply_rules")
    ensure_owner_column("message_logs")

    account_columns = {
        column["name"]: column
        for column in inspector.get_columns("accounts")
    }
    api_hash_column = account_columns.get("api_hash")
    api_hash_column_type = str(api_hash_column.get("type", "")).lower() if api_hash_column else ""
    if api_hash_column and (
        "character varying" in api_hash_column_type or "varchar" in api_hash_column_type
    ):
        sync_conn.execute(text("ALTER TABLE accounts ALTER COLUMN api_hash TYPE TEXT"))

    # 多后台用户模式下，同一个 Telegram 群可能被不同后台用户分别管理，不能继续做全局唯一约束。
    group_constraints = {
        constraint["name"]
        for constraint in inspector.get_unique_constraints("groups")
        if constraint.get("name")
    }
    if "groups_chat_id_key" in group_constraints:
        sync_conn.execute(text("ALTER TABLE groups DROP CONSTRAINT groups_chat_id_key"))


async def prepare_database() -> None:
    # 每次启动都做一次轻量自检，确保新增表和关键列能自动补齐。
    register_models()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.run_sync(_ensure_columns)

    async with async_session_factory() as db:
        bootstrap_user = await AdminUserService.ensure_bootstrap_admin(
            db,
            settings.ADMIN_USERNAME,
            settings.ADMIN_PASSWORD,
        )
        await _backfill_account_api_credentials(db)
        await _backfill_bot_token_account(db, bootstrap_user.id if bootstrap_user else None)
        await AccountService.encrypt_existing_secrets(db)
        # 系统配置采用键值表存储，启动时补齐默认值，避免页面和执行器读取到空配置。
        await SystemSettingService.ensure_defaults(db)
        if bootstrap_user:
            await AdminUserService.backfill_owned_resources(db, bootstrap_user.id)
        await db.commit()
