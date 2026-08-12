from sqlalchemy import inspect, text

from app.core.config import get_settings
from app.db.base import Base, register_models
from app.db.session import async_session_factory, engine
from app.services.admin_user_service import AdminUserService
from app.services.account_service import AccountService
from app.services.system_setting_service import SystemSettingService

settings = get_settings()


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
    ensure_owner_column("message_logs")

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
        if bootstrap_user:
            await AdminUserService.backfill_owned_resources(db, bootstrap_user.id)
        # 兼容旧 API 和发布窗口内写入的明文凭据，提交前统一加密并保持幂等。
        await AccountService.encrypt_existing_secrets(db)
        # 新增配置采用键值表，启动时幂等补齐，兼容旧数据库和首次部署。
        await SystemSettingService.ensure_defaults(db)
        await db.commit()
