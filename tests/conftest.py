from pathlib import Path
import pytest

from app.core.config import get_settings
from app.core.secrets_manager import reset_runtime_secrets_cache
from app.services.message_engine import message_engine
from app.services.system_setting_service import SystemSettingService
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import reset_runtime_app_timezone
from app.utils.logger import reset_managed_logging_sinks
from app.workers.playbook_executor import playbook_executor
from app.workers.task_executor import task_executor


@pytest.fixture(autouse=True)
def _isolated_secrets_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """
    为每条测试提供隔离的 SECRETS_FILE_PATH 并清理全部运行态缓存与 db_factory 绑定，
    既保证既有测试零污染仓库根且行为真实，又允许专项测试显式覆盖验证 Fail-Closed。
    """
    secrets_path = tmp_path / ".secrets.json"
    monkeypatch.setenv("SECRETS_FILE_PATH", str(secrets_path))
    get_settings.cache_clear()
    reset_runtime_secrets_cache()
    SystemSettingService.invalidate_all_caches()
    reset_runtime_app_timezone()
    telethon_manager.set_db_factory(None)
    task_executor.set_db_factory(None)
    playbook_executor.set_db_factory(None)
    message_engine.set_db_factory(None)
    task_executor._inflight_leases.clear()
    playbook_executor._inflight_run_leases.clear()
    yield secrets_path
    get_settings.cache_clear()
    reset_runtime_secrets_cache()
    SystemSettingService.invalidate_all_caches()
    reset_runtime_app_timezone()
    reset_managed_logging_sinks()
    telethon_manager.set_db_factory(None)
    task_executor.set_db_factory(None)
    playbook_executor.set_db_factory(None)
    message_engine.set_db_factory(None)
    task_executor._inflight_leases.clear()
    playbook_executor._inflight_run_leases.clear()
