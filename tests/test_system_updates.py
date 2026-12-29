import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core import config as config_module
from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.task import Task, TaskStatus
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.maintenance_state import MaintenanceState, maintenance_gate
from app.services.message_engine import SendResult
from app.services.system_update_service import SystemUpdateService, UpdaterRequestError
from app.workers.playbook_executor import PlaybookExecutor
from app.workers.task_executor import TaskExecutor

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import host_updater  # noqa: E402
from host_updater import (  # noqa: E402
    CmdResult,
    HostUpdaterEngine,
    UpdaterError,
    create_updater_server,
    sanitize_secrets,
)


def _git_cmd(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_git_repo_pair(tmp_path: Path) -> tuple[Path, Path, str, str]:
    """创建真实本地 bare 远端 + 工作仓（含 .gitignore、Dockerfile、web/Dockerfile 与两版提交）。"""
    bare = tmp_path / "remote.git"
    work = tmp_path / "repo"
    bare.mkdir()
    _git_cmd(bare, "init", "--bare", "-b", "main")
    subprocess.run(["git", "clone", str(bare), str(work)], check=True, capture_output=True, text=True)
    _git_cmd(work, "config", "user.email", "test@example.com")
    _git_cmd(work, "config", "user.name", "Tester")

    (work / ".gitignore").write_text(".env\n.updater/\n", encoding="utf-8")
    (work / ".dockerignore").write_text(".env\n.git\n.updater\nsessions/\n", encoding="utf-8")
    (work / "Dockerfile").write_text("FROM scratch\nCOPY app /app/app\n", encoding="utf-8")
    (work / "web").mkdir()
    (work / "web" / ".dockerignore").write_text("node_modules/\n.env\n", encoding="utf-8")
    (work / "web" / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
    (work / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")
    (work / "docker-compose.prod.yml").write_text("services: {}\n", encoding="utf-8")
    (work / "app.txt").write_text("v1\n", encoding="utf-8")
    _git_cmd(work, "add", ".")
    _git_cmd(work, "commit", "-m", "v1 initial")
    sha1 = _git_cmd(work, "rev-parse", "HEAD")
    _git_cmd(work, "push", "-u", "origin", "main")

    # 在第二个克隆提交 v2 并推送到 bare 远端，保留 work 停在 sha1
    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", str(bare), str(pusher)], check=True, capture_output=True, text=True)
    _git_cmd(pusher, "config", "user.email", "test@example.com")
    _git_cmd(pusher, "config", "user.name", "Tester")
    (pusher / "app.txt").write_text("v2\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "v2 feature")
    sha2 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "push", "origin", "main")

    return work, bare, sha1, sha2


async def _make_api_env(
    monkeypatch,
    *,
    enabled: bool = True,
    allowed_users: str = "superadmin",
    updater_url: str = "",
    channel: str = "branch",
):
    register_models()
    maintenance_gate.reset_for_tests()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    fake_settings = SimpleNamespace(
        ADMIN_USERNAME="superadmin",
        SYSTEM_UPDATE_ENABLED=enabled,
        SYSTEM_UPDATE_ALLOWED_USERS=allowed_users,
        SYSTEM_UPDATE_SOCKET_PATH="/tmp/nonexistent-updater.sock",
        SYSTEM_UPDATE_URL=updater_url,
        SYSTEM_UPDATE_TOKEN="tok_test_12345678901234567890",
        SYSTEM_UPDATE_CHANNEL=channel,
        SYSTEM_UPDATE_BRANCH="main",
        SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=5,
    )
    monkeypatch.setattr("app.core.security.get_settings", lambda: fake_settings)
    monkeypatch.setattr("app.services.system_update_service.get_settings", lambda: fake_settings)

    async with session_factory() as db:
        u_allow = AdminUser(id=1, username="superadmin", password_hash="h1", is_active=True)
        u_normal1 = AdminUser(id=2, username="normal1", password_hash="h2", is_active=True)
        u_normal2 = AdminUser(id=3, username="normal2", password_hash="h3", is_active=True)
        db.add_all([u_allow, u_normal1, u_normal2])
        db.add(
            Account(
                id=1,
                owner_user_id=1,
                name="测试号",
                phone="+8610001",
                session_data="sess",
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
        )
        db.add(Group(id=1, owner_user_id=1, name="测试群", chat_id=-1001, is_active=True))
        await db.commit()

    current_user_holder = {"id": 2}

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    async def override_current_user():
        async with session_factory() as db:
            return await db.get(AdminUser, current_user_holder["id"])

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_current_user
    transport = httpx.ASGITransport(app=app)
    client = httpx.AsyncClient(transport=transport, base_url="http://test")
    return engine, session_factory, client, current_user_holder


@pytest.mark.asyncio
async def test_cr08_admin_identity_protection_and_update_endpoint_permissions(monkeypatch):
    """AC09 / CR-08: 非白名单管理员禁创建/改密/启停白名单账号，受限更新端点显式返 403 而非 404；普通互管与白名单本人回归通过。"""
    engine, _factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=False, allowed_users="superadmin,ops_lead"
    )
    try:
        # 1. 普通管理员 normal1（id=2）尝试抢注白名单用户名 ops_lead -> 403
        user_holder["id"] = 2
        r_create_wl = await client.post(
            "/api/admin-users",
            json={"username": "ops_lead", "password": "Password123!"},
        )
        assert r_create_wl.status_code == 403
        assert r_create_wl.json()["success"] is False

        # 2. 普通管理员尝试改白名单账号 superadmin（id=1）密码 -> 403
        r_pw_wl = await client.put(
            "/api/admin-users/1/password",
            json={"password": "HackedPassword123!"},
        )
        assert r_pw_wl.status_code == 403
        assert r_pw_wl.json()["success"] is False

        # 3. 普通管理员尝试停用白名单账号 superadmin（id=1）-> 403
        r_st_wl = await client.put(
            "/api/admin-users/1/status",
            json={"is_active": False},
        )
        assert r_st_wl.status_code == 403
        assert r_st_wl.json()["success"] is False

        # 4. 普通管理员间互管（创建新普通号、改 normal2 密码、停启 normal2）回归保持通过
        assert (
            await client.post(
                "/api/admin-users",
                json={"username": "normal3", "password": "Password123!"},
            )
        ).json()["success"] is True
        assert (
            await client.put(
                "/api/admin-users/3/password",
                json={"password": "NewPassword123!"},
            )
        ).json()["success"] is True
        assert (
            await client.put(
                "/api/admin-users/3/status",
                json={"is_active": False},
            )
        ).json()["success"] is True

        # 5. 白名单本人改自己密码与创建另一白名单账号通过
        user_holder["id"] = 1
        assert (
            await client.put(
                "/api/admin-users/1/password",
                json={"password": "OwnNewPassword123!"},
            )
        ).json()["success"] is True
        assert (
            await client.post(
                "/api/admin-users",
                json={"username": "ops_lead", "password": "OpsPassword123!"},
            )
        ).json()["success"] is True

        # 6. 非白名单管理员调用全部受限更新接口均显式 403（绝非 404）；/status 只读可访问
        user_holder["id"] = 2
        st = await client.get("/api/system-updates/status")
        assert st.status_code == 200
        assert st.json()["data"]["enabled"] is False
        assert st.json()["data"]["can_update"] is False
        assert st.json()["data"]["latest_job"] is None

        assert (await client.post("/api/system-updates/check")).status_code == 403
        assert (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": "a" * 40, "wait_for_drain": False},
            )
        ).status_code == 403
        assert (await client.post("/api/system-updates/cancel-drain")).status_code == 403
        assert (
            await client.post("/api/system-updates/reset-maintenance", json={"confirm": True})
        ).status_code == 403
        assert (await client.get("/api/system-updates/history")).status_code == 403
        assert (await client.get("/api/system-updates/jobs/upd_123")).status_code == 403
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


def test_cr09_cr10_static_docker_compose_and_dockerfile_isolation():
    """AC09 / CR-09 / CR-10 / CR-C10: 结构化解析并模拟合并 Compose（prod 与 dev override），核验挂载、端口、Dockerfile 与忽略清单。"""
    import yaml

    base_compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    override_compose = yaml.safe_load((REPO_ROOT / "docker-compose.override.yml").read_text(encoding="utf-8"))
    prod_compose = yaml.safe_load((REPO_ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8"))
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    web_dockerignore = (REPO_ROOT / "web" / ".dockerignore").read_text(encoding="utf-8")

    # 模拟 docker compose -f docker-compose.yml -f docker-compose.prod.yml 合并规则
    def _merge_volumes(base_svc: dict, overlay_svc: dict) -> list[str]:
        return list(base_svc.get("volumes") or []) + list(overlay_svc.get("volumes") or [])

    prod_app_vols = _merge_volumes(
        base_compose["services"]["app"], prod_compose["services"].get("app", {})
    )
    prod_targets = {
        v.split(":")[1].rstrip("/")
        for v in prod_app_vols
        if isinstance(v, str) and ":" in v
    }
    assert prod_targets.isdisjoint({"/app", "/app/app", "/app/alembic"})
    assert "/app/sessions" in prod_targets
    assert "/var/run/telegram-updater" in prod_targets
    # 生产合并后 postgres/redis 不暴露宿主机端口
    assert not base_compose["services"]["postgres"].get("ports")
    assert not base_compose["services"]["redis"].get("ports")
    assert not prod_compose["services"].get("postgres", {}).get("ports")
    assert not prod_compose["services"].get("redis", {}).get("ports")

    # 开发 override 合并后保留热更新源码挂载与开发端口
    dev_app_vols = _merge_volumes(
        base_compose["services"]["app"], override_compose["services"].get("app", {})
    )
    assert any(v.endswith(":/app/app") for v in dev_app_vols)
    assert any(v.endswith(":/app/alembic") for v in dev_app_vols)
    assert "15432:5432" in (override_compose["services"]["postgres"].get("ports") or [])
    assert "16379:6379" in (override_compose["services"]["redis"].get("ports") or [])

    # Dockerfile 显式 COPY 且不持久化代理 ENV
    assert "COPY . ." not in dockerfile
    assert "COPY app /app/app" in dockerfile
    assert "COPY alembic /app/alembic" in dockerfile
    assert "ENV HTTP_PROXY" not in dockerfile
    assert "ENV HTTPS_PROXY" not in dockerfile
    assert ".env" in dockerignore and ".git" in dockerignore and ".updater" in dockerignore
    assert "node_modules/" in web_dockerignore and ".env" in web_dockerignore


def test_cr09_cr10_cr13_host_updater_worktree_build_mounts_4point_health_and_uds(tmp_path: Path):
    """AC09 / CR-09 / CR-10 / CR-13: 真 Git 仓库测分支/未跟踪文件/无敏感值标记/挂载双检/构建失败零改动/4项健康验收/脱敏与 Unix Socket 鉴权。"""
    work, _bare, sha1, sha2 = _init_git_repo_pair(tmp_path)
    token = "secret_updater_token_for_testing_123456"

    # 写入无敏感值标记文件：.env 与 .updater/ 应被 .gitignore 忽略不误拒，且严禁出现在临时 worktree 构建上下文中
    (work / ".env").write_text("MARKER_ENV=NON_SENSITIVE_MARKER_ONLY\n", encoding="utf-8")
    (work / ".updater").mkdir(exist_ok=True)
    (work / ".updater" / "state.json").write_text("{}", encoding="utf-8")
    (work / ".updater" / "dummy.sock").write_text("sock", encoding="utf-8")

    # 场景 1：检查挂载拦截（Compose 含 /app/app 或运行中容器含 /app/app 均拒绝）
    def runner_bad_mount(args, cwd=None, timeout=60):
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/app"}]}}}), "")
        return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)

    eng_bad_mount = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token=token,
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_bad_mount,
    )
    ok_iso, err_iso = eng_bad_mount.check_mount_isolation()
    assert ok_iso is False and "/app/app" in (err_iso or "")

    def runner_bad_container_mount(args, cwd=None, timeout=60):
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/alembic"}]}]), "")
        return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)

    eng_bad_ctr = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token=token,
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_bad_container_mount,
    )
    ok_iso2, err_iso2 = eng_bad_ctr.check_mount_isolation()
    assert ok_iso2 is False and "/app/alembic" in (err_iso2 or "")

    # 场景 2：未跟踪源码文件被 --untracked-files=all 拒绝；删除后正常 .env/.updater 不误拒
    untracked = work / "stray_untracked.py"
    untracked.write_text("x = 1\n", encoding="utf-8")
    with pytest.raises(UpdaterError, match="未跟踪"):
        eng_bad_ctr.check_working_tree_clean()
    untracked.unlink()
    eng_bad_ctr.check_working_tree_clean()  # .env 与 .updater/ 存在时不误拒！

    # 场景 3：app 构建成功而 web 构建失败 -> 校验临时构建上下文不含 .env/.updater 标记、临时 worktree 已清理、活目录/旧标签/up 零变动
    seen_docker_cmds: list[list[str]] = []
    worktree_had_env_marker = []
    worktree_paths_seen: list[Path] = []

    def runner_web_build_fail(args, cwd=None, timeout=60):
        if args[0] == "git":
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        seen_docker_cmds.append(list(args))
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/sessions"}]}]), "")
        if args[:2] == ["docker", "build"]:
            ctx_dir = Path(args[-1])
            worktree_paths_seen.append(ctx_dir)
            worktree_had_env_marker.append((ctx_dir / ".env").exists() or (ctx_dir / ".updater").exists())
            if "web" in str(args[args.index("-t") + 1]):
                return CmdResult(1, "", f"npm build failed with Authorization: Bearer {token}")
            return CmdResult(0, "app build ok", "")
        if args[:2] == ["docker", "rmi"]:
            return CmdResult(0, "removed", "")
        return CmdResult(0, "", "")

    eng_fail_build = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token=token,
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_web_build_fail,
    )
    job_fail = eng_fail_build.start_apply(
        job_id="upd_build_fail",
        expected_target_sha=sha2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_fail["status"] == "failed"
    assert job_fail["failed_stage"] == "building"
    assert token not in (job_fail.get("error") or "")
    assert token not in (job_fail.get("log_tail") or "")
    assert worktree_had_env_marker and all(not x for x in worktree_had_env_marker)
    assert all(not p.exists() for p in worktree_paths_seen)
    # 活目录停留在 sha1、旧文件内容仍是 v1、未调 docker tag :latest、未调 docker compose up
    assert _git_cmd(work, "rev-parse", "HEAD") == sha1
    assert (work / "app.txt").read_text(encoding="utf-8") == "v1\n"
    assert not any(c[:2] == ["docker", "tag"] for c in seen_docker_cmds)
    assert not any(c[:2] == ["docker", "compose"] and "up" in c for c in seen_docker_cmds)

    # 场景 4：4 项整站联合健康验收（200/degraded、旧 SHA、web 首页失败、web 反代失败、4项全通）
    def make_health_engine(inspect_sha: str, app_h, web_home, web_h):
        def runner(args, cwd=None, timeout=60):
            if args[:2] == ["docker", "inspect"]:
                return CmdResult(
                    0,
                    json.dumps([{"State": {"Running": True}, "Config": {"Env": [f"APP_GIT_SHA={inspect_sha}"]}}]),
                    "",
                )
            return CmdResult(0, "", "")

        def getter(url, timeout=5.0):
            if url.endswith(":13000/health"):
                return app_h
            if url.endswith(":18080/"):
                return web_home
            return web_h

        return HostUpdaterEngine(
            repo_dir=work,
            branch="main",
            token=token,
            state_file=work / ".updater" / "state.json",
            lock_file=work / ".updater" / "updater.lock",
            health_timeout_seconds=0.1,
            health_poll_interval_seconds=0.02,
            cmd_runner=runner,
            http_getter=getter,
        )

    ok_body = json.dumps({"success": True, "data": {"status": "healthy", "database": "ok", "redis": "ok"}})
    deg_body = json.dumps({"success": True, "data": {"status": "degraded", "database": "ok", "redis": "error"}})

    # 200/degraded -> 失败
    assert make_health_engine(sha2, (200, deg_body), (200, "<!doctype html><html></html>"), (200, ok_body))._verify_4point_health(sha2)[0] is False
    # 旧 SHA -> 失败
    assert make_health_engine(sha1, (200, ok_body), (200, "<!doctype html><html></html>"), (200, ok_body))._verify_4point_health(sha2)[0] is False
    # web 首页异常 -> 失败
    assert make_health_engine(sha2, (200, ok_body), (502, "Bad Gateway"), (200, ok_body))._verify_4point_health(sha2)[0] is False
    # web /health 反代异常 -> 失败
    assert make_health_engine(sha2, (200, ok_body), (200, "<html></html>"), (200, deg_body))._verify_4point_health(sha2)[0] is False
    # 4 项全通 -> 成功
    assert make_health_engine(sha2, (200, ok_body), (200, "<!doctype html><html></html>"), (200, ok_body))._verify_4point_health(sha2)[0] is True

    # 场景 5：脱敏函数校验
    raw_log = "SECRET_KEY=abc123456 https://proxyuser:proxypass@127.0.0.1:7890 Authorization: Bearer mytok12345"
    clean_log = sanitize_secrets(raw_log, ("mytok12345",))
    assert "abc123456" not in clean_log
    assert "proxypass" not in clean_log
    assert "mytok12345" not in clean_log

    # 场景 6：生产禁用 TCP HTTP；真实 Unix Domain Socket 服务鉴权校验（无/错 Token 401，正确 Token 200）
    with pytest.raises(ValueError, match="Unix Domain Socket"):
        create_updater_server(eng_fail_build, listen_http="127.0.0.1:19999", allow_insecure_test_http=False)

    import tempfile

    short_sock_dir = Path(tempfile.mkdtemp(prefix="tgupd_", dir="/tmp"))
    sock_path = short_sock_dir / "u.sock"
    srv = create_updater_server(eng_fail_build, socket_path=sock_path)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        transport = httpx.HTTPTransport(uds=str(sock_path))
        with httpx.Client(transport=transport, base_url="http://updater.local") as hc:
            assert hc.get("/health").status_code == 401
            assert hc.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 401
            ok_resp = hc.get("/health", headers={"Authorization": f"Bearer {token}"})
            assert ok_resp.status_code == 200
            assert ok_resp.json()["mount_isolated"] is True
    finally:
        srv.shutdown()
        srv.server_close()
        import shutil

        shutil.rmtree(short_sock_dir, ignore_errors=True)

    # 场景 7：错误分支与 detached HEAD 均被 check_branch 拒绝；单飞 flock 阻止并发触发
    _git_cmd(work, "checkout", "-b", "other-branch")
    with pytest.raises(UpdaterError, match="不一致"):
        eng_fail_build.check_branch()
    _git_cmd(work, "checkout", "--detach", sha1)
    with pytest.raises(UpdaterError, match="detached HEAD"):
        eng_fail_build.check_branch()
    _git_cmd(work, "checkout", "main")

    import fcntl

    lock_f = open(work / ".updater" / "updater.lock", "a+", encoding="utf-8")
    fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        with pytest.raises(UpdaterError, match="并发") as exc_info:
            eng_fail_build.start_apply(
                job_id="upd_dup", expected_target_sha=sha2, triggered_by="superadmin"
            )
        assert exc_info.value.status_code == 409
    finally:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
        lock_f.close()


@pytest.mark.asyncio
async def test_cr11_atomic_maintenance_drain_test_send_playbook_and_early_return_zero_leak(monkeypatch):
    """AC09 / CR-11: test-send 间隔中排空拦截不强杀；PlaybookExecutor/TaskExecutor 提前返回计数归零；零在途先关门。"""
    engine, session_factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=True, allowed_users="superadmin", updater_url="http://mock-updater"
    )
    user_holder["id"] = 1

    # 1. 验证 PlaybookExecutor.trigger_run 不存在剧本提前返回时计数归零（Round 4 Review 残余风险 #1）
    pb_exec = PlaybookExecutor()
    res_missing = await pb_exec.trigger_run(99999, 1, session_factory)
    assert res_missing is None
    assert maintenance_gate.get_memory_counts()["total"] == 0

    # 2. 验证 TaskExecutor._dispatch_available_items 提前返回（拿不到锁/认领失败）计数归零
    t_exec = TaskExecutor()
    async with session_factory() as db:
        db.add(
            TaskQueueItem(
                id=501,
                owner_user_id=1,
                account_id=1,
                group_id=1,
                status=TaskQueueStatus.PENDING,
                available_at=host_updater.datetime.now(host_updater.timezone.utc),
                message_content=".test",
                messages_json='[{"content":".test","delay_after_min":0,"delay_after_max":0}]',
                random_delay_min=0,
                random_delay_max=0,
                max_retries=0,
                attempts=0,
                max_attempts=1,
            )
        )
        await db.commit()
    monkeypatch.setattr("app.db.session.async_session_factory", session_factory)
    monkeypatch.setattr(t_exec, "acquire_account_lock", lambda _a: asyncio.sleep(0, result=None))
    await t_exec._dispatch_available_items()
    assert maintenance_gate.get_memory_counts()["total"] == 0

    # 3. 验证多消息 test-send 间隔中发起更新：未确认返回 requires_drain_confirm；确认排空后阻塞新请求并等直发完成后再提交更新器
    entered_sleep = asyncio.Event()
    allow_sleep_finish = asyncio.Event()
    submitted_apply_calls: list[dict] = []

    async def fake_send(account, group, content, **kwargs):
        return SendResult(success=True, message_id=1, execution_time_ms=1.0)

    async def fake_sleep(seconds, *events):
        entered_sleep.set()
        await allow_sleep_finish.wait()
        return True

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_lock(account_id, timeout_seconds=0.5):
        yield "tok", asyncio.Event()

    monkeypatch.setattr("app.api.tasks.message_engine.send", fake_send)
    monkeypatch.setattr("app.api.tasks.task_executor._interruptible_sleep", fake_sleep)
    monkeypatch.setattr("app.api.tasks.task_executor.account_send_lock", fake_lock)

    from app.services import system_update_service as sus_mod

    async def fake_request_updater(method, path, *, json_body=None, timeout=10.0):
        if method == "POST" and path == "/apply":
            submitted_apply_calls.append(dict(json_body or {}))
            return {"job": {"job_id": json_body["job_id"], "status": "queued"}}
        if method == "GET" and path.startswith("/jobs/"):
            return {"job": {"job_id": path.split("/")[-1], "status": "building"}}
        return {"status": "ok", "mount_isolated": True}

    monkeypatch.setattr(sus_mod.system_update_service, "_request_updater", fake_request_updater)
    sus_mod.system_update_service.drain_poll_interval_seconds = 0.02

    try:
        test_send_task = asyncio.create_task(
            client.post(
                "/api/tasks/test-send",
                json={
                    "account_id": 1,
                    "group_id": 1,
                    "messages": [
                        {"content": ".m1", "delay_after_min": 5, "delay_after_max": 5},
                        {"content": ".m2", "delay_after_min": 0, "delay_after_max": 0},
                    ],
                },
            )
        )
        await asyncio.wait_for(entered_sleep.wait(), timeout=2.0)

        # 未确认排空 -> 返回 requires_drain_confirm 且 direct_send == 1，不提交更新器
        r_ask = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "b" * 40, "wait_for_drain": False},
        )
        assert r_ask.json()["success"] is True
        assert r_ask.json()["data"]["requires_drain_confirm"] is True
        assert r_ask.json()["data"]["in_flight_counts"]["direct_send"] == 1
        assert len(submitted_apply_calls) == 0

        # 确认排空 -> 进入 draining，阻断新的 test-send，但原 test-send 未被强杀且未提前提交更新器
        r_drain = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "b" * 40, "wait_for_drain": True},
        )
        assert r_drain.json()["data"]["status"] == "draining"
        assert len(submitted_apply_calls) == 0

        r_blocked_send = await client.post(
            "/api/tasks/test-send",
            json={"account_id": 1, "group_id": 1, "message_content": ".blocked"},
        )
        assert r_blocked_send.json()["success"] is False
        assert "维护" in r_blocked_send.json()["message"]

        # 放行原 test-send 完成 -> 自动排空归零并向更新器提交 /apply！
        allow_sleep_finish.set()
        ts_resp = await asyncio.wait_for(test_send_task, timeout=2.0)
        assert ts_resp.json()["success"] is True

        for _ in range(50):
            if submitted_apply_calls:
                break
            await asyncio.sleep(0.02)
        assert len(submitted_apply_calls) == 1
        assert submitted_apply_calls[0]["expected_target_sha"] == "b" * 40
    finally:
        await sus_mod.system_update_service.shutdown()
        maintenance_gate.reset_for_tests()
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr12_unknown_state_fail_closed_cancel_mutex_and_startup_instance_distinction(monkeypatch):
    """AC09 / CR-12: 受理丢响应保持 update_unknown、轮询断连不放行、切换前构建失败自动恢复、新旧实例启动区分与人工复位。"""
    maintenance_gate.reset_for_tests()
    svc = SystemUpdateService()
    svc.poll_interval_seconds = 0.02

    fake_settings = SimpleNamespace(
        ADMIN_USERNAME="superadmin",
        SYSTEM_UPDATE_ENABLED=True,
        SYSTEM_UPDATE_ALLOWED_USERS="superadmin",
        SYSTEM_UPDATE_SOCKET_PATH="/tmp/x.sock",
        SYSTEM_UPDATE_URL="http://mock",
        SYSTEM_UPDATE_TOKEN="tok_test_12345678901234567890",
        SYSTEM_UPDATE_CHANNEL="branch",
        SYSTEM_UPDATE_BRANCH="main",
        SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=5,
    )
    monkeypatch.setattr("app.services.system_update_service.get_settings", lambda: fake_settings)

    target_sha = "c" * 40
    old_sha = "d" * 40
    monkeypatch.setattr("app.services.system_update_service.get_app_git_sha", lambda: old_sha)

    # 1. 提交 /apply 响应丢失（通信 unknown）-> 进入 update_unknown（保持阻断！）；轮询一次中断不放行；随后确认 building 失败才自动回 idle
    poll_sequence = [
        UpdaterRequestError("read timeout", kind="unknown"),
        {"job": {"job_id": None, "status": "building", "failed_stage": None}},
        {"job": {"job_id": None, "status": "failed", "failed_stage": "building"}},
    ]
    seen_job_ids: list[str] = []

    async def fake_req(method, path, *, json_body=None, timeout=10.0):
        if method == "POST" and path == "/apply":
            seen_job_ids.append(json_body["job_id"])
            raise UpdaterRequestError("response lost", kind="unknown")
        if method == "GET" and path.startswith("/jobs/"):
            nxt = poll_sequence.pop(0) if poll_sequence else {"job": {"status": "failed", "failed_stage": "building"}}
            if isinstance(nxt, Exception):
                raise nxt
            return nxt
        return {}

    monkeypatch.setattr(svc, "_request_updater", fake_req)

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)

    try:
        admin = AdminUser(id=1, username="superadmin", password_hash="h", is_active=True)
        async with factory() as db:
            res = await svc.apply_update(
                db, admin, expected_target_sha=target_sha, wait_for_drain=True, db_factory=factory
            )
        assert res["unknown_submission"] is True
        assert maintenance_gate.state == MaintenanceState.UPDATE_UNKNOWN
        # update_unknown 期间 cancel-drain 必被拒
        ok_cancel, _ = await svc.cancel_drain()
        assert ok_cancel is False

        # 等待后台对账确认 building 失败 -> 自动恢复 idle
        for _ in range(50):
            if maintenance_gate.state == MaintenanceState.IDLE:
                break
            await asyncio.sleep(0.02)
        assert maintenance_gate.state == MaintenanceState.IDLE

        # 2. 启动核查区分新实例（current_sha == to_sha -> idle）vs 旧实例（current_sha != to_sha -> update_unknown）vs 查询超时（Fail-Closed update_unknown）
        async def req_switching(method, path, *, json_body=None, timeout=10.0):
            return {"job": {"job_id": "upd_sw", "status": "switching", "to_sha": target_sha}}

        monkeypatch.setattr(svc, "_request_updater", req_switching)
        # 新容器
        monkeypatch.setattr("app.services.system_update_service.get_app_git_sha", lambda: target_sha)
        await svc.reconcile_startup_maintenance()
        assert maintenance_gate.state == MaintenanceState.IDLE

        # 旧容器重启于 switching/building 期
        monkeypatch.setattr("app.services.system_update_service.get_app_git_sha", lambda: old_sha)
        await svc.reconcile_startup_maintenance()
        assert maintenance_gate.state == MaintenanceState.UPDATE_UNKNOWN
        await svc.shutdown()

        # 人工复位需 confirm=True
        ok_r0, _ = await svc.reset_maintenance(confirm=False)
        assert ok_r0 is False and maintenance_gate.state == MaintenanceState.UPDATE_UNKNOWN
        ok_r1, _ = await svc.reset_maintenance(confirm=True)
        assert ok_r1 is True and maintenance_gate.state == MaintenanceState.IDLE

        # 启动查询超时 -> Fail-Closed update_unknown（Round 4 Review 残余风险 #2）
        async def req_timeout(method, path, *, json_body=None, timeout=10.0):
            raise UpdaterRequestError("timeout", kind="unknown")

        monkeypatch.setattr(svc, "_request_updater", req_timeout)
        await svc.reconcile_startup_maintenance()
        assert maintenance_gate.state == MaintenanceState.UPDATE_UNKNOWN
    finally:
        await svc.shutdown()
        maintenance_gate.reset_for_tests()
        await engine.dispose()


def test_cr_c07_c08_host_updater_fail_closed_inspect_target_worktree_and_early_job_reg(tmp_path: Path):
    """CR-C07 / CR-C08: inspect 非零/空列表必拒；目标 worktree 含源码挂载或 COPY . . 在切换前拦截；start_apply 先写 state.json 再慢 git。"""
    work, bare, sha1, sha2 = _init_git_repo_pair(tmp_path)
    token = "tok_c07_c08_secret_9876543210"
    state_file = work / ".updater" / "state.json"

    # 1. docker inspect 非零返回 -> Fail-Closed 拒绝
    def runner_inspect_err(args, cwd=None, timeout=60):
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(1, "", "Error: No such object: telegram_app")
        return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)

    eng_err = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token=token,
        state_file=state_file,
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_inspect_err,
    )
    ok_e, msg_e = eng_err.check_mount_isolation()
    assert ok_e is False and "无法检查运行中容器" in (msg_e or "")

    # 2. docker inspect 返回空列表 [] -> Fail-Closed 拒绝
    def runner_inspect_empty(args, cwd=None, timeout=60):
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, "[]", "")
        return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)

    eng_empty = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token=token,
        state_file=state_file,
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_inspect_empty,
    )
    ok_em, msg_em = eng_empty.check_mount_isolation()
    assert ok_em is False and "为空" in (msg_em or "")

    # 3. CR-C07：旧目录隔离通过，但目标 worktree 的生产 Compose 合并配置引入 /app/app -> 切换标签前拒绝！
    compose_cwds: list[str] = []
    saw_tag_or_up: list[list[str]] = []

    def runner_target_bad_compose(args, cwd=None, timeout=60):
        if args[0] == "git":
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "compose"] and "config" in args:
            compose_cwds.append(str(cwd))
            if cwd and str(cwd) != str(work):
                return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/app"}]}}}), "")
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/sessions"}]}]), "")
        if args[:2] in (["docker", "tag"], ["docker", "compose"]):
            saw_tag_or_up.append(list(args))
        return CmdResult(0, "", "")

    eng_target_bad = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token=token,
        state_file=state_file,
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_target_bad_compose,
    )
    job_tbad = eng_target_bad.start_apply(
        job_id="upd_target_bad_compose",
        expected_target_sha=sha2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_tbad["status"] == "failed"
    assert job_tbad["failed_stage"] == "building"
    assert "目标版本生产 Compose" in (job_tbad.get("error") or "")
    assert any(c != str(work) for c in compose_cwds)
    assert saw_tag_or_up == []
    assert _git_cmd(work, "rev-parse", "HEAD") == sha1

    # 4. CR-C08：start_apply 先持久化登记 job 到 state.json，再执行任何 git 慢操作
    job_persisted_before_first_git: list[bool] = []

    def runner_check_early_reg(args, cwd=None, timeout=60):
        if args[0] == "git":
            if not job_persisted_before_first_git:
                st_raw = json.loads(state_file.read_text(encoding="utf-8")) if state_file.exists() else {}
                cur_j = st_raw.get("current_job") or {}
                job_persisted_before_first_git.append(cur_j.get("job_id") == "upd_early_reg")
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}), "")
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/sessions"}]}]), "")
        return CmdResult(1, "", "stop at build")

    eng_early = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token=token,
        state_file=state_file,
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_check_early_reg,
    )
    eng_early.start_apply(
        job_id="upd_early_reg",
        expected_target_sha=sha2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_persisted_before_first_git == [True]


def test_cr_c07_real_envless_target_worktree_compose_config_reaches_build_and_rejects_bad_mount(
    tmp_path: Path,
):
    """CR-C07: 不 mock `docker compose config`；实跑真实仓库带 `env_file: .env` 的 Compose 于无 `.env` 目标 worktree，验证 `--no-env-resolution` 通过并进入 build，且真实坏挂载被拒绝。"""
    import shutil

    if shutil.which("docker") is None:
        pytest.skip("docker CLI not available")

    repo_root = Path(__file__).resolve().parent.parent
    real_compose = (repo_root / "docker-compose.yml").read_text(encoding="utf-8")
    real_prod = (repo_root / "docker-compose.prod.yml").read_text(encoding="utf-8")
    real_dockerfile = (repo_root / "Dockerfile").read_text(encoding="utf-8")
    real_web_df = (repo_root / "web" / "Dockerfile").read_text(encoding="utf-8")
    real_ignore = (repo_root / ".dockerignore").read_text(encoding="utf-8")
    real_web_ignore = (repo_root / "web" / ".dockerignore").read_text(encoding="utf-8")

    bare = tmp_path / "remote_real.git"
    work = tmp_path / "repo_real"
    bare.mkdir()
    _git_cmd(bare, "init", "--bare", "-b", "main")
    subprocess.run(["git", "clone", str(bare), str(work)], check=True, capture_output=True, text=True)
    _git_cmd(work, "config", "user.email", "test@example.com")
    _git_cmd(work, "config", "user.name", "Tester")

    (work / ".gitignore").write_text(".env\n.updater/\n", encoding="utf-8")
    (work / ".dockerignore").write_text(real_ignore, encoding="utf-8")
    (work / "Dockerfile").write_text(real_dockerfile, encoding="utf-8")
    (work / "web").mkdir()
    (work / "web" / ".dockerignore").write_text(real_web_ignore, encoding="utf-8")
    (work / "web" / "Dockerfile").write_text(real_web_df, encoding="utf-8")
    (work / "docker-compose.yml").write_text(real_compose, encoding="utf-8")
    (work / "docker-compose.prod.yml").write_text(real_prod, encoding="utf-8")
    (work / "ver.txt").write_text("v1\n", encoding="utf-8")
    _git_cmd(work, "add", ".")
    _git_cmd(work, "commit", "-m", "v1 real compose")
    sha1 = _git_cmd(work, "rev-parse", "HEAD")
    _git_cmd(work, "push", "-u", "origin", "main")

    # 活目录存在真实部署 .env（被 .gitignore 忽略，绝不出现在临时目标 worktree 中！）
    (work / ".env").write_text("SECRET_KEY=prod-only-secret\n", encoding="utf-8")
    (work / ".updater").mkdir(exist_ok=True)

    # 远端推送合规 v2（仍包含真实 `env_file: .env` 的 docker-compose.yml）
    pusher = tmp_path / "pusher_real"
    subprocess.run(["git", "clone", str(bare), str(pusher)], check=True, capture_output=True, text=True)
    _git_cmd(pusher, "config", "user.email", "test@example.com")
    _git_cmd(pusher, "config", "user.name", "Tester")
    (pusher / "ver.txt").write_text("v2\n", encoding="utf-8")
    _git_cmd(pusher, "add", "ver.txt")
    _git_cmd(pusher, "commit", "-m", "v2 compliant compose")
    sha2 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "push", "origin", "main")

    compose_cmds: list[tuple[str, list[str]]] = []
    reached_build_cwds: list[str] = []
    worktree_had_env: list[bool] = []

    def real_compose_runner(args, cwd=None, timeout=60):
        # 1. git 与 docker compose config 全部走真实命令行（不 mock！）
        if args[0] == "git":
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "compose"] and "config" in args:
            compose_cmds.append((str(cwd), list(args)))
            if cwd and str(cwd) != str(work):
                worktree_had_env.append((Path(cwd) / ".env").exists())
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        # 2. docker inspect 返回合规挂载；docker build 记录已成功越过目标 Compose 校验进入构建并主动停下
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/sessions"}]}]), "")
        if args[:2] == ["docker", "build"]:
            reached_build_cwds.append(str(cwd))
            return CmdResult(1, "", "stop after verifying build reached")
        return CmdResult(0, "", "")

    state_file = work / ".updater" / "state.json"
    eng_ok = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token="tok_real_compose_1234567890",
        state_file=state_file,
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=real_compose_runner,
    )
    job_v2 = eng_ok.start_apply(
        job_id="upd_real_envless_ok",
        expected_target_sha=sha2,
        triggered_by="superadmin",
        run_sync=True,
    )
    # 关键断言：活目录校验走真实 .env（不含 --no-env-resolution），无 .env 的目标 worktree 走 --no-env-resolution 真实解析成功并成功进入 docker build！
    assert any(c == str(work) and "--no-env-resolution" not in a for c, a in compose_cmds)
    assert any(c != str(work) and "--no-env-resolution" in a for c, a in compose_cmds)
    assert worktree_had_env == [False]
    assert len(reached_build_cwds) == 1
    assert "stop after verifying build reached" in (job_v2.get("error") or "")

    # 再推送一个带坏源码挂载 /app/app 的 v3，不 mock docker compose config -> 真实解析直接拦截且绝不进入 docker build！
    bad_prod = real_prod + "\n    volumes:\n      - ./app:/app/app\n"
    (pusher / "docker-compose.prod.yml").write_text(
        real_prod.replace('      - "13000:8000"', '      - "13000:8000"\n    volumes:\n      - ./app:/app/app'),
        encoding="utf-8",
    )
    _git_cmd(pusher, "add", "docker-compose.prod.yml")
    _git_cmd(pusher, "commit", "-m", "v3 bad mount")
    sha3 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "push", "origin", "main")

    reached_build_cwds.clear()
    job_v3 = eng_ok.start_apply(
        job_id="upd_real_envless_bad_mount",
        expected_target_sha=sha3,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_v3["status"] == "failed"
    assert job_v3["failed_stage"] == "building"
    assert "/app/app" in (job_v3.get("error") or "")
    assert reached_build_cwds == []
    assert _git_cmd(work, "rev-parse", "HEAD") == sha1


def test_legacy_compose_fallback_without_no_env_resolution_and_isolated_placeholder_env(tmp_path: Path):
    """兼容低版本 Docker Compose（< v2.35.0）：不支持 `--no-env-resolution` 时安全回退，且绝不污染 worktree 或削弱 Fail-Closed。"""
    work, _bare, _sha1, _sha2 = _init_git_repo_pair(tmp_path)
    (work / ".env").write_text("SECRET_KEY=host-live-secret-never-copy\n", encoding="utf-8")

    target_dir = tmp_path / "envless_target"
    target_dir.mkdir()
    (target_dir / "docker-compose.yml").write_text(
        "services:\n  app:\n    image: alpine\n    env_file:\n      - .env\n",
        encoding="utf-8",
    )
    (target_dir / "docker-compose.prod.yml").write_text(
        "services:\n  app:\n    restart: unless-stopped\n",
        encoding="utf-8",
    )
    (target_dir / "app_code.py").write_text("print('keep isolated')\n", encoding="utf-8")

    # 1. 低版本不支持 --no-env-resolution，但目标目录直接 --no-interpolate 成功
    calls_direct: list[tuple[str, list[str]]] = []

    def runner_direct_fallback(args, cwd=None, timeout=60):
        calls_direct.append((str(cwd), list(args)))
        if "--no-env-resolution" in args:
            return CmdResult(1, "", "unknown flag: --no-env-resolution")
        assert "--no-interpolate" in args
        return CmdResult(
            0,
            json.dumps(
                {
                    "services": {
                        "app": {
                            "volumes": [
                                {"source": "sessions_data", "target": "/app/sessions"},
                                {"source": "./.updater", "target": "/var/run/telegram-updater"},
                            ]
                        }
                    }
                }
            ),
            "",
        )

    eng_direct = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_legacy_direct_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_direct_fallback,
    )
    ok_d, err_d = eng_direct.check_mount_isolation(
        compose_dir=target_dir,
        check_running_container=False,
        allow_no_env_resolution=True,
    )
    assert ok_d is True and err_d is None
    assert len(calls_direct) == 2
    assert "--no-env-resolution" in calls_direct[0][1] and "--no-interpolate" in calls_direct[0][1]
    assert "--no-env-resolution" not in calls_direct[1][1] and "--no-interpolate" in calls_direct[1][1]
    assert calls_direct[1][0] == str(target_dir)
    assert not (target_dir / ".env").exists()

    # 2. 低版本不支持 --no-env-resolution，且目标目录 --no-interpolate 报缺 .env -> 二次回退至独立临时目录（0 字节 .env）
    calls_placeholder: list[tuple[str, list[str]]] = []
    temp_dir_snapshots: list[dict[str, object]] = []

    def runner_placeholder_fallback(args, cwd=None, timeout=60):
        calls_placeholder.append((str(cwd), list(args)))
        if "--no-env-resolution" in args:
            return CmdResult(1, "", "unknown flag: --no-env-resolution")
        cwd_path = Path(str(cwd))
        if cwd_path == target_dir:
            return CmdResult(
                1,
                "",
                f"env file {target_dir / '.env'} not found: stat {target_dir / '.env'}: no such file or directory",
            )
        # 二次回退应在独立临时目录执行，仅包含 COMPOSE_PROD_FILES 与 0 字节空 .env
        env_file = cwd_path / ".env"
        temp_dir_snapshots.append(
            {
                "cwd": str(cwd_path),
                "files": sorted(p.name for p in cwd_path.iterdir()),
                "env_bytes": env_file.read_bytes() if env_file.exists() else None,
            }
        )
        return CmdResult(
            0,
            json.dumps({"services": {"app": {"volumes": [{"target": "/app/sessions"}]}}}),
            "",
        )

    eng_ph = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_legacy_placeholder_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_placeholder_fallback,
    )
    ok_ph, err_ph = eng_ph.check_mount_isolation(
        compose_dir=target_dir,
        check_running_container=False,
        allow_no_env_resolution=True,
    )
    assert ok_ph is True and err_ph is None
    assert len(calls_placeholder) == 3
    assert len(temp_dir_snapshots) == 1
    snap = temp_dir_snapshots[0]
    assert snap["cwd"] != str(target_dir)
    assert snap["files"] == [".env", "docker-compose.prod.yml", "docker-compose.yml"]
    assert snap["env_bytes"] == b""
    assert not Path(str(snap["cwd"])).exists()  # 独立临时目录退出即销毁
    assert not (target_dir / ".env").exists()  # 目标 worktree 绝不写入 .env

    # 3. 非兼容性错误（如 YAML 语法错误）严格 Fail-Closed，不误触发二次临时占位回退
    yaml_err_calls: list[tuple[str, list[str]]] = []

    def runner_yaml_error(args, cwd=None, timeout=60):
        yaml_err_calls.append((str(cwd), list(args)))
        if "--no-env-resolution" in args:
            return CmdResult(1, "", "unknown flag: --no-env-resolution")
        return CmdResult(1, "", "validating docker-compose.yml: yaml: line 4: did not find expected key")

    eng_yaml = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_yaml_err_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_yaml_error,
    )
    ok_y, err_y = eng_yaml.check_mount_isolation(
        compose_dir=target_dir,
        check_running_container=False,
        allow_no_env_resolution=True,
    )
    assert ok_y is False and "无法解析生产 Compose 合并配置" in (err_y or "")
    assert len(yaml_err_calls) == 2

    # 3b. 首条现代命令（未报不支持 --no-env-resolution）即使报缺 .env，也不得触发临时占位回退
    primary_missing_env_calls: list[tuple[str, list[str]]] = []

    def runner_primary_missing_env(args, cwd=None, timeout=60):
        primary_missing_env_calls.append((str(cwd), list(args)))
        return CmdResult(
            1,
            "",
            f"env file {target_dir / '.env'} not found: stat {target_dir / '.env'}: no such file or directory",
        )

    eng_prim_env = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_prim_env_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_primary_missing_env,
    )
    ok_pe, err_pe = eng_prim_env.check_mount_isolation(
        compose_dir=target_dir,
        check_running_container=False,
        allow_no_env_resolution=True,
    )
    assert ok_pe is False and "无法解析生产 Compose 合并配置" in (err_pe or "")
    assert len(primary_missing_env_calls) == 1

    # 3c. 旧版回退后若缺失的是非确切 `.env`（如 .env.prod / custom.env / sub/.env），也不得触发空 .env 占位回退
    for other_env_err in (
        f"env file {target_dir / '.env.prod'} not found: no such file or directory",
        f"env file {target_dir / 'custom.env'} not found: no such file or directory",
        f"env file {target_dir / 'sub' / '.env'} not found: no such file or directory",
    ):
        other_env_calls: list[tuple[str, list[str]]] = []

        def runner_other_env_missing(args, cwd=None, timeout=60, _err=other_env_err):
            other_env_calls.append((str(cwd), list(args)))
            if "--no-env-resolution" in args:
                return CmdResult(1, "", "unknown flag: --no-env-resolution")
            return CmdResult(1, "", _err)

        eng_other_env = HostUpdaterEngine(
            repo_dir=work,
            branch="main",
            token="tok_other_env_1234567890",
            state_file=work / ".updater" / "state.json",
            lock_file=work / ".updater" / "updater.lock",
            cmd_runner=runner_other_env_missing,
        )
        ok_oe, err_oe = eng_other_env.check_mount_isolation(
            compose_dir=target_dir,
            check_running_container=False,
            allow_no_env_resolution=True,
        )
        assert ok_oe is False and "无法解析生产 Compose 合并配置" in (err_oe or "")
        assert len(other_env_calls) == 2

    # 4. 活目录（allow_no_env_resolution=False）保持原命令不变，不附带 --no-env-resolution / --no-interpolate 且不回退
    live_calls: list[list[str]] = []

    def runner_live_missing_env(args, cwd=None, timeout=60):
        live_calls.append(list(args))
        return CmdResult(1, "", "env file /repo/.env not found: no such file or directory")

    eng_live = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_live_strict_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_live_missing_env,
    )
    ok_l, err_l = eng_live.check_mount_isolation(check_running_container=False)
    assert ok_l is False and "无法解析生产 Compose 合并配置" in (err_l or "")
    assert len(live_calls) == 1
    assert "--no-env-resolution" not in live_calls[0]
    assert "--no-interpolate" not in live_calls[0]

    # 5. 目标目录 compose 文件指向目录外符号链接 -> 严格拒绝，绝不跨目录拷贝
    symlink_dir = tmp_path / "symlink_target"
    symlink_dir.mkdir()
    outside_secret = tmp_path / "outside.yml"
    outside_secret.write_text("services: {}\n", encoding="utf-8")
    (symlink_dir / "docker-compose.yml").symlink_to(outside_secret)
    (symlink_dir / "docker-compose.prod.yml").write_text("services: {}\n", encoding="utf-8")

    def runner_force_placeholder(args, cwd=None, timeout=60):
        if "--no-env-resolution" in args:
            return CmdResult(1, "", "unknown flag: --no-env-resolution")
        return CmdResult(1, "", f"env file {symlink_dir / '.env'} not found: no such file or directory")

    eng_sym = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_symlink_reject_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=runner_force_placeholder,
    )
    ok_s, err_s = eng_sym.check_mount_isolation(
        compose_dir=symlink_dir,
        check_running_container=False,
        allow_no_env_resolution=True,
    )
    assert ok_s is False and "非法" in (err_s or "")


def test_mount_isolation_hardening_variables_single_segment_and_path_traversal(tmp_path: Path):
    """挂载隔离边界加固：单段匿名挂载、空/非绝对路径、路径穿越、子路径挂载与各类未展开变量均可靠拦截。"""
    work, _bare, _sha1, _sha2 = _init_git_repo_pair(tmp_path)

    def _check_volumes(volumes_payload, *, allow_no_env: bool = True):
        def _runner(args, cwd=None, timeout=60):
            return CmdResult(0, json.dumps({"services": {"app": {"volumes": volumes_payload}}}), "")

        eng = HostUpdaterEngine(
            repo_dir=work,
            branch="main",
            token="tok_hardening_1234567890",
            state_file=work / ".updater" / "state.json",
            lock_file=work / ".updater" / "updater.lock",
            cmd_runner=_runner,
        )
        return eng.check_mount_isolation(
            compose_dir=work,
            check_running_container=False,
            allow_no_env_resolution=allow_no_env,
        )

    # 正常生产配置通过
    ok_good, err_good = _check_volumes(
        [
            {"source": "sessions_data", "target": "/app/sessions"},
            {"source": "./.updater", "target": "/var/run/telegram-updater"},
        ]
    )
    assert ok_good is True and err_good is None

    # 违规挂载与绕过尝试全部拦截
    bad_cases = [
        (["/app"], "源码挂载目标"),
        (["/app/app"], "源码挂载目标"),
        (["/app/alembic"], "源码挂载目标"),
        (["./app:/app/./app"], "源码挂载目标"),
        (["./app:/app//app/"], "源码挂载目标"),
        (["./app:/app/foo/../app"], "源码挂载目标"),
        ([{"source": "./app/main.py", "target": "/app/app/main.py"}], "源码挂载目标"),
        ([{"source": "./alembic/versions", "target": "/app/alembic/versions"}], "源码挂载目标"),
        ([{"target": ""}], "无效挂载目标"),
        ([""], "无效挂载目标"),
        ([{"source": "x", "target": "ro"}], "无效挂载目标"),
        ("not-a-list", "格式异常"),
        ([123], "无法识别"),
        (["./app:${APP_MOUNT}"], "未展开变量"),
        (["./app:${APP_MOUNT:-/tmp/safe}"], "未展开变量"),
        (["${EVIL_SPEC}"], "未展开变量"),
        ([{"source": "./app", "target": "${APP_MOUNT:-/tmp/safe}"}], "未展开变量"),
        ([{"source": "${SRC_AND_TARGET}", "target": "ro"}], "未展开变量"),
        ([{"source": "${MY_DATA_DIR:-./data}", "target": "/app/sessions"}], "未展开变量"),
    ]
    for payload, expected_keyword in bad_cases:
        ok, err = _check_volumes(payload, allow_no_env=True)
        assert ok is False, f"expected reject for {payload!r}, got ok=True"
        assert expected_keyword in (err or ""), f"unexpected error for {payload!r}: {err!r}"


def test_real_compose_legacy_fallback_and_variable_placeholder_blocking(tmp_path: Path):
    """实跑真实 `docker compose`：模拟低版本无 `--no-env-resolution` 触发隔离空 `.env` 回退，验证正常放行、坏挂载与变量占位（含默认值/源变量）全部拦截。"""
    import shutil

    if shutil.which("docker") is None:
        pytest.skip("docker CLI not available")

    repo_root = Path(__file__).resolve().parent.parent
    real_compose = (repo_root / "docker-compose.yml").read_text(encoding="utf-8")
    real_prod = (repo_root / "docker-compose.prod.yml").read_text(encoding="utf-8")
    real_dockerfile = (repo_root / "Dockerfile").read_text(encoding="utf-8")
    real_web_df = (repo_root / "web" / "Dockerfile").read_text(encoding="utf-8")
    real_ignore = (repo_root / ".dockerignore").read_text(encoding="utf-8")
    real_web_ignore = (repo_root / "web" / ".dockerignore").read_text(encoding="utf-8")

    bare = tmp_path / "remote_legacy.git"
    work = tmp_path / "repo_legacy"
    bare.mkdir()
    _git_cmd(bare, "init", "--bare", "-b", "main")
    subprocess.run(["git", "clone", str(bare), str(work)], check=True, capture_output=True, text=True)
    _git_cmd(work, "config", "user.email", "test@example.com")
    _git_cmd(work, "config", "user.name", "Tester")

    (work / ".gitignore").write_text(".env\n.updater/\n", encoding="utf-8")
    (work / ".dockerignore").write_text(real_ignore, encoding="utf-8")
    (work / "Dockerfile").write_text(real_dockerfile, encoding="utf-8")
    (work / "web").mkdir()
    (work / "web" / ".dockerignore").write_text(real_web_ignore, encoding="utf-8")
    (work / "web" / "Dockerfile").write_text(real_web_df, encoding="utf-8")
    (work / "docker-compose.yml").write_text(real_compose, encoding="utf-8")
    (work / "docker-compose.prod.yml").write_text(real_prod, encoding="utf-8")
    (work / "ver.txt").write_text("v1\n", encoding="utf-8")
    _git_cmd(work, "add", ".")
    _git_cmd(work, "commit", "-m", "v1 real compose")
    _git_cmd(work, "push", "-u", "origin", "main")
    (work / ".env").write_text("SECRET_KEY=host-only-secret-value\n", encoding="utf-8")
    (work / ".updater").mkdir(exist_ok=True)

    pusher = tmp_path / "pusher_legacy"
    subprocess.run(["git", "clone", str(bare), str(pusher)], check=True, capture_output=True, text=True)
    _git_cmd(pusher, "config", "user.email", "test@example.com")
    _git_cmd(pusher, "config", "user.name", "Tester")
    (pusher / "ver.txt").write_text("v2\n", encoding="utf-8")
    _git_cmd(pusher, "add", "ver.txt")
    _git_cmd(pusher, "commit", "-m", "v2 compliant")
    sha2 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "push", "origin", "main")

    fallback_temp_cwds: list[str] = []
    reached_build_cwds: list[str] = []
    worktree_env_seen: list[bool] = []

    def legacy_real_compose_runner(args, cwd=None, timeout=60):
        if args[0] == "git":
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "compose"] and "config" in args:
            # 1) 模拟低版本 Docker Compose（< v2.35.0）不支持 --no-env-resolution
            if "--no-env-resolution" in args:
                return CmdResult(1, "", "unknown flag: --no-env-resolution")
            # 2) 模拟旧版 Compose 在无 .env 的目录执行 --no-interpolate 仍报缺 env_file
            cwd_path = Path(str(cwd))
            if "--no-interpolate" in args and not (cwd_path / ".env").exists():
                worktree_env_seen.append((cwd_path / ".env").exists())
                return CmdResult(
                    1,
                    "",
                    f"env file {cwd_path / '.env'} not found: stat {cwd_path / '.env'}: no such file or directory",
                )
            if "--no-interpolate" in args and cwd_path != work:
                # 独立临时目录应仅有 0 字节 .env 占位，再交由真实 docker compose 解析
                assert (cwd_path / ".env").read_bytes() == b""
                fallback_temp_cwds.append(str(cwd_path))
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "inspect"]:
            return CmdResult(0, json.dumps([{"Mounts": [{"Destination": "/app/sessions"}]}]), "")
        if args[:2] == ["docker", "build"]:
            reached_build_cwds.append(str(cwd))
            return CmdResult(1, "", "stop after verifying legacy fallback build reached")
        return CmdResult(0, "", "")

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token="tok_real_legacy_1234567890",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=legacy_real_compose_runner,
    )
    job_ok = eng.start_apply(
        job_id="upd_legacy_real_ok",
        expected_target_sha=sha2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert worktree_env_seen == [False]
    assert len(fallback_temp_cwds) == 1
    assert not Path(fallback_temp_cwds[0]).exists()
    assert len(reached_build_cwds) == 1
    assert "stop after verifying legacy fallback build reached" in (job_ok.get("error") or "")

    # 违规挂载与各类环境变量占位：分别在现代模式（真实 --no-env-resolution --no-interpolate）与低版本回退模式实跑拦截
    evil_volume_snippets = [
        ("bad_mount_app", "      - ./app:/app/app", "/app/app"),
        ("bad_mount_alembic", "      - ./alembic:/app/alembic", "/app/alembic"),
        ("bad_mount_root", "      - .:/app", "/app"),
        ("var_with_default", "      - ./app:${APP_MOUNT:-/tmp/safe}", "未展开变量"),
        ("var_no_default", "      - ./app:${APP_MOUNT}", "未展开变量"),
        ("whole_var_spec", "      - ${EVIL_SPEC}", "未展开变量"),
        ("source_colon_var", "      - ${MY_DATA_DIR:-./data}:/app/sessions", "未展开变量"),
        ("long_syntax_default_var", "      - type: bind\n        source: ./app\n        target: ${APP_MOUNT:-/tmp/safe}", "未展开变量"),
    ]
    eng_modern = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        token="tok_real_modern_1234567890",
        state_file=work / ".updater" / "state_modern.json",
        lock_file=work / ".updater" / "updater_modern.lock",
        cmd_runner=host_updater.default_cmd_runner,
    )

    for case_name, vol_snippet, expected_kw in evil_volume_snippets:
        case_dir = tmp_path / f"case_{case_name}"
        case_dir.mkdir()
        (case_dir / "docker-compose.yml").write_text(real_compose, encoding="utf-8")
        (case_dir / "docker-compose.prod.yml").write_text(
            real_prod.replace('      - "13000:8000"', f'      - "13000:8000"\n    volumes:\n{vol_snippet}'),
            encoding="utf-8",
        )
        # 现代模式实跑
        ok_m, err_m = eng_modern.check_mount_isolation(
            compose_dir=case_dir,
            check_running_container=False,
            allow_no_env_resolution=True,
        )
        assert ok_m is False, f"[modern] {case_name} should be rejected"
        assert expected_kw in (err_m or ""), f"[modern] {case_name} unexpected err: {err_m!r}"
        assert not (case_dir / ".env").exists()

        # 低版本回退模式实跑
        ok_l, err_l = eng.check_mount_isolation(
            compose_dir=case_dir,
            check_running_container=False,
            allow_no_env_resolution=True,
        )
        assert ok_l is False, f"[legacy] {case_name} should be rejected"
        assert expected_kw in (err_l or ""), f"[legacy] {case_name} unexpected err: {err_l!r}"
        assert not (case_dir / ".env").exists()


@pytest.mark.asyncio
async def test_cr_c08_c10_playbook_queue_close_gate_timeout_cancel_and_generation_races(monkeypatch):
    """CR-C08 / CR-C10: 真实剧本提交前、队列认领中、零在途关门竞争、排空超时/异常恢复、cancel/submit 互斥、404 保未知与代次防旧观察者覆写。"""
    engine, session_factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=True, allowed_users="superadmin", updater_url="http://mock-updater"
    )
    user_holder["id"] = 1
    from app.services import system_update_service as sus_mod

    svc = sus_mod.system_update_service
    svc.drain_poll_interval_seconds = 0.02
    svc.poll_interval_seconds = 0.02
    monkeypatch.setattr("app.services.system_update_service.get_app_git_sha", lambda: "1" * 40)

    try:
        # 1. CR-C10：真实 POST /api/playbooks/{id}/run-now 登记后、PlaybookRun DB commit 前屏障
        # 此时 DB 中 playbook_runs 在途为 0，证明纯靠内存准入计数即可阻断 apply！
        async with session_factory() as db:
            pb = Playbook(
                id=77,
                owner_user_id=1,
                code="pb_drain_test",
                name="排空剧本测试",
                is_active=True,
                trigger_type="manual",
                roles_json="[]",
                steps_json="[]",
            )
            db.add(pb)
            await db.commit()

        from sqlalchemy import select

        from app.api import playbooks as playbooks_api
        from app.models.playbook_run import PlaybookRun

        pb_precommit_entered = asyncio.Event()
        pb_precommit_release = asyncio.Event()
        pb_exec_release = asyncio.Event()
        orig_pb_exec_run = playbooks_api.playbook_executor._execute_run

        class PreCommitBarrierFactory:
            def __call__(self):
                inner_cm = session_factory()

                class WrappedSession:
                    def __init__(self, s):
                        self._s = s

                    def __getattr__(self, item):
                        return getattr(self._s, item)

                    async def commit(self):
                        if not pb_precommit_entered.is_set():
                            pb_precommit_entered.set()
                            await pb_precommit_release.wait()
                        return await self._s.commit()

                class WrappedCM:
                    async def __aenter__(self):
                        self._s = await inner_cm.__aenter__()
                        return WrappedSession(self._s)

                    async def __aexit__(self, *args):
                        return await inner_cm.__aexit__(*args)

                return WrappedCM()

        async def slow_execute_run(run_id, execution_token, db_factory, cancel_event, admission_handle=None):
            try:
                await pb_exec_release.wait()
            finally:
                if admission_handle is not None:
                    await admission_handle.release()

        monkeypatch.setattr(playbooks_api, "make_session_factory", lambda _db: PreCommitBarrierFactory())
        monkeypatch.setattr(playbooks_api.playbook_executor, "_execute_run", slow_execute_run)

        pb_req_task = asyncio.create_task(client.post("/api/playbooks/77/run-now"))
        await asyncio.wait_for(pb_precommit_entered.wait(), timeout=2.0)

        # 断言此时 DB 尚无任何活跃 PlaybookRun（完全在登记→commit 空隙内），仅内存计数为 1！
        async with session_factory() as check_db:
            db_pb_cnt = (await check_db.execute(select(PlaybookRun))).scalars().all()
            assert len(db_pb_cnt) == 0
        assert maintenance_gate.get_memory_counts()["playbook"] == 1

        # 未确认排空 -> 纯靠内存准入计数准确拦截并回报 playbook == 1
        r_pb_ask = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": False},
        )
        assert r_pb_ask.json()["data"]["requires_drain_confirm"] is True
        assert r_pb_ask.json()["data"]["in_flight_counts"]["playbook"] == 1

        # 排空超时恢复：在 run-now 仍卡在 commit 前时进入 draining，绝不提交给更新器，超时自动回 idle
        updater_apply_calls_during_gap: list[str] = []

        async def spy_updater_gap(method, path, *, json_body=None, timeout=10.0):
            if method == "POST" and path == "/apply":
                updater_apply_calls_during_gap.append(path)
            return {"job": {"job_id": "should_not_run", "status": "preflight"}}

        orig_req_updater = svc._request_updater
        monkeypatch.setattr(svc, "_request_updater", spy_updater_gap)
        fake_short_timeout = SimpleNamespace(
            ADMIN_USERNAME="superadmin",
            SYSTEM_UPDATE_ENABLED=True,
            SYSTEM_UPDATE_ALLOWED_USERS="superadmin",
            SYSTEM_UPDATE_SOCKET_PATH="/tmp/x.sock",
            SYSTEM_UPDATE_URL="http://mock-updater",
            SYSTEM_UPDATE_TOKEN="tok_test_12345678901234567890",
            SYSTEM_UPDATE_CHANNEL="branch",
            SYSTEM_UPDATE_BRANCH="main",
            SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=0.08,
        )
        monkeypatch.setattr("app.services.system_update_service.get_settings", lambda: fake_short_timeout)
        r_timeout = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": True},
        )
        drain_id = r_timeout.json()["data"]["drain_id"]
        assert r_timeout.json()["data"]["status"] == "draining"
        # 排空期新剧本通过 /api/playbooks/{id}/run-now 被拒
        r_pb_blocked = await client.post("/api/playbooks/77/run-now")
        assert r_pb_blocked.json()["success"] is False

        for _ in range(50):
            if maintenance_gate.state == MaintenanceState.IDLE:
                break
            await asyncio.sleep(0.02)
        assert maintenance_gate.state == MaintenanceState.IDLE
        assert updater_apply_calls_during_gap == []
        assert svc._drain_records[drain_id]["status"] == "failed"
        assert "超时" in svc._drain_records[drain_id]["error"]

        # 放行 commit 与执行并清理其活跃 DB 行，确认计数归零
        pb_precommit_release.set()
        pb_resp = await pb_req_task
        assert pb_resp.json()["success"] is True
        run_id_created = pb_resp.json()["data"]["run_id"]
        pb_exec_release.set()
        await asyncio.sleep(0.05)
        async with session_factory() as db:
            rrow = await db.get(PlaybookRun, run_id_created)
            rrow.status = "completed"
            await db.commit()
        monkeypatch.setattr(playbooks_api.playbook_executor, "_execute_run", orig_pb_exec_run)
        assert maintenance_gate.get_memory_counts()["total"] == 0

        # 2. CR-C10：真实 TaskExecutor._dispatch_available_items 登记后、claim 写 RUNNING 前屏障
        # 此时 DB 中 TaskQueueItem 仍为 PENDING（RUNNING 数为 0），证明内存计数阻挡 apply！
        t_exec = TaskExecutor()
        q_preclaim_entered = asyncio.Event()
        q_preclaim_release = asyncio.Event()
        q_run_release = asyncio.Event()

        from app.services.task_queue_service import TaskQueueService

        orig_claim = TaskQueueService.claim

        async def barrier_claim(db_arg, item_id_arg):
            if not q_preclaim_entered.is_set():
                q_preclaim_entered.set()
                await q_preclaim_release.wait()
            return await orig_claim(db_arg, item_id_arg)

        async def slow_run_queue(item_id, db_factory, account_lock_token=None, account_id_hint=None, execution_token=None, admission_handle=None):
            try:
                await q_run_release.wait()
            finally:
                if admission_handle is not None:
                    await admission_handle.release()

        monkeypatch.setattr(TaskQueueService, "claim", staticmethod(barrier_claim))
        monkeypatch.setattr(t_exec, "_run_queue_item", slow_run_queue)
        monkeypatch.setattr(t_exec, "acquire_account_lock", lambda _a: asyncio.sleep(0, result="tok_q"))
        monkeypatch.setattr("app.db.session.async_session_factory", session_factory)

        async with session_factory() as db:
            db.add(
                TaskQueueItem(
                    id=601,
                    owner_user_id=1,
                    account_id=1,
                    group_id=1,
                    status=TaskQueueStatus.PENDING,
                    available_at=host_updater.datetime.now(host_updater.timezone.utc),
                    message_content=".q",
                    messages_json='[{"content":".q","delay_after_min":0,"delay_after_max":0}]',
                    random_delay_min=0,
                    random_delay_max=0,
                    max_retries=0,
                    attempts=0,
                    max_attempts=1,
                )
            )
            await db.commit()

        dispatch_task = asyncio.create_task(t_exec._dispatch_available_items())
        await asyncio.wait_for(q_preclaim_entered.wait(), timeout=2.0)

        # 断言此时 DB 中 RUNNING 队列数为 0（仍为 PENDING），仅内存 queue 计数为 1！
        async with session_factory() as check_db:
            q601 = await check_db.get(TaskQueueItem, 601)
            assert q601.status == TaskQueueStatus.PENDING
        assert maintenance_gate.get_memory_counts()["queue"] == 1

        r_q_ask = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": False},
        )
        assert r_q_ask.json()["data"]["requires_drain_confirm"] is True
        assert r_q_ask.json()["data"]["in_flight_counts"]["queue"] == 1

        # 确认带 wait_for_drain=True 亦会被内存计数阻挡不提交更新器，取消排空后恢复
        r_q_drain = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": True},
        )
        assert r_q_drain.json()["data"]["status"] == "draining"
        await asyncio.sleep(0.03)
        assert updater_apply_calls_during_gap == []
        assert (await client.post("/api/system-updates/cancel-drain")).json()["success"] is True
        assert maintenance_gate.state == MaintenanceState.IDLE

        q_preclaim_release.set()
        await dispatch_task
        q_run_release.set()
        await asyncio.sleep(0.05)
        monkeypatch.setattr(TaskQueueService, "claim", staticmethod(orig_claim))
        monkeypatch.setattr(svc, "_request_updater", orig_req_updater)
        async with session_factory() as db:
            qrow = await db.get(TaskQueueItem, 601)
            qrow.status = TaskQueueStatus.COMPLETED
            await db.commit()
        assert maintenance_gate.get_memory_counts()["total"] == 0

        # 3. 零在途关门竞争：try_admit 与 begin_drain 严格互斥（要么进门被计数、要么被拒）
        admit_res, drain_res = await asyncio.gather(
            maintenance_gate.try_admit("direct_send"),
            maintenance_gate.begin_drain(drain_id="d_race", expected_target_sha="2" * 40),
        )
        assert drain_res[0] is True
        if admit_res is not None:
            assert maintenance_gate.get_memory_counts()["direct_send"] == 1
            await admit_res.release()
        else:
            assert maintenance_gate.get_memory_counts()["direct_send"] == 0
        await maintenance_gate.abort_drain_to_idle(drain_id="d_race")

        # 4. cancel-drain vs transition_draining_to_submitting 锁内严格互斥
        ok_b, _, _ = await maintenance_gate.begin_drain(drain_id="d_mutex", expected_target_sha="2" * 40)
        assert ok_b is True
        c_res, t_res = await asyncio.gather(
            maintenance_gate.abort_drain_to_idle(drain_id="d_mutex"),
            maintenance_gate.transition_draining_to_submitting_with_gen(drain_id="d_mutex", job_id="j_mutex"),
        )
        assert c_res != t_res[0]
        maintenance_gate.reset_for_tests()

        # 5. CR-C08：排空清点 DB 异常 -> 立即恢复 idle 并留存可见错误，绝不永久卡死 draining
        async def broken_in_flight(_db):
            raise RuntimeError("db count boom")

        orig_in_flight = maintenance_gate.get_full_in_flight
        monkeypatch.setattr(maintenance_gate, "get_full_in_flight", broken_in_flight)
        r_db_err = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": True},
        )
        assert r_db_err.json()["success"] is False
        assert maintenance_gate.state == MaintenanceState.IDLE
        monkeypatch.setattr(maintenance_gate, "get_full_in_flight", orig_in_flight)

        # 6. CR-C08：未知提交后 404 不得放行，且人工复位后旧观察者回包不得覆写新排空
        poll_hits = 0
        old_watcher_gate = asyncio.Event()

        async def req_unknown_404(method, path, *, json_body=None, timeout=10.0):
            nonlocal poll_hits
            if method == "POST" and path == "/apply":
                raise UpdaterRequestError("timeout after send", kind="unknown")
            if method == "GET" and path.startswith("/jobs/"):
                poll_hits += 1
                if poll_hits <= 2:
                    raise UpdaterRequestError("not found", kind="rejected", status_code=404)
                await old_watcher_gate.wait()
                return {"job": {"job_id": path.split("/")[-1], "status": "failed", "failed_stage": "building"}}
            return {}

        monkeypatch.setattr(svc, "_request_updater", req_unknown_404)
        r_unk = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": "2" * 40, "wait_for_drain": True},
        )
        assert r_unk.json()["data"]["unknown_submission"] is True
        old_job_id = r_unk.json()["data"]["job_id"]
        old_gen = maintenance_gate.generation

        for _ in range(30):
            if poll_hits >= 2:
                break
            await asyncio.sleep(0.02)
        # 经过两次 404 依然严格保持 UPDATE_UNKNOWN（绝不因瞬时 404 误放行！）
        assert maintenance_gate.state == MaintenanceState.UPDATE_UNKNOWN

        # 管理员人工复位后，立即开启新排空 -> 旧代次/旧 job_id 尝试 mark_idle 或 mark_unknown 均被代次守卫拦截！
        ok_rst, _ = await svc.reset_maintenance(confirm=True)
        assert ok_rst is True
        ok_new, _, _ = await maintenance_gate.begin_drain(drain_id="d_after_reset", expected_target_sha="3" * 40)
        assert ok_new is True
        assert maintenance_gate.state == MaintenanceState.DRAINING

        assert (
            await maintenance_gate.mark_idle(expected_job_id=old_job_id, expected_generation=old_gen)
            is False
        )
        assert (
            await maintenance_gate.mark_unknown(
                job_id=old_job_id, expected_job_id=old_job_id, expected_generation=old_gen
            )
            is False
        )
        assert maintenance_gate.state == MaintenanceState.DRAINING
        assert maintenance_gate.drain_id == "d_after_reset"
        old_watcher_gate.set()
    finally:
        await svc.shutdown()
        maintenance_gate.reset_for_tests()
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


def test_ac01_ac02_envless_compose_and_host_updater_dual_live_build_pipeline(tmp_path: Path):
    """
    AC01 / AC02 / CR-05：
    1. 校验无 .env 生产与本地 Compose 解析分开断言（挂载、端口、非空默认值、合法可选空高敏项）；
    2. 校验临时副本存在 .env 时覆盖解析生效；
    3. 结合真实生产 Compose 文件，验证 HostUpdaterEngine 在「无 .env 活目录」与「有 .env 活目录」两种场景下
       向「无 .env 目标 worktree」执行挂载隔离复核、双镜像（app/web）构建命令参数校验及坏挂载/构建失败零切换。
    """
    import shutil
    import subprocess

    # 1. 准备无 .env 的隔离 Compose 副本，并剥离测试 fixture 注入的环境变量模拟纯净宿主机
    clean_env = {k: v for k, v in os.environ.items() if k != "SECRETS_FILE_PATH"}
    envless_dir = tmp_path / "envless_compose"
    envless_dir.mkdir()
    for fname in ("docker-compose.yml", "docker-compose.prod.yml", "docker-compose.override.yml"):
        shutil.copy2(REPO_ROOT / fname, envless_dir / fname)

    # 生产解析（无 .env）
    prod_res = subprocess.run(
        ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.prod.yml", "config", "--format", "json"],
        cwd=str(envless_dir),
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert prod_res.returncode == 0, f"prod compose config failed: {prod_res.stderr}"
    prod_cfg = json.loads(prod_res.stdout)
    prod_app = prod_cfg["services"]["app"]
    assert not prod_app.get("env_file")
    prod_targets = {v["target"] for v in prod_app.get("volumes", [])}
    assert prod_targets == {"/app/sessions", "/var/run/telegram-updater"}
    assert not prod_cfg["services"]["postgres"].get("ports")
    assert not prod_cfg["services"]["redis"].get("ports")

    prod_env = prod_app.get("environment", {})
    assert prod_env["SECRETS_FILE_PATH"] == "/app/sessions/.secrets.json"
    assert prod_env["DATABASE_URL"].startswith("postgresql+asyncpg://")
    assert prod_env["REDIS_URL"].startswith("redis://")
    assert prod_env["QUEUE_MAX_CONCURRENCY"] == "20"
    assert prod_env["SYSTEM_UPDATE_ENABLED"] == "false"
    assert prod_env["SYSTEM_UPDATE_CHANNEL"] == "tag"
    assert prod_app["build"]["args"]["APP_VERSION"] == "unknown"
    # 高敏可选留空项允许为空串
    for optional_empty_key in (
        "SECRET_KEY",
        "SESSION_ENCRYPT_KEY",
        "TELEGRAM_API_HASH",
        "SYSTEM_UPDATE_TOKEN",
        "SYSTEM_UPDATE_ALLOWED_USERS",
        "SYSTEM_UPDATE_URL",
    ):
        assert optional_empty_key in prod_env

    # 本地开发解析（无 .env，自动合并 override）
    dev_res = subprocess.run(
        ["docker", "compose", "config", "--format", "json"],
        cwd=str(envless_dir),
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert dev_res.returncode == 0, f"dev compose config failed: {dev_res.stderr}"
    dev_cfg = json.loads(dev_res.stdout)
    dev_app = dev_cfg["services"]["app"]
    assert not dev_app.get("env_file")
    dev_targets = {v["target"] for v in dev_app.get("volumes", [])}
    assert {"/app/sessions", "/var/run/telegram-updater", "/app/app", "/app/alembic"}.issubset(dev_targets)
    pg_ports = {str(p.get("published")) for p in dev_cfg["services"]["postgres"].get("ports", [])}
    rd_ports = {str(p.get("published")) for p in dev_cfg["services"]["redis"].get("ports", [])}
    assert "15432" in pg_ports and "16379" in rd_ports

    # 2. 有 .env 临时副本覆盖解析
    (envless_dir / ".env").write_text(
        "APP_NAME=CustomEnvApp\nQUEUE_MAX_CONCURRENCY=42\nPOSTGRES_DB=custom_db\n",
        encoding="utf-8",
    )
    override_res = subprocess.run(
        ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.prod.yml", "config", "--format", "json"],
        cwd=str(envless_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    assert override_res.returncode == 0
    override_cfg = json.loads(override_res.stdout)
    assert override_cfg["services"]["app"]["environment"]["APP_NAME"] == "CustomEnvApp"
    assert override_cfg["services"]["app"]["environment"]["QUEUE_MAX_CONCURRENCY"] == "42"
    assert override_cfg["services"]["postgres"]["environment"]["POSTGRES_DB"] == "custom_db"

    # 3. HostUpdaterEngine 双活目录（无 .env / 有 .env）→ 无 .env 目标 worktree 挂载复核 + 双镜像构建验证
    for has_live_env in (False, True):
        case_root = tmp_path / f"updater_live_env_{has_live_env}"
        case_root.mkdir()
        work, bare, sha1, sha2 = _init_git_repo_pair(case_root)
        _git_cmd(work, "fetch", "origin", "main")
        _git_cmd(work, "reset", "--hard", sha2)
        # 将当前真实生产 Compose / Dockerfile / .dockerignore 提交到 v3，使目标 worktree 真实无 .env
        for rel in (
            "docker-compose.yml",
            "docker-compose.prod.yml",
            "docker-compose.override.yml",
            "Dockerfile",
            ".dockerignore",
        ):
            shutil.copy2(REPO_ROOT / rel, work / rel)
        (work / "web").mkdir(exist_ok=True)
        for rel in ("web/Dockerfile", "web/.dockerignore"):
            shutil.copy2(REPO_ROOT / rel, work / rel)
        _git_cmd(work, "add", ".")
        _git_cmd(work, "commit", "-m", "sync real compose files")
        _git_cmd(work, "push", "origin", "main")
        sha_base = _git_cmd(work, "rev-parse", "HEAD")

        # 推进远端到目标 sha_target，活目录停在 sha_base
        (work / "app.txt").write_text("v3-real-compose\n", encoding="utf-8")
        _git_cmd(work, "add", "app.txt")
        _git_cmd(work, "commit", "-m", "v3")
        _git_cmd(work, "push", "origin", "main")
        sha_target = _git_cmd(work, "rev-parse", "HEAD")
        _git_cmd(work, "reset", "--hard", sha_base)

        if has_live_env:
            (work / ".env").write_text("APP_NAME=LiveCustom\n", encoding="utf-8")
        else:
            assert not (work / ".env").exists()

        (work / ".updater").mkdir(exist_ok=True)
        build_cmds: list[list[str]] = []
        compose_config_cwds: list[Path] = []
        target_worktree_had_env: list[bool] = []

        def _runner(args, cwd=None, timeout=60):
            if args[0] == "git":
                return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
            if args[:2] == ["docker", "compose"] and "config" in args:
                # 真实调用宿主机 docker compose config 验证无 .env 目标 worktree 与活目录！
                compose_config_cwds.append(Path(cwd))
                return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
            if args[:2] == ["docker", "inspect"]:
                return CmdResult(
                    0,
                    json.dumps([{"Mounts": [{"Destination": "/app/sessions"}, {"Destination": "/var/run/telegram-updater"}]}]),
                    "",
                )
            if args[:2] == ["docker", "build"]:
                build_cmds.append(list(args))
                wt_ctx = Path(args[-1])
                target_worktree_had_env.append((wt_ctx / ".env").exists())
                # 模拟 web 镜像构建失败以校验双镜像命令都生成且失败后活目录零切换
                if "web" in str(args[args.index("-t") + 1]):
                    return CmdResult(1, "", "simulated web build error")
                return CmdResult(0, "ok", "")
            if args[:2] == ["docker", "rmi"]:
                return CmdResult(0, "removed", "")
            return CmdResult(0, "", "")

        eng = HostUpdaterEngine(
            repo_dir=work,
            branch="main",
            channel="branch",
            token="updater_test_token_1234567890abcdef",
            state_file=work / ".updater" / "state.json",
            lock_file=work / ".updater" / "updater.lock",
            cmd_runner=_runner,
        )
        ok_live, live_err = eng.check_mount_isolation()
        assert ok_live is True, f"live mount check failed (has_live_env={has_live_env}): {live_err}"

        job = eng.start_apply(
            job_id=f"upd_dual_{has_live_env}",
            expected_target_sha=sha_target,
            triggered_by="admin",
            run_sync=True,
        )
        assert job["status"] == "failed" and job["failed_stage"] == "building"
        # 确认真实对活目录和无 .env 目标 worktree 都跑了 docker compose config
        assert len(compose_config_cwds) >= 2
        # 确认生成了 app 与 web 两条 docker build 命令，且目标上下文无 .env
        assert len(build_cmds) == 2
        assert any("Dockerfile" in str(c) for c in build_cmds[0]) and "--build-arg" in build_cmds[0]
        assert any("web/Dockerfile" in str(x) for x in build_cmds[1])
        assert target_worktree_had_env == [False, False]
        # 构建失败后活目录 HEAD 严格零切换
        assert _git_cmd(work, "rev-parse", "HEAD") == sha_base



def _make_clean_docker_runner(
    work: Path,
    *,
    inspect_env_provider=None,
    build_capture: list[list[str]] | None = None,
    succeed_build: bool = True,
):
    """辅助构造允许真实 git、模拟合规挂载与 docker build/tag/up/inspect 的测试 runner。"""
    def _runner(args, cwd=None, timeout=60):
        if args[0] == "git":
            return host_updater.default_cmd_runner(args, cwd=cwd, timeout=timeout)
        if args[:2] == ["docker", "compose"] and "config" in args:
            return CmdResult(
                0,
                json.dumps(
                    {
                        "services": {
                            "app": {
                                "volumes": [
                                    {"source": "sessions_data", "target": "/app/sessions"},
                                    {"source": "./.updater", "target": "/var/run/telegram-updater"},
                                ]
                            }
                        }
                    }
                ),
                "",
            )
        if args[:2] == ["docker", "inspect"]:
            env_list = inspect_env_provider() if inspect_env_provider else []
            return CmdResult(
                0,
                json.dumps(
                    [
                        {
                            "State": {"Running": True},
                            "Config": {"Env": env_list},
                            "Mounts": [
                                {"Destination": "/app/sessions"},
                                {"Destination": "/var/run/telegram-updater"},
                            ],
                        }
                    ]
                ),
                "",
            )
        if args[:2] == ["docker", "build"]:
            if build_capture is not None:
                build_capture.append(list(args))
            return CmdResult(0, "build ok", "") if succeed_build else CmdResult(1, "", "build failed")
        if args[:2] in (["docker", "tag"], ["docker", "rmi"]) or (
            args[:2] == ["docker", "compose"] and "up" in args
        ):
            return CmdResult(0, "ok", "")
        return CmdResult(0, "", "")

    return _runner


def test_semver_config_version_and_template_ac01_ac10(monkeypatch):
    """AC01 / AC10: 校验双通道配置默认/空串回落/非法拒绝、version 模块、systemd 单源模板、Dockerfile 与未鉴权 /health 边界。"""
    from pydantic import ValidationError

    from app.core import version as version_mod

    # 1. Settings SYSTEM_UPDATE_CHANNEL 默认 tag、空串回落 tag、大小写归一化、非法值拒绝
    monkeypatch.delenv("SYSTEM_UPDATE_CHANNEL", raising=False)
    assert config_module.Settings(_env_file=None).SYSTEM_UPDATE_CHANNEL == "tag"
    assert config_module.Settings(_env_file=None, SYSTEM_UPDATE_CHANNEL="").SYSTEM_UPDATE_CHANNEL == "tag"
    assert config_module.Settings(_env_file=None, SYSTEM_UPDATE_CHANNEL="   ").SYSTEM_UPDATE_CHANNEL == "tag"
    assert config_module.Settings(_env_file=None, SYSTEM_UPDATE_CHANNEL="BRANCH").SYSTEM_UPDATE_CHANNEL == "branch"
    with pytest.raises(ValidationError):
        config_module.Settings(_env_file=None, SYSTEM_UPDATE_CHANNEL="canary")

    # 2. host_updater.validate_channel
    assert host_updater.validate_channel(None) == "tag"
    assert host_updater.validate_channel("") == "tag"
    assert host_updater.validate_channel("BRANCH") == "branch"
    with pytest.raises(ValueError):
        host_updater.validate_channel("nightly")

    # 3. app/core/version.py: APP_VERSION 优先、缺省+SHA 派生 dev+<8>、未知兜底、Unicode 数字拒绝
    sha = "a1b2c3d4" + "0" * 32
    monkeypatch.setenv("APP_GIT_SHA", sha)
    monkeypatch.setenv("APP_BUILD_TIME", "2026-12-29T00:00:00Z")
    monkeypatch.delenv("APP_VERSION", raising=False)
    assert version_mod.get_app_version() == "dev+a1b2c3d4"
    assert version_mod.get_version_info()["current_version"] == "dev+a1b2c3d4"

    monkeypatch.setenv("APP_VERSION", "unknown")
    assert version_mod.get_app_version() == "dev+a1b2c3d4"

    monkeypatch.setenv("APP_VERSION", "v1.2.3")
    assert version_mod.get_app_version() == "v1.2.3"
    assert version_mod.is_exact_semver_tag("v1.2.3") is True
    assert version_mod.is_exact_semver_tag("v1.2.3-rc.1") is False
    assert version_mod.is_exact_semver_tag("v01.2.3") is False
    assert version_mod.is_exact_semver_tag("v١.2.3") is False

    monkeypatch.delenv("APP_VERSION", raising=False)
    monkeypatch.setenv("APP_GIT_SHA", "unknown")
    assert version_mod.get_app_version() == "unknown"

    # 4. systemd 模板单源（不硬编码 --channel）与 install-updater.sh 重启/重建指引
    unit_tpl = (REPO_ROOT / "scripts" / "telegram-updater.service.template").read_text(encoding="utf-8")
    assert "EnvironmentFile=__REPO_DIR__/.env" in unit_tpl
    exec_lines = [ln for ln in unit_tpl.splitlines() if ln.strip().startswith("ExecStart=")]
    assert len(exec_lines) == 1 and "--channel" not in exec_lines[0]

    install_sh = (REPO_ROOT / "scripts" / "install-updater.sh").read_text(encoding="utf-8")
    assert "systemctl restart" in install_sh
    assert "docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --no-build app" in install_sh

    # 5. Dockerfile APP_VERSION 构建参数与防泄密规则；未鉴权 /health 不暴露版本/通道细节
    df_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "ARG APP_VERSION=unknown" in df_text
    assert "APP_VERSION=$APP_VERSION" in df_text
    assert "COPY . ." not in df_text
    assert "ENV HTTP_PROXY" not in df_text and "ENV HTTPS_PROXY" not in df_text

    main_py = (REPO_ROOT / "app" / "main.py").read_text(encoding="utf-8")
    health_block = main_py.split('@app.get("/health")', 1)[1].split("@app.", 1)[0]
    assert "current_version" not in health_block
    assert "current_sha" not in health_block
    assert "SYSTEM_UPDATE_CHANNEL" not in health_block


def test_tag_channel_semver_parsing_release_notes_sanitization_and_local_tag_isolation_ac02(tmp_path: Path):
    """AC02 / CR-P01: 数值排序、预发布/Unicode/前导零忽略、Annotated 解引用、脱敏后 UTF-8 安全截断与本地 refs/tags/* 零触碰。"""
    work, bare, c1, c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"

    # C1 打 v1.0.0（Annotated），C2 打 v1.1.0（Annotated）
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "初始正式版", c1)
    _git_cmd(pusher, "tag", "-a", "v1.1.0", "-m", "功能迭代 1.1\n第二行说明", c2)

    # C3：预发布 + Unicode 非法数字 + 前导零 + 轻量标签 v1.2.0
    (pusher / "app.txt").write_text("v3\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "v1.2.0 commit")
    c3 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "tag", "-a", "v1.2.0-rc.1", "-m", "prerelease", c3)
    _git_cmd(pusher, "tag", "v١.9.0", c3)
    _git_cmd(pusher, "tag", "v01.9.0", c3)
    _git_cmd(pusher, "tag", "v1.2.0", c3)  # Lightweight tag

    # C4：v1.10.0（Annotated，含模拟敏感凭据 + 超长多字节中文）
    (pusher / "app.txt").write_text("v10\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "v1.10.0 commit")
    c4 = _git_cmd(pusher, "rev-parse", "HEAD")
    raw_secret_note = (
        "核心升级说明：\n"
        "Authorization: Bearer top_secret_bearer_token_999\n"
        "代理地址 https://proxyuser:proxypass123@10.0.0.1:7890\n"
        "SECRET_KEY=super_secret_key_value_xyz\n"
        + ("中文更新详情条目；" * 300)
    )
    _git_cmd(pusher, "tag", "-a", "v1.10.0", "-m", raw_secret_note, c4)

    # C5：无 Tag 普通提交（tag 通道不应将其当作可更新目标）
    (pusher / "app.txt").write_text("v11-untagged\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "untagged daily commit")
    _git_cmd(pusher, "push", "origin", "main")
    _git_cmd(pusher, "push", "origin", "--tags")

    # CR-P01：在宿主机本地预先创建本地独有标签与同名异指向标签 v1.1.0 -> c1
    _git_cmd(work, "tag", "local-only", c1)
    _git_cmd(work, "tag", "v1.1.0", c1)

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_ac02_secret_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=_make_clean_docker_runner(work),
        extra_secrets=("top_secret_bearer_token_999",),
    )
    res = eng.check_updates()

    assert res["channel"] == "tag"
    assert res["update_available"] is True
    assert res["current_sha"] == c1
    assert res["current_version"] == "v1.0.0"
    assert res["latest_sha"] == c4  # Annotated Tag 精确解引用至 Commit SHA（而非 Tag 对象 SHA）
    assert res["latest_version"] == "v1.10.0"  # 数值比较 v1.10.0 > v1.2.0，且忽略 v1.2.0-rc.1 / v١.9.0 / v01.9.0 / C5
    assert res["target_tag"] == "v1.10.0"
    assert res["behind_count"] == 3
    assert res["blocked_reason"] is None

    notes = res["release_notes"]
    assert [item["tag"] for item in notes] == ["v1.10.0", "v1.2.0", "v1.1.0"]
    assert notes[1]["notes"] == ""  # Lightweight tag 注释为空
    assert "功能迭代 1.1" in notes[2]["notes"]

    v10_note = notes[0]["notes"]
    assert "top_secret_bearer_token_999" not in v10_note
    assert "proxypass123" not in v10_note
    assert "super_secret_key_value_xyz" not in v10_note
    assert len(v10_note.encode("utf-8")) <= host_updater.MAX_SINGLE_NOTE_BYTES
    assert v10_note.endswith(host_updater.TRUNCATED_SUFFIX)
    assert res["release_notes_truncated"] is True

    # CR-P01：验证本地 refs/tags/* 零删除、零覆盖！
    assert _git_cmd(work, "rev-parse", "refs/tags/local-only^{commit}") == c1
    assert _git_cmd(work, "rev-parse", "refs/tags/v1.1.0^{commit}") == c1


def test_tag_channel_untrusted_branch_ambiguous_ref_and_deleted_remote_tag_ac03(tmp_path: Path):
    """AC03 / CR-P01 / CR-P02: 旁路分支 Tag 即使本地存在同名 refs/tags/origin/main 冲突也必须拦截；撤回远端 Tag 后仅清理专属空间。"""
    work, bare, c1, _c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "base", c1)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.0.0")

    # 在独立特性分支提交 C_side 并打 v2.0.0（不在 refs/heads/main 历史中）
    _git_cmd(pusher, "checkout", "-b", "feature/side", c1)
    (pusher / "side.txt").write_text("sneaky\n", encoding="utf-8")
    _git_cmd(pusher, "add", "side.txt")
    _git_cmd(pusher, "commit", "-m", "side commit")
    c_side = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "tag", "-a", "v2.0.0", "-m", "side tag", c_side)
    _git_cmd(pusher, "push", "origin", "refs/tags/v2.0.0")

    # 拉入 c_side 对象到 work 并在本地制造同名引用冲突 refs/tags/origin/main -> c_side 及本地独有标签 keep-me
    _git_cmd(work, "fetch", "--no-tags", "origin", f"+refs/tags/v2.0.0:refs/tmp/side")
    _git_cmd(work, "tag", "origin/main", c_side)
    _git_cmd(work, "tag", "keep-me", c1)
    _git_cmd(work, "update-ref", "-d", "refs/tmp/side")

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_ac03_secret_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=_make_clean_docker_runner(work),
    )

    chk = eng.check_updates()
    assert chk["update_available"] is False
    assert chk["target_tag"] is None
    assert chk["latest_version"] == "v2.0.0"
    assert chk["blocked_reason"] and "未位于受信任部署分支" in chk["blocked_reason"]

    # 直接调用 start_apply 试图绕过检查 -> fetching 阶段强拦截
    job = eng.start_apply(
        job_id="upd_side_reject",
        expected_target_sha=c_side,
        expected_target_tag="v2.0.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job["status"] == "failed"
    assert job["failed_stage"] == "fetching"
    assert "未位于受信任部署分支" in (job.get("error") or "")
    assert _git_cmd(work, "rev-parse", "HEAD") == c1

    # 远端删除 v2.0.0 后重新检查 -> 仅清理专属空间（停止选用 v2.0.0），本地 refs/tags/* 零变化
    _git_cmd(bare, "update-ref", "-d", "refs/tags/v2.0.0")
    chk2 = eng.check_updates()
    assert chk2["blocked_reason"] is None
    assert chk2["latest_version"] == "v1.0.0"
    assert chk2["update_available"] is False
    assert _git_cmd(work, "rev-parse", "refs/tags/keep-me^{commit}") == c1
    assert _git_cmd(work, "rev-parse", "refs/tags/origin/main^{commit}") == c_side


@pytest.mark.asyncio
async def test_tag_channel_all_seven_boundary_and_drift_cases_ac04(tmp_path: Path, monkeypatch):
    """AC04 / CR-P04: 覆盖全部 7 种边界与漂移（无 Tag、领先、分叉、同提交、异 SHA 漂移、同 SHA 新 Tag 漂移、缺标签拒单）。"""
    work, bare, c1, c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_ac04_secret_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=_make_clean_docker_runner(work),
    )

    # ① 远端尚无任何正式版 Tag（check 提示 + 直接 start_apply 拒单）
    chk_empty = eng.check_updates()
    assert chk_empty["update_available"] is False
    assert chk_empty["target_tag"] is None
    assert chk_empty["blocked_reason"] is None
    assert chk_empty["current_version"] == f"dev+{c1[:8]}"
    assert "尚无正式版标签" in (chk_empty["warning"] or "")
    job_empty = eng.start_apply(
        job_id="upd_no_remote_tags",
        expected_target_sha=c2,
        expected_target_tag="v1.0.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_empty["status"] == "failed" and job_empty["failed_stage"] == "fetching"
    assert "尚无正式版标签" in (job_empty.get("error") or "")

    # ② 活目录领先最新 Tag（给 c1 打 v1.0.0，活目录推进到 c2；check 提示 + 直接 start_apply 拒降级）
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "v1", c1)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.0.0")
    _git_cmd(work, "fetch", "--no-tags", "origin", "main")
    _git_cmd(work, "merge", "--ff-only", c2)
    chk_ahead = eng.check_updates()
    assert chk_ahead["update_available"] is False
    assert chk_ahead["current_version"] == f"v1.0.0-dev+{c2[:8]}"
    assert "领先" in (chk_ahead["warning"] or "")
    job_ahead = eng.start_apply(
        job_id="upd_ahead_reject",
        expected_target_sha=c1,
        expected_target_tag="v1.0.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_ahead["status"] == "failed" and job_ahead["failed_stage"] == "fetching"
    assert "无法快进" in (job_ahead.get("error") or "")
    assert _git_cmd(work, "rev-parse", "HEAD") == c2

    # ④ HEAD == target_sha（给 c2 打 v1.1.0，活目录就在 c2）
    _git_cmd(pusher, "tag", "-a", "v1.1.0", "-m", "v1.1", c2)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.1.0")
    chk_same = eng.check_updates()
    assert chk_same["update_available"] is False
    assert chk_same["current_version"] == "v1.1.0"
    job_same = eng.start_apply(
        job_id="upd_same_sha",
        expected_target_sha=c2,
        expected_target_tag="v1.1.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_same["status"] == "failed" and job_same["failed_stage"] == "fetching"
    assert "无需重复更新" in (job_same.get("error") or "")

    # ⑥ 同 SHA 新标签漂移（CR-P04）：活目录回到 c1，确认的是 v1.1.0(c2)，但远端在同一提交 c2 上新打了 v1.2.0！
    _git_cmd(work, "reset", "--hard", c1)
    _git_cmd(pusher, "tag", "-a", "v1.2.0", "-m", "same commit retag", c2)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.2.0")
    job_same_sha_drift = eng.start_apply(
        job_id="upd_same_sha_tag_drift",
        expected_target_sha=c2,
        expected_target_tag="v1.1.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_same_sha_drift["status"] == "failed" and job_same_sha_drift["failed_stage"] == "fetching"
    assert "v1.2.0" in (job_same_sha_drift.get("error") or "") and "v1.1.0" in (job_same_sha_drift.get("error") or "")
    assert _git_cmd(work, "rev-parse", "HEAD") == c1

    # ⑤ 异 SHA 新标签漂移：远端新提交 c3 打 v1.3.0，旧确认 (v1.2.0, c2) 必在 fetching 拒单
    (pusher / "app.txt").write_text("v1.3\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "v1.3")
    c3 = _git_cmd(pusher, "rev-parse", "HEAD")
    _git_cmd(pusher, "push", "origin", "main")
    _git_cmd(pusher, "tag", "-a", "v1.3.0", "-m", "v1.3", c3)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.3.0")
    job_diff_sha_drift = eng.start_apply(
        job_id="upd_diff_sha_drift",
        expected_target_sha=c2,
        expected_target_tag="v1.2.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_diff_sha_drift["status"] == "failed" and job_diff_sha_drift["failed_stage"] == "fetching"
    assert "v1.3.0" in (job_diff_sha_drift.get("error") or "")
    assert _git_cmd(work, "rev-parse", "HEAD") == c1

    # ③ 历史分叉：活目录在本地制造未推送的分叉提交
    (work / "local_diverge.txt").write_text("diverge\n", encoding="utf-8")
    _git_cmd(work, "add", "local_diverge.txt")
    _git_cmd(work, "commit", "-m", "local diverged commit")
    chk_div = eng.check_updates()
    assert chk_div["update_available"] is False
    assert chk_div["blocked_reason"] and "分叉" in chk_div["blocked_reason"]
    job_div = eng.start_apply(
        job_id="upd_diverged",
        expected_target_sha=c3,
        expected_target_tag="v1.3.0",
        triggered_by="admin",
        run_sync=True,
    )
    assert job_div["status"] == "failed" and job_div["failed_stage"] == "fetching"

    # ⑦ 稳定版通道缺失 expected_target_tag 或非法 Unicode 标签：更新器与 API 层双端拒单
    with pytest.raises(UpdaterError, match="必须指定合法的正式版目标标签") as exc_info:
        eng.start_apply(job_id="upd_no_tag", expected_target_sha=c3, triggered_by="admin")
    assert exc_info.value.status_code == 400

    api_engine, _factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=True, allowed_users="superadmin", updater_url="http://mock", channel="tag"
    )
    user_holder["id"] = 1
    try:
        r_missing = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": c3, "wait_for_drain": False},
        )
        assert r_missing.json()["success"] is False
        assert "必须指定合法的正式版目标标签" in r_missing.json()["message"]

        r_unicode = await client.post(
            "/api/system-updates/apply",
            json={"expected_target_sha": c3, "expected_target_tag": "v١.3.0", "wait_for_drain": False},
        )
        assert r_unicode.status_code == 422
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await api_engine.dispose()


def test_tag_channel_apply_ff_stays_on_branch_app_version_build_and_health_ac05(tmp_path: Path):
    """AC05 / CR-P02 / CR-P04 / R06: tag 通道精确快进至目标 Tag 保持在部署分支、注入 APP_VERSION、验证健康验收正负例。"""
    work, bare, c1, c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "v1.0", c1)
    _git_cmd(pusher, "tag", "-a", "v1.1.0", "-m", "v1.1", c2)
    # 远端 main 领先至未发版提交 c3
    (pusher / "app.txt").write_text("v3-unreleased\n", encoding="utf-8")
    _git_cmd(pusher, "add", "app.txt")
    _git_cmd(pusher, "commit", "-m", "unreleased commit on main")
    _git_cmd(pusher, "push", "origin", "main")
    _git_cmd(pusher, "push", "origin", "--tags")

    # 制造本地同名冲突标签 refs/tags/origin/main -> c1
    _git_cmd(work, "tag", "origin/main", c1)

    build_cmds: list[list[str]] = []
    ok_body = json.dumps({"success": True, "data": {"status": "healthy", "database": "ok", "redis": "ok"}})

    def ok_http(url, timeout=5.0):
        if url.endswith(":18080/"):
            return 200, "<!doctype html><html></html>"
        return 200, ok_body

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_ac05_secret_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        health_timeout_seconds=0.5,
        health_poll_interval_seconds=0.05,
        cmd_runner=_make_clean_docker_runner(
            work,
            inspect_env_provider=lambda: [f"APP_GIT_SHA={c2}", "APP_VERSION=v1.1.0"],
            build_capture=build_cmds,
            succeed_build=True,
        ),
        http_getter=ok_http,
    )
    job = eng.start_apply(
        job_id="upd_tag_ok",
        expected_target_sha=c2,
        expected_target_tag="v1.1.0",
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job["status"] == "succeeded", f"unexpected failure: {job}"
    assert job["channel"] == "tag"
    assert job["from_version"] == "v1.0.0"
    assert job["to_version"] == "v1.1.0"
    assert job["target_tag"] == "v1.1.0"

    # app docker build 精确注入 APP_VERSION=v1.1.0 与 APP_GIT_SHA=c2
    assert len(build_cmds) == 2
    assert "APP_VERSION=v1.1.0" in build_cmds[0]
    assert f"APP_GIT_SHA={c2}" in build_cmds[0]

    # 活目录停留在 main 分支（非 detached HEAD），且精确在 c2（未合入未发版 c3）
    assert _git_cmd(work, "symbolic-ref", "--short", "HEAD") == "main"
    assert _git_cmd(work, "rev-parse", "HEAD") == c2

    # state.json 持久化完整版本元数据
    saved = json.loads((work / ".updater" / "state.json").read_text(encoding="utf-8"))
    assert saved["current_job"]["to_version"] == "v1.1.0"
    assert saved["current_job"]["target_tag"] == "v1.1.0"

    # 负例：APP_GIT_SHA 正确但 APP_VERSION 错配 -> 4 项健康验收必拦截！
    eng_bad_ver = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_ac05_neg_12345678901234",
        state_file=work / ".updater" / "state_neg.json",
        lock_file=work / ".updater" / "updater_neg.lock",
        health_timeout_seconds=0.1,
        health_poll_interval_seconds=0.02,
        cmd_runner=_make_clean_docker_runner(
            work,
            inspect_env_provider=lambda: [f"APP_GIT_SHA={c2}", "APP_VERSION=v1.0.0"],
        ),
        http_getter=ok_http,
    )
    ok_h, msg_h = eng_bad_ver._verify_4point_health(c2, expected_version="v1.1.0")
    assert ok_h is False and "语义化版本不匹配" in msg_h


def test_branch_channel_ambiguous_ref_local_tags_and_dev_version_ac06(tmp_path: Path):
    """AC06 / CR-P01 / CR-P02: branch 通道不受同名标签冲突干扰、零修改本地标签、派生 vX.Y.Z-dev+<sha> 且不强求 expected_target_tag。"""
    work, _bare, c1, c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "v1.0", c1)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.0.0")

    # 本地创建同名冲突标签 refs/tags/origin/main -> c1 及独有标签 local-tag -> c1
    _git_cmd(work, "tag", "origin/main", c1)
    _git_cmd(work, "tag", "local-tag", c1)

    build_cmds: list[list[str]] = []
    ok_body = json.dumps({"success": True, "data": {"status": "healthy", "database": "ok", "redis": "ok"}})
    expected_dev_ver = f"v1.0.0-dev+{c2[:8]}"

    eng = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token="tok_ac06_secret_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        health_timeout_seconds=0.5,
        health_poll_interval_seconds=0.05,
        cmd_runner=_make_clean_docker_runner(
            work,
            inspect_env_provider=lambda: [f"APP_GIT_SHA={c2}", f"APP_VERSION={expected_dev_ver}"],
            build_capture=build_cmds,
        ),
        http_getter=lambda url, timeout=5.0: (
            (200, "<!doctype html><html></html>") if url.endswith(":18080/") else (200, ok_body)
        ),
    )

    chk = eng.check_updates()
    assert chk["channel"] == "branch"
    assert chk["update_available"] is True
    assert chk["current_version"] == "v1.0.0"
    assert chk["latest_sha"] == c2
    assert chk["latest_version"] == expected_dev_ver
    assert chk["target_tag"] is None

    # /health 本地只读返回 channel 与 head_version
    h = eng.health_summary()
    assert h["channel"] == "branch"
    assert h["head_sha"] == c1
    assert h["head_version"] == "v1.0.0"

    # 不传 expected_target_tag 执行成功
    job = eng.start_apply(
        job_id="upd_branch_ok",
        expected_target_sha=c2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job["status"] == "succeeded", f"unexpected failure: {job}"
    assert job["to_version"] == expected_dev_ver
    assert job["target_tag"] is None
    assert f"APP_VERSION={expected_dev_ver}" in build_cmds[0]
    assert _git_cmd(work, "rev-parse", "HEAD") == c2
    assert _git_cmd(work, "rev-parse", "refs/tags/local-tag^{commit}") == c1
    assert _git_cmd(work, "rev-parse", "refs/tags/origin/main^{commit}") == c1


@pytest.mark.asyncio
async def test_service_legacy_protocol_channel_mismatch_version_align_and_drain_tag_forwarding_ac07(monkeypatch):
    """AC07 / CR-P03 / CR-P04: 混部三态协议识别、通道漂移双端拦截、版本同 SHA 对齐、非白名单脱敏、旧历史兼容与快慢双路径透传 expected_target_tag。"""
    api_engine, session_factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=True, allowed_users="superadmin", updater_url="http://mock", channel="tag"
    )
    from app.services import system_update_service as sus_mod

    svc = sus_mod.system_update_service
    svc.drain_poll_interval_seconds = 0.02

    c1 = "1" * 40
    c2 = "2" * 40
    monkeypatch.setenv("APP_GIT_SHA", c1)
    monkeypatch.delenv("APP_VERSION", raising=False)

    mock_state = {
        "health": {"status": "ok", "branch": "main", "mount_isolated": True},  # 旧版更新器无 channel
        "check_called": 0,
        "apply_payloads": [],
        "history": [
            {
                "job_id": "upd_legacy_hist",
                "status": "succeeded",
                "branch": "main",
                "from_sha": c1,
                "to_sha": c2,
                "triggered_by": "superadmin",
                "current_step": "旧版记录",
            }
        ],
    }

    async def fake_req(method, path, *, json_body=None, timeout=10.0):
        if method == "GET" and path == "/health":
            return dict(mock_state["health"])
        if method == "GET" and path == "/jobs/latest":
            return {"job": None}
        if method == "GET" and path == "/jobs/history":
            return {"items": list(mock_state["history"])}
        if method == "POST" and path == "/check":
            mock_state["check_called"] += 1
            return {
                "branch": "main",
                "current_sha": c1,
                "current_short_sha": c1[:8],
                "latest_sha": c2,
                "latest_short_sha": c2[:8],
                "update_available": True,
                "behind_count": 1,
                "commits": [{"sha": c2, "short_sha": c2[:8], "subject": "feat", "author": "a", "date": "d"}],
                "mount_isolated": True,
            }
        if method == "POST" and path == "/apply":
            mock_state["apply_payloads"].append(dict(json_body or {}))
            return {"job": {"job_id": json_body["job_id"], "status": "queued"}}
        if method == "GET" and path.startswith("/jobs/"):
            return {"job": {"job_id": path.split("/")[-1], "status": "failed", "failed_stage": "building"}}
        return {}

    monkeypatch.setattr(svc, "_request_updater", fake_req)

    try:
        # ① 旧版更新器 + 容器默认 tag -> status 标 legacy_branch/mismatch，check 与 apply 双端拦截！
        user_holder["id"] = 1
        st_legacy = (await client.get("/api/system-updates/status")).json()["data"]
        assert st_legacy["channel"] == "legacy_branch"
        assert st_legacy["updater_legacy_protocol"] is True
        assert st_legacy["channel_mismatch"] is True
        assert "systemctl restart" in (st_legacy["channel_mismatch_warning"] or "")
        assert st_legacy["drain_timeout_seconds"] == 5

        chk_blocked = (await client.post("/api/system-updates/check")).json()["data"]
        assert chk_blocked["update_available"] is False
        assert chk_blocked["commits"] == []
        assert chk_blocked["updater_legacy_protocol"] is True
        assert chk_blocked["blocked_reason"] and "旧版本" in chk_blocked["blocked_reason"]
        assert mock_state["check_called"] == 0  # 未向下游旧更新器透传

        app_blocked = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": False},
            )
        ).json()
        assert app_blocked["success"] is False
        assert len(mock_state["apply_payloads"]) == 0

        # ⑥ 非白名单管理员调用 /status -> channel_mismatch_warning / mount_check_error / latest_job 全脱敏
        user_holder["id"] = 2
        st_normal = (await client.get("/api/system-updates/status")).json()["data"]
        assert st_normal["can_update"] is False
        assert st_normal["channel_mismatch_warning"] is None
        assert st_normal["mount_check_error"] is None
        assert st_normal["latest_job"] is None
        assert st_normal["diagnostic_hint"] is None

        # ④ 新版更新器 branch + 容器 tag（通道漂移）-> 双端拦截
        user_holder["id"] = 1
        mock_state["health"] = {
            "status": "ok",
            "branch": "main",
            "channel": "branch",
            "head_sha": c1,
            "head_version": "v1.0.0",
            "mount_isolated": True,
        }
        st_mismatch = (await client.get("/api/system-updates/status")).json()["data"]
        assert st_mismatch["channel"] == "branch"
        assert st_mismatch["container_channel"] == "tag"
        assert st_mismatch["updater_channel"] == "branch"
        assert st_mismatch["channel_mismatch"] is True
        # ⑤ 同 SHA 版本对齐：容器无 APP_VERSION，宿主机同 SHA 为 v1.0.0 -> 对齐展示 v1.0.0
        assert st_mismatch["current_version"] == "v1.0.0"

        chk_mis = (await client.post("/api/system-updates/check")).json()["data"]
        assert chk_mis["update_available"] is False and chk_mis["blocked_reason"]
        app_mis = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": False},
            )
        ).json()
        assert app_mis["success"] is False

        # ⑤ 异 SHA 不串版：宿主机 head_sha == c2，容器在 c1 -> 绝不误用宿主机版本
        mock_state["health"]["head_sha"] = c2
        mock_state["health"]["head_version"] = "v2.0.0"
        st_diff_sha = (await client.get("/api/system-updates/status")).json()["data"]
        assert st_diff_sha["current_version"] == f"dev+{c1[:8]}"

        # ③ 宿主机重启切入新 tag 通道后恢复正常；验证快路径（0 在途）与慢路径（排空）双路径透传 expected_target_tag！
        mock_state["health"] = {
            "status": "ok",
            "branch": "main",
            "channel": "tag",
            "head_sha": c1,
            "head_version": "v1.0.0",
            "mount_isolated": True,
        }
        st_ok = (await client.get("/api/system-updates/status")).json()["data"]
        assert st_ok["channel"] == "tag"
        assert st_ok["channel_mismatch"] is False
        assert st_ok["updater_legacy_protocol"] is False

        # 快路径（0 在途）
        r_fast = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": False},
            )
        ).json()
        assert r_fast["success"] is True and r_fast["data"]["accepted"] is True
        assert mock_state["apply_payloads"][-1]["expected_target_tag"] == "v1.1.0"
        assert mock_state["apply_payloads"][-1]["expected_target_sha"] == c2
        await svc.shutdown()
        maintenance_gate.reset_for_tests()

        # 慢路径（1 在途排空后自动提交）
        admit = await maintenance_gate.try_admit("direct_send")
        assert admit is not None
        r_slow = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": True},
            )
        ).json()
        assert r_slow["success"] is True and r_slow["data"]["status"] == "draining"
        await admit.release()
        for _ in range(50):
            if len(mock_state["apply_payloads"]) >= 2:
                break
            await asyncio.sleep(0.02)
        assert len(mock_state["apply_payloads"]) == 2
        assert mock_state["apply_payloads"][-1]["expected_target_tag"] == "v1.1.0"
        await svc.shutdown()
        maintenance_gate.reset_for_tests()

        # ⑦ 旧 state.json 历史记录兼容
        hist = (await client.get("/api/system-updates/history")).json()["data"]
        assert hist["total"] == 1 and hist["items"][0]["job_id"] == "upd_legacy_hist"

        # ② 显式容器 branch + 旧版无 channel 更新器 -> 向后兼容放行（无需 expected_target_tag）
        branch_settings = SimpleNamespace(
            ADMIN_USERNAME="superadmin",
            SYSTEM_UPDATE_ENABLED=True,
            SYSTEM_UPDATE_ALLOWED_USERS="superadmin",
            SYSTEM_UPDATE_SOCKET_PATH="/tmp/x.sock",
            SYSTEM_UPDATE_URL="http://mock",
            SYSTEM_UPDATE_TOKEN="tok_test_12345678901234567890",
            SYSTEM_UPDATE_CHANNEL="branch",
            SYSTEM_UPDATE_BRANCH="main",
            SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=5,
        )
        monkeypatch.setattr("app.services.system_update_service.get_settings", lambda: branch_settings)
        mock_state["health"] = {"status": "ok", "branch": "main", "mount_isolated": True}
        chk_leg_ok = (await client.post("/api/system-updates/check")).json()["data"]
        assert chk_leg_ok["channel"] == "legacy_branch"
        assert chk_leg_ok["update_available"] is True
        assert chk_leg_ok["updater_legacy_protocol"] is True
        assert chk_leg_ok["current_version"] == f"dev+{c1[:8]}"
        r_leg_apply = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "wait_for_drain": False},
            )
        ).json()
        assert r_leg_apply["success"] is True and "expected_target_tag" not in mock_state["apply_payloads"][-1]
    finally:
        await svc.shutdown()
        maintenance_gate.reset_for_tests()
        await client.aclose()
        app.dependency_overrides.clear()
        await api_engine.dispose()


def test_release_script_end_to_end_macos_bash32_ac11(tmp_path: Path):
    """AC11 / D5:A / RSK-10: 使用系统 /bin/bash（macOS bash 3.2）对隔离 bare 仓实跑 scripts/release.sh 全部 7 项校验与发版。"""
    work, bare, c1, c2 = _init_git_repo_pair(tmp_path)
    _git_cmd(work, "fetch", "origin", "main")
    _git_cmd(work, "merge", "--ff-only", c2)
    _git_cmd(work, "tag", "-a", "v1.1.0", "-m", "existing", c1)
    _git_cmd(work, "push", "origin", "refs/tags/v1.1.0")

    release_sh = str(REPO_ROOT / "scripts" / "release.sh")
    bash_bin = "/bin/bash" if Path("/bin/bash").exists() else "bash"

    def run_rel(*args: str, stdin_text: str = "") -> subprocess.CompletedProcess:
        return subprocess.run(
            [bash_bin, release_sh, *args],
            cwd=str(work),
            input=stdin_text,
            capture_output=True,
            text=True,
            timeout=20,
        )

    # ① 脏树拦截
    (work / "dirty.txt").write_text("x\n", encoding="utf-8")
    r_dirty = run_rel("v1.2.0", "-m", "release", "--dry-run")
    assert r_dirty.returncode != 0 and "未提交" in r_dirty.stderr
    (work / "dirty.txt").unlink()

    # ② 非发布分支拦截
    _git_cmd(work, "checkout", "-b", "dev")
    r_branch = run_rel("v1.2.0", "-m", "release", "--dry-run")
    assert r_branch.returncode != 0 and "不一致" in r_branch.stderr
    _git_cmd(work, "checkout", "main")

    # ③ HEAD != origin/main 拦截
    (work / "ahead.txt").write_text("ahead\n", encoding="utf-8")
    _git_cmd(work, "add", "ahead.txt")
    _git_cmd(work, "commit", "-m", "unpushed")
    r_unpushed = run_rel("v1.2.0", "-m", "release", "--dry-run")
    assert r_unpushed.returncode != 0 and "不一致" in r_unpushed.stderr
    _git_cmd(work, "reset", "--hard", c2)

    # ④ 预发布、前导零、Unicode、非递增、重名均拦截
    for bad_ver in ("v1.2.0-rc.1", "v01.2.0", "v١.2.0", "v1.0.0", "v1.1.0"):
        r_bad = run_rel(bad_ver, "-m", "release", "--dry-run")
        assert r_bad.returncode != 0, f"expected reject for {bad_ver}, got rc=0"

    # ⑤ --dry-run 零副作用
    r_dry = run_rel("v1.2.0", "-m", "预演说明", "--dry-run")
    assert r_dry.returncode == 0
    assert "[dry-run]" in r_dry.stdout
    assert "v1.2.0" not in _git_cmd(work, "tag", "-l").splitlines()
    assert "v1.2.0" not in _git_cmd(bare, "tag", "-l").splitlines()

    def wait_until_confirm_prompt(proc: subprocess.Popen, timeout_sec: float = 10.0) -> str:
        """同步读取 stdout 直到确认提示出现，消除固定 sleep 竞态。"""
        import select

        buf = ""
        deadline = time.monotonic() + timeout_sec
        fd = proc.stdout.fileno()
        while time.monotonic() < deadline:
            ready, _, _ = select.select([fd], [], [], 0.05)
            if ready:
                chunk = os.read(fd, 4096).decode("utf-8", errors="replace")
                if not chunk:
                    break
                buf += chunk
                if "确认创建 Annotated Tag" in buf:
                    return buf
            elif proc.poll() is not None:
                break
        raise AssertionError(f"未在 {timeout_sec}s 内收到发版确认提示，当前输出：{buf!r}")

    # ⑥ 交互确认等待期间本地 HEAD 变化 -> 二次核验中止打标！
    proc = subprocess.Popen(
        [bash_bin, release_sh, "v1.2.0", "-m", "竞态测试"],
        cwd=str(work),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    wait_until_confirm_prompt(proc)
    (work / "race.txt").write_text("race\n", encoding="utf-8")
    _git_cmd(work, "add", "race.txt")
    _git_cmd(work, "commit", "-m", "commit during confirm")
    out_race_b, err_race_b = proc.communicate(b"y\n", timeout=15)
    err_race = err_race_b.decode("utf-8", errors="replace")
    assert proc.returncode != 0, f"expected abort on HEAD change, stdout={out_race_b}, stderr={err_race}"
    assert "确认期间本地 HEAD" in err_race
    assert "v1.2.0" not in _git_cmd(work, "tag", "-l").splitlines()
    assert "v1.2.0" not in _git_cmd(bare, "tag", "-l").splitlines()
    _git_cmd(work, "reset", "--hard", c2)

    # ⑥b CR-C03：远端标签枚举失败（不可被 || true 吞掉）-> 明确中止发版
    fake_bin = tmp_path / "fake_git_bin"
    fake_bin.mkdir()
    real_git = subprocess.run(["which", "git"], capture_output=True, text=True, check=True).stdout.strip()
    git_wrapper = fake_bin / "git"
    git_wrapper.write_text(
        f"#!/usr/bin/env bash\n"
        f"if [[ \"$1\" == \"ls-remote\" && \"$2\" == \"--tags\" ]]; then\n"
        f"  echo 'fatal: simulated remote tag list failure' >&2\n"
        f"  exit 128\n"
        f"fi\n"
        f"exec \"{real_git}\" \"$@\"\n",
        encoding="utf-8",
    )
    git_wrapper.chmod(0o755)
    env_fail_tags = dict(os.environ)
    env_fail_tags["PATH"] = f"{fake_bin}:{env_fail_tags.get('PATH', '')}"
    r_fail_tags = subprocess.run(
        [bash_bin, release_sh, "v1.2.0", "-m", "should fail", "--dry-run"],
        cwd=str(work),
        env=env_fail_tags,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert r_fail_tags.returncode != 0 and "无法读取远端 origin 标签列表" in r_fail_tags.stderr

    # ⑥c CR-C03：确认等待期间远端新增更高版本 Tag -> 二次核验远端约束中止打标！
    pusher = tmp_path / "pusher"
    proc_remote_tag = subprocess.Popen(
        [bash_bin, release_sh, "v1.2.0", "-m", "远端竞态标签测试"],
        cwd=str(work),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    wait_until_confirm_prompt(proc_remote_tag)
    _git_cmd(pusher, "tag", "-a", "v1.3.0", "-m", "higher tag during confirm", c2)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.3.0")
    _, err_rtag_b = proc_remote_tag.communicate(b"y\n", timeout=15)
    err_rtag = err_rtag_b.decode("utf-8", errors="replace")
    assert proc_remote_tag.returncode != 0 and "严格大于当前最新正式版 'v1.3.0'" in err_rtag
    assert "v1.2.0" not in _git_cmd(work, "tag", "-l").splitlines()
    assert "v1.2.0" not in _git_cmd(bare, "tag", "-l").splitlines()
    # 清理临时 v1.3.0 以便继续测试
    _git_cmd(bare, "update-ref", "-d", "refs/tags/v1.3.0")
    _git_cmd(pusher, "tag", "-d", "v1.3.0")

    # ⑥d CR-C03：确认等待期间远端 main 推进新提交 -> 二次核验远端分支中止打标！
    proc_remote_branch = subprocess.Popen(
        [bash_bin, release_sh, "v1.2.0", "-m", "远端竞态分支测试"],
        cwd=str(work),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    wait_until_confirm_prompt(proc_remote_branch)
    (pusher / "remote_race.txt").write_text("remote ahead\n", encoding="utf-8")
    _git_cmd(pusher, "add", "remote_race.txt")
    _git_cmd(pusher, "commit", "-m", "remote advance during confirm")
    _git_cmd(pusher, "push", "origin", "main")
    _, err_rbr_b = proc_remote_branch.communicate(b"y\n", timeout=15)
    err_rbr = err_rbr_b.decode("utf-8", errors="replace")
    assert proc_remote_branch.returncode != 0 and "不一致" in err_rbr
    assert "v1.2.0" not in _git_cmd(work, "tag", "-l").splitlines()
    assert "v1.2.0" not in _git_cmd(bare, "tag", "-l").splitlines()
    # 恢复远端与 pusher 到 c2
    _git_cmd(pusher, "reset", "--hard", c2)
    _git_cmd(pusher, "push", "--force", "origin", "main")

    # ⑦ CR-C03：开启 push.followTags=true 且本地存在未确认可达注释标签 -> 正常确认后仅推 v1.2.0，未授权标签零推送！
    _git_cmd(work, "config", "push.followTags", "true")
    _git_cmd(work, "tag", "-a", "unconfirmed-local-annotated", "-m", "must never be pushed", c2)
    r_ok = run_rel("v1.2.0", "-m", "正式版 1.2.0：支持双通道", stdin_text="y\n")
    assert r_ok.returncode == 0, f"release failed: stdout={r_ok.stdout}, stderr={r_ok.stderr}"
    bare_tags = _git_cmd(bare, "tag", "-l").splitlines()
    assert "v1.2.0" in bare_tags
    assert "unconfirmed-local-annotated" not in bare_tags
    assert _git_cmd(bare, "cat-file", "-t", "refs/tags/v1.2.0") == "tag"
    assert _git_cmd(bare, "rev-parse", "refs/tags/v1.2.0^{commit}") == c2
    tag_msg = _git_cmd(bare, "for-each-ref", "--format=%(contents)", "refs/tags/v1.2.0")
    assert "正式版 1.2.0：支持双通道" in tag_msg


@pytest.mark.asyncio
async def test_cr_c01_channel_switch_during_drain_and_cross_channel_tag_rejection(tmp_path: Path, monkeypatch):
    """CR-C01: branch 拒收携带目标标签的跨通道请求（宿主机与后端双端），慢路径排空结束后提交前复核协议/通道并恢复维护门。"""
    work, _bare, c1, c2 = _init_git_repo_pair(tmp_path)

    # 1. 宿主机更新器处于 branch 模式时，直调 start_apply 携带 expected_target_tag -> 明确 400 拒单（不建作业不构建）
    eng_branch = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token="tok_crc01_host_12345678901234",
        state_file=work / ".updater" / "state.json",
        lock_file=work / ".updater" / "updater.lock",
        cmd_runner=_make_clean_docker_runner(work),
    )
    with pytest.raises(UpdaterError, match="拒绝携带正式版目标标签") as exc_host:
        eng_branch.start_apply(
            job_id="upd_branch_reject_tag",
            expected_target_sha=c2,
            expected_target_tag="v1.1.0",
            triggered_by="admin",
            run_sync=True,
        )
    assert exc_host.value.status_code == 400
    assert eng_branch.get_job("upd_branch_reject_tag") is None

    # 2. 后端容器处于 branch 模式时，旧弹窗携带 expected_target_tag 提交 -> 明确拒单且不调用宿主机
    api_engine, _factory, client, user_holder = await _make_api_env(
        monkeypatch, enabled=True, allowed_users="superadmin", updater_url="http://mock", channel="branch"
    )
    from app.services import system_update_service as sus_mod

    svc = sus_mod.system_update_service
    svc.drain_poll_interval_seconds = 0.02
    user_holder["id"] = 1
    monkeypatch.setenv("APP_GIT_SHA", c1)

    apply_calls: list[dict] = []
    health_state = {"payload": {"status": "ok", "branch": "main", "channel": "branch", "mount_isolated": True}}

    async def fake_req(method, path, *, json_body=None, timeout=10.0):
        if method == "GET" and path == "/health":
            return dict(health_state["payload"])
        if method == "POST" and path == "/apply":
            apply_calls.append(dict(json_body or {}))
            return {"job": {"job_id": json_body["job_id"], "status": "queued"}}
        if method == "GET" and path.startswith("/jobs/"):
            return {"job": {"job_id": path.split("/")[-1], "status": "failed", "failed_stage": "building"}}
        return {}

    monkeypatch.setattr(svc, "_request_updater", fake_req)

    try:
        r_stale_modal = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": False},
            )
        ).json()
        assert r_stale_modal["success"] is False
        assert "拒绝携带正式版目标标签" in r_stale_modal["message"]
        assert apply_calls == []
        assert maintenance_gate.state == MaintenanceState.IDLE

        # 显式 branch 不带目标标签对旧协议（无 channel）保持兼容放行
        health_state["payload"] = {"status": "ok", "branch": "main", "mount_isolated": True}
        r_legacy_ok = (
            await client.post(
                "/api/system-updates/apply",
                json={"expected_target_sha": c2, "wait_for_drain": False},
            )
        ).json()
        assert r_legacy_ok["success"] is True and len(apply_calls) == 1
        assert "expected_target_tag" not in apply_calls[-1]
        await svc.shutdown()
        maintenance_gate.reset_for_tests()
        apply_calls.clear()

        # 3. 慢路径排空期间宿主机从 tag 切换为 branch 或回退旧协议 -> 提交前复核拒单、零构建、维护门恢复 idle 并留存失败记录
        tag_settings = SimpleNamespace(
            ADMIN_USERNAME="superadmin",
            SYSTEM_UPDATE_ENABLED=True,
            SYSTEM_UPDATE_ALLOWED_USERS="superadmin",
            SYSTEM_UPDATE_SOCKET_PATH="/tmp/x.sock",
            SYSTEM_UPDATE_URL="http://mock",
            SYSTEM_UPDATE_TOKEN="tok_test_12345678901234567890",
            SYSTEM_UPDATE_CHANNEL="tag",
            SYSTEM_UPDATE_BRANCH="main",
            SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=5,
        )
        monkeypatch.setattr("app.services.system_update_service.get_settings", lambda: tag_settings)

        for mid_drain_health, expected_err_kw in (
            ({"status": "ok", "branch": "main", "channel": "branch", "mount_isolated": True}, "不一致"),
            ({"status": "ok", "branch": "main", "mount_isolated": True}, "旧版本"),
        ):
            health_state["payload"] = {"status": "ok", "branch": "main", "channel": "tag", "mount_isolated": True}
            admit = await maintenance_gate.try_admit("direct_send")
            assert admit is not None
            r_drain = (
                await client.post(
                    "/api/system-updates/apply",
                    json={"expected_target_sha": c2, "expected_target_tag": "v1.1.0", "wait_for_drain": True},
                )
            ).json()
            assert r_drain["success"] is True and r_drain["data"]["status"] == "draining"
            drain_id = r_drain["data"]["drain_id"]

            # 排空等待期间宿主机重启切换为 branch / legacy_branch
            health_state["payload"] = mid_drain_health
            await admit.release()

            for _ in range(50):
                if maintenance_gate.state == MaintenanceState.IDLE:
                    break
                await asyncio.sleep(0.02)
            assert maintenance_gate.state == MaintenanceState.IDLE
            assert apply_calls == []
            rec = svc._drain_records[drain_id]
            assert rec["status"] == "failed" and rec["failed_stage"] == "preflight"
            assert expected_err_kw in (rec.get("error") or "")
            await svc.shutdown()
            maintenance_gate.reset_for_tests()
    finally:
        await svc.shutdown()
        maintenance_gate.reset_for_tests()
        await client.aclose()
        app.dependency_overrides.clear()
        await api_engine.dispose()


def test_cr_c02_optional_tag_sync_timeout_degradation_and_required_fail_closed(tmp_path: Path):
    """CR-C02: branch 可选标签 fetch 超时优雅降级（禁用旧缓存、提示告警、check 与 apply 均不失败）；tag 与必需分支超时仍 Fail-Closed。"""
    work, _bare, c1, c2 = _init_git_repo_pair(tmp_path)
    pusher = tmp_path / "pusher"
    _git_cmd(pusher, "tag", "-a", "v1.0.0", "-m", "v1.0", c1)
    _git_cmd(pusher, "push", "origin", "refs/tags/v1.0.0")

    # 先同步一次让专属空间存在旧缓存 v1.0.0，用于验证超时降级时绝不复用旧缓存！
    _git_cmd(work, "fetch", "--no-tags", "--prune", "origin", "+refs/tags/*:refs/telegram-updater/remote-tags/*")
    assert _git_cmd(work, "for-each-ref", "--format=%(refname:lstrip=3)", "refs/telegram-updater/remote-tags") == "v1.0.0"

    ok_body = json.dumps({"success": True, "data": {"status": "healthy", "database": "ok", "redis": "ok"}})
    build_cmds: list[list[str]] = []

    def make_timeout_runner(timeout_on: str, *, inspect_env_fn=None):
        base_runner = _make_clean_docker_runner(
            work,
            inspect_env_provider=inspect_env_fn,
            build_capture=build_cmds,
        )

        def _runner(args, cwd=None, timeout=60):
            if args[0] == "git" and "fetch" in args:
                joined = " ".join(args)
                if timeout_on == "tags" and "refs/telegram-updater/remote-tags/" in joined:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=timeout)
                if timeout_on == "branch" and "refs/heads/main:refs/remotes/origin/main" in joined:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=timeout)
            return base_runner(args, cwd=cwd, timeout=timeout)

        return _runner

    # 1. branch 通道仅可选标签 fetch 超时 -> check_updates 降级成功且禁用旧 v1.0.0 缓存
    expected_dev_c1 = f"dev+{c1[:8]}"
    expected_dev_c2 = f"dev+{c2[:8]}"
    eng_br = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="branch",
        token="tok_crc02_branch_1234567890123",
        state_file=work / ".updater" / "state_br.json",
        lock_file=work / ".updater" / "updater_br.lock",
        health_timeout_seconds=0.5,
        health_poll_interval_seconds=0.05,
        cmd_runner=make_timeout_runner(
            "tags",
            inspect_env_fn=lambda: [f"APP_GIT_SHA={c2}", f"APP_VERSION={expected_dev_c2}"],
        ),
        http_getter=lambda url, timeout=5.0: (
            (200, "<!doctype html><html></html>") if url.endswith(":18080/") else (200, ok_body)
        ),
    )
    chk_br = eng_br.check_updates()
    assert chk_br["update_available"] is True
    assert chk_br["current_version"] == expected_dev_c1  # 禁用了旧 v1.0.0 缓存
    assert chk_br["latest_version"] == expected_dev_c2
    assert "超时" in (chk_br["warning"] or "")

    # 2. branch 通道仅可选标签 fetch 超时 -> start_apply 仍可降级成功完成更新
    job_br = eng_br.start_apply(
        job_id="upd_br_tag_timeout",
        expected_target_sha=c2,
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_br["status"] == "succeeded", f"unexpected failure: {job_br}"
    assert job_br["from_version"] == expected_dev_c1
    assert job_br["to_version"] == expected_dev_c2
    assert f"APP_VERSION={expected_dev_c2}" in build_cmds[0]
    assert "降级" in (job_br.get("log_tail") or "")
    assert _git_cmd(work, "rev-parse", "HEAD") == c2

    # 回到 c1 测 Fail-Closed 场景
    _git_cmd(work, "reset", "--hard", c1)

    # 3. tag 通道标签 fetch 超时 -> check 与 apply 均 Fail-Closed 报错
    eng_tag_to = HostUpdaterEngine(
        repo_dir=work,
        branch="main",
        channel="tag",
        token="tok_crc02_tag_123456789012345",
        state_file=work / ".updater" / "state_tag.json",
        lock_file=work / ".updater" / "updater_tag.lock",
        cmd_runner=make_timeout_runner("tags"),
    )
    with pytest.raises(UpdaterError, match="超时") as exc_tag_chk:
        eng_tag_to.check_updates()
    assert exc_tag_chk.value.stage == "fetching"

    job_tag_to = eng_tag_to.start_apply(
        job_id="upd_tag_timeout",
        expected_target_sha=c2,
        expected_target_tag="v1.1.0",
        triggered_by="superadmin",
        run_sync=True,
    )
    assert job_tag_to["status"] == "failed" and job_tag_to["failed_stage"] == "fetching"
    assert "超时" in (job_tag_to.get("error") or "")

    # 4. 必需分支 fetch 超时 -> branch 与 tag 通道均 Fail-Closed 报错
    for ch in ("branch", "tag"):
        eng_br_to = HostUpdaterEngine(
            repo_dir=work,
            branch="main",
            channel=ch,
            token="tok_crc02_bto_123456789012345",
            state_file=work / ".updater" / f"state_bto_{ch}.json",
            lock_file=work / ".updater" / f"updater_bto_{ch}.lock",
            cmd_runner=make_timeout_runner("branch"),
        )
        with pytest.raises(UpdaterError, match="超时") as exc_bto:
            eng_br_to.check_updates()
        assert exc_bto.value.stage == "fetching"

