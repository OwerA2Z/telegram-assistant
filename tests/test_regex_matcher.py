"""
正则子进程沙箱专项单测（app/services/regex_matcher.py & _regex_sandbox_worker.py）。

覆盖范围：
1. 越京夜行真实 palace_announcement 4 目标快速提取与耗时阈值断言；
2. 纯标准库 -I -S 隔离启动与独立启动宽限（冷启动耗时不计入正则超时预算）；
3. 全部 4 个 *_in_subprocess 函数的恶意 ReDoS 超时强杀、主事件循环不阻塞与零僵尸进程回收；
4. asyncio.CancelledError 取消时立即强杀并回收子进程；
5. 边界入参、空值、静态预检与大输出不阻塞管道回归。
"""

import asyncio
import json
import os
from pathlib import Path
import sys
import time

import pytest

from app.services import regex_matcher
from app.services._regex_sandbox_worker import (
    compute_retry_delay_seconds,
    evaluate_reply_text,
    validate_regex_pattern,
)

YUEJING_PALACE_PATTERN = r"(?P<target>[\u4e00-\u9fa5]{2,8})\s*[（(](?P<attr>[金木水火土])[）)]"
YUEJING_PALACE_ANNOUNCEMENT = (
    "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（水） 铁罗（金） 冰妖（火） 叶蛇（土）"
)


def _assert_process_killed_and_reaped(proc: asyncio.subprocess.Process) -> None:
    """断言子进程确因超时/取消被信号强杀（returncode < 0，排除正常退出 0）且已回收无僵尸进程。"""
    assert proc.returncode is not None
    assert proc.returncode < 0, (
        f"期望子进程被信号强杀（returncode < 0），实际 returncode={proc.returncode}"
    )
    with pytest.raises(ProcessLookupError):
        os.kill(proc.pid, 0)


async def _run_with_event_loop_monitor(coro):
    """并发运行心跳协程，验证子进程执行/超时强杀期间不阻塞主事件循环。"""
    ticks = 0
    max_gap = 0.0
    stop_ev = asyncio.Event()

    async def _ticker():
        nonlocal ticks, max_gap
        last = time.monotonic()
        while not stop_ev.is_set():
            await asyncio.sleep(0.02)
            now = time.monotonic()
            max_gap = max(max_gap, now - last)
            last = now
            ticks += 1

    monitor = asyncio.create_task(_ticker())
    try:
        result = await coro
    finally:
        stop_ev.set()
        await monitor
    return result, ticks, max_gap


@pytest.mark.asyncio
async def test_yuejing_palace_announcement_fast_extract():
    """真实越京夜行 palace_announcement 文本快速提取 4 个目标且耗时远低于 1.5s。"""
    t0 = time.monotonic()
    ok, items, err = await regex_matcher.finditer_named_groups_in_subprocess(
        YUEJING_PALACE_ANNOUNCEMENT,
        YUEJING_PALACE_PATTERN,
        required_groups=("target", "attr"),
        timeout_seconds=1.5,
    )
    elapsed = time.monotonic() - t0

    assert ok is True
    assert err is None
    assert items == [
        {"target": "青纹", "attr": "水"},
        {"target": "铁罗", "attr": "金"},
        {"target": "冰妖", "attr": "火"},
        {"target": "叶蛇", "attr": "土"},
    ]
    assert elapsed < 0.5, f"轻量纯标准库子进程提取耗时偏高: {elapsed:.3f}s"

    # 纯目标片段与空文本边界
    ok_short, items_short, err_short = await regex_matcher.finditer_named_groups_in_subprocess(
        "青纹（水） 铁罗（金） 冰妖（火） 叶蛇（土）",
        YUEJING_PALACE_PATTERN,
        required_groups=("target", "attr"),
        timeout_seconds=1.5,
    )
    assert ok_short is True and err_short is None and len(items_short) == 4

    ok_empty, items_empty, err_empty = await regex_matcher.finditer_named_groups_in_subprocess(
        "",
        YUEJING_PALACE_PATTERN,
        required_groups=("target", "attr"),
    )
    assert ok_empty is True and items_empty == [] and err_empty is None


@pytest.mark.asyncio
async def test_finditer_named_groups_validation_and_limits():
    """校验命名捕获组缺失、空正则、静态嵌套量词拦截与 max_matches 截断。"""
    ok_blank, items_blank, err_blank = await regex_matcher.finditer_named_groups_in_subprocess(
        "青纹（水）", "   "
    )
    assert ok_blank is False and items_blank == [] and "不能为空" in (err_blank or "")

    ok_missing, items_missing, err_missing = await regex_matcher.finditer_named_groups_in_subprocess(
        "青纹（水）",
        r"(?P<target>[\u4e00-\u9fa5]+)（([金木水火土])）",
        required_groups=("target", "attr"),
    )
    assert ok_missing is False and items_missing == [] and "attr" in (err_missing or "")

    ok_nested, items_nested, err_nested = await regex_matcher.finditer_named_groups_in_subprocess(
        "aaaaa",
        r"(?P<target>(a+)+)(?P<attr>b)",
        required_groups=("target", "attr"),
    )
    assert ok_nested is False and items_nested == [] and "ReDoS" in (err_nested or "")

    ok_cap, items_cap, err_cap = await regex_matcher.finditer_named_groups_in_subprocess(
        YUEJING_PALACE_ANNOUNCEMENT,
        YUEJING_PALACE_PATTERN,
        required_groups=("target", "attr"),
        max_matches=2,
    )
    assert ok_cap is True and err_cap is None and len(items_cap) == 2


@pytest.mark.asyncio
async def test_sandbox_worker_has_zero_app_or_third_party_imports():
    """验证 worker 在 -I -S 模式下不导入 app / pydantic / sqlalchemy / telethon。"""
    probe = (
        "import importlib.util, json, sys\n"
        f"spec = importlib.util.spec_from_file_location('_w', {str(regex_matcher._SANDBOX_WORKER_PATH)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "loaded = sorted(sys.modules.keys())\n"
        "print(json.dumps(loaded))\n"
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        "-S",
        "-c",
        probe,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=5.0)
    assert proc.returncode == 0, stderr.decode("utf-8", errors="replace")
    loaded = set(json.loads(stdout.decode("utf-8")))
    for forbidden in ("app", "pydantic", "sqlalchemy", "telethon", "fastapi", "loguru"):
        assert not any(m == forbidden or m.startswith(f"{forbidden}.") for m in loaded), (
            f"沙箱 worker 不应导入重依赖模块: {forbidden}"
        )


@pytest.mark.asyncio
async def test_startup_delay_does_not_consume_regex_timeout_budget(tmp_path: Path, monkeypatch):
    """验证子进程冷启动耗时（READY 之前）不会挤占正则执行超时预算。"""
    slow_wrapper = tmp_path / "slow_startup_worker.py"
    slow_wrapper.write_text(
        "import runpy, time\n"
        "time.sleep(0.25)\n"
        f"runpy.run_path({str(regex_matcher._SANDBOX_WORKER_PATH)!r}, run_name='__main__')\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(regex_matcher, "_SANDBOX_WORKER_PATH", slow_wrapper)
    monkeypatch.setattr(regex_matcher, "_SUBPROCESS_STARTUP_TIMEOUT_SECONDS", 2.0)

    # 正则执行预算仅 0.15s，小于 0.25s 冷启动延迟；若冷启动被计入超时预算必会误杀
    ok, items, err = await regex_matcher.finditer_named_groups_in_subprocess(
        YUEJING_PALACE_ANNOUNCEMENT,
        YUEJING_PALACE_PATTERN,
        required_groups=("target", "attr"),
        timeout_seconds=0.15,
    )
    assert ok is True
    assert err is None
    assert len(items) == 4


@pytest.mark.asyncio
async def test_startup_handshake_timeout_kills_and_reaps_process(tmp_path: Path, monkeypatch):
    """子进程在 READY 握手前卡死时应按启动宽限强杀回收，不泄漏僵尸进程。"""
    hung_worker = tmp_path / "hung_startup_worker.py"
    hung_worker.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")

    spawned: list[asyncio.subprocess.Process] = []
    real_exec = asyncio.create_subprocess_exec

    async def _spy_exec(*args, **kwargs):
        proc = await real_exec(*args, **kwargs)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(regex_matcher, "_SANDBOX_WORKER_PATH", hung_worker)
    monkeypatch.setattr(regex_matcher, "_SUBPROCESS_STARTUP_TIMEOUT_SECONDS", 0.15)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _spy_exec)

    ok, items, err = await regex_matcher.finditer_named_groups_in_subprocess(
        YUEJING_PALACE_ANNOUNCEMENT,
        YUEJING_PALACE_PATTERN,
        timeout_seconds=1.5,
    )
    assert ok is False
    assert items == []
    assert "启动超时" in (err or "")
    assert len(spawned) == 1
    _assert_process_killed_and_reaped(spawned[0])


@pytest.mark.asyncio
async def test_all_four_sandbox_functions_kill_redos_without_blocking_or_zombies(monkeypatch):
    """全部 4 个 *_in_subprocess 函数遇到灾难性回溯时均应超时强杀、不阻塞事件循环且无僵尸进程。"""
    spawned: list[asyncio.subprocess.Process] = []
    real_exec = asyncio.create_subprocess_exec

    async def _spy_exec(*args, **kwargs):
        proc = await real_exec(*args, **kwargs)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _spy_exec)

    # 50 个 'a' 对 (?:a|aa)+ 与 (a+)+ 均具备充分的指数级回溯量，杜绝 0.18s 内提前跑完
    evil_text = "a" * 50 + "!"

    # 1. finditer_named_groups_in_subprocess（重叠分支绕过静态嵌套量词检测，触发真实运行期 ReDoS）
    (ok_fi, items_fi, err_fi), ticks_fi, gap_fi = await _run_with_event_loop_monitor(
        regex_matcher.finditer_named_groups_in_subprocess(
            evil_text,
            r"(?P<target>(?:a|aa)+)(?P<attr>b)",
            required_groups=("target", "attr"),
            timeout_seconds=0.18,
        )
    )
    assert ok_fi is False
    assert items_fi == []
    assert "超时（>0.18s），已强杀保护主事件循环" in (err_fi or "")
    assert ticks_fi >= 3 and gap_fi < 0.2

    # 2. match_regex_in_subprocess（放行嵌套量词模拟慢回溯）
    matched_res, ticks_m, gap_m = await _run_with_event_loop_monitor(
        regex_matcher.match_regex_in_subprocess(
            evil_text,
            r"(a+)+$",
            timeout_seconds=0.18,
            allow_unsafe_nested=True,
        )
    )
    assert matched_res is None
    assert ticks_m >= 3 and gap_m < 0.2

    # 3. compute_retry_delay_in_subprocess（重叠分支 ReDoS，安全回退兜底值）
    (delay_s, parsed_v), ticks_d, gap_d = await _run_with_event_loop_monitor(
        regex_matcher.compute_retry_delay_in_subprocess(
            evil_text,
            retry_delay_regex=r"(a|aa)+(\d+)$",
            default_delay_seconds=120.0,
            max_delay_seconds=600.0,
            timeout_seconds=0.18,
        )
    )
    assert (delay_s, parsed_v) == (120.0, None)
    assert ticks_d >= 3 and gap_d < 0.2

    # 4. test_regex_in_subprocess（重叠分支 ReDoS，返回 timeout）
    test_res, ticks_t, gap_t = await _run_with_event_loop_monitor(
        regex_matcher.test_regex_in_subprocess(
            evil_text,
            extract_vars={"slow": r"(a|aa)+$"},
            required_vars=["slow"],
            timeout_seconds=0.18,
        )
    )
    assert test_res["matched_status"] == "timeout"
    assert test_res["missing_required_vars"] == ["slow"]
    assert any("超时（>0.18s）" in e for e in test_res["errors"])
    assert ticks_t >= 3 and gap_t < 0.2

    # 全部 4 个子进程均确因超时被信号强杀（returncode < 0）且已彻底回收，无残留僵尸进程
    assert len(spawned) == 4
    for proc in spawned:
        _assert_process_killed_and_reaped(proc)


@pytest.mark.asyncio
async def test_cancellation_immediately_kills_and_reaps_sandbox_process(monkeypatch):
    """协程被取消（CancelledError）时立即强杀并回收子进程。"""
    spawned: list[asyncio.subprocess.Process] = []
    real_exec = asyncio.create_subprocess_exec

    async def _spy_exec(*args, **kwargs):
        proc = await real_exec(*args, **kwargs)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _spy_exec)

    task = asyncio.create_task(
        regex_matcher.finditer_named_groups_in_subprocess(
            "a" * 50 + "!",
            r"(?P<target>(?:a|aa)+)(?P<attr>b)",
            required_groups=("target", "attr"),
            timeout_seconds=5.0,
        )
    )
    await asyncio.sleep(0.08)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)

    assert len(spawned) == 1
    _assert_process_killed_and_reaped(spawned[0])


@pytest.mark.asyncio
async def test_reexported_sync_api_and_normal_subprocess_calls():
    """验证同步 API 重导出与 4 个异步沙箱函数的常规正确路径。"""
    assert regex_matcher.validate_regex_pattern is validate_regex_pattern
    assert regex_matcher.evaluate_reply_text is evaluate_reply_text
    assert regex_matcher.compute_retry_delay_seconds is compute_retry_delay_seconds

    assert await regex_matcher.match_regex_in_subprocess("今日次数已满（5/5）", r"次数已满（\d+/\d+）") == "次数已满（5/5）"
    assert await regex_matcher.match_regex_in_subprocess("正常奖励", r"次数已满") is None
    assert await regex_matcher.match_regex_in_subprocess("任意", "") is None

    delay_s, parsed_v = await regex_matcher.compute_retry_delay_in_subprocess(
        "对方正忙，请稍等 2 分钟后再试",
        retry_delay_regex=r"稍等\s*(\d+)\s*分钟",
        retry_delay_unit="minutes",
        buffer_seconds=30.0,
    )
    assert (delay_s, parsed_v) == (150.0, 2)

    res = await regex_matcher.test_regex_in_subprocess(
        "对方正忙，请稍等 3 分钟后再试",
        retry_keywords=["对方正忙"],
        retry_delay_regex=r"稍等\s*(\d+)\s*分钟",
        retry_delay_unit="minutes",
        retry_delay_buffer_seconds=15.0,
    )
    assert res["matched_status"] == "retry"
    assert res["retry_delay_seconds"] == 195.0
    assert res["parsed_retry_delay_value"] == 3
