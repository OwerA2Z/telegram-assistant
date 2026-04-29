import asyncio
import re
from dataclasses import dataclass

import httpx
from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramConflictError
from aiogram.filters import Command
from aiogram.methods import GetUpdates
from loguru import logger

from app.db.session import async_session_factory
from app.models.account import Account, AccountType
from app.models.bot_reply_rule import ChatType, MatchType
from app.services.account_service import AccountService
from app.services.bot_reply_service import BotReplyService
from app.services.bot_sender import bot_sender
from app.services.group_service import GroupService


def _match_rule(rule, text: str) -> bool:
    if rule.match_type == MatchType.EXACT:
        return text.strip().lower() == rule.keyword.strip().lower()
    if rule.match_type == MatchType.CONTAINS:
        return rule.keyword.strip().lower() in text.strip().lower()
    if rule.match_type == MatchType.REGEX:
        try:
            return bool(re.search(rule.keyword, text, re.IGNORECASE))
        except re.error:
            return False
    return False


async def _load_rules(owner_user_id: int) -> list:
    async with async_session_factory() as db:
        return await BotReplyService.get_all(
            db,
            owner_user_id=owner_user_id,
            is_active=True,
        )


@dataclass
class BotPollerRuntime:
    account_id: int
    owner_user_id: int
    bot_token: str
    account_name: str
    bot: Bot
    dispatcher: Dispatcher
    poll_task: asyncio.Task | None = None
    disabled_due_to_conflict: bool = False

    async def cmd_start(self, message: types.Message):
        await message.answer("Bot is running. Send me a message to test auto-reply.")

    async def handle_message(self, message: types.Message):
        text = message.text or ""
        if not text:
            return

        chat_type = (
            ChatType.GROUP
            if message.chat.type in ("group", "supergroup")
            else ChatType.PRIVATE
        )

        if chat_type == ChatType.GROUP:
            async with async_session_factory() as db:
                # 同一群可能被多个后台分别绑定，这里必须按 Bot 所属后台用户做归属隔离。
                group = await GroupService.get_by_chat_id(
                    db,
                    message.chat.id,
                    owner_user_id=self.owner_user_id,
                )
            if not group:
                return

        rules = await _load_rules(self.owner_user_id)
        if not rules:
            return

        for rule in rules:
            if rule.chat_type != ChatType.BOTH and rule.chat_type != chat_type:
                continue
            if _match_rule(rule, text):
                logger.info(
                    f"Bot reply matched: account_id={self.account_id} rule={rule.id} "
                    f"keyword={rule.keyword} chat_type={chat_type} "
                    f"from={message.from_user.id if message.from_user else '-'}"
                )
                await message.reply(rule.reply_text)
                return

    async def start(self):
        if self.disabled_due_to_conflict:
            logger.warning(f"Bot poller disabled because token is in conflict: account_id={self.account_id}")
            return

        self.dispatcher.message.register(self.cmd_start, Command("start"))
        self.dispatcher.message.register(self.handle_message, F.text)

        logger.info(
            f"Bot poller starting: account_id={self.account_id} "
            f"owner_user_id={self.owner_user_id} name={self.account_name}"
        )
        await self.bot.delete_webhook(drop_pending_updates=False)

        try:
            conflict_detected = await _has_external_get_updates_conflict(self.bot_token)
        except Exception as exc:
            logger.warning(
                f"Bot poller preflight check failed for account_id={self.account_id}, continue startup cautiously: {exc}"
            )
            conflict_detected = False

        if conflict_detected:
            self.disabled_due_to_conflict = True
            logger.error(
                f"Bot poller not started: account_id={self.account_id} "
                "token is already used by another getUpdates consumer."
            )
            await self.bot.session.close()
            return

        self.poll_task = asyncio.create_task(self._run_polling())

    async def _run_polling(self):
        try:
            user = await self.bot.me()
            logger.info(
                f"Run bot polling: account_id={self.account_id} "
                f"bot=@{user.username} id={self.bot.id}"
            )
            get_updates = GetUpdates(timeout=10, allowed_updates=["message"])
            request_timeout = None
            if self.bot.session.timeout:
                request_timeout = int(self.bot.session.timeout + 10)

            while True:
                try:
                    updates = await self.bot(
                        get_updates,
                        request_timeout=request_timeout,
                    )
                except TelegramConflictError:
                    self.disabled_due_to_conflict = True
                    logger.error(
                        f"Bot poller stopped: account_id={self.account_id} "
                        "token is already used by another getUpdates consumer."
                    )
                    return
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        f"Bot polling request failed for account_id={self.account_id}, retry in 3s: {exc}"
                    )
                    await asyncio.sleep(3)
                    continue

                for update in updates:
                    await self.dispatcher.feed_update(self.bot, update)
                    get_updates.offset = update.update_id + 1
        except TelegramConflictError:
            self.disabled_due_to_conflict = True
            logger.error(f"Bot poller stopped: account_id={self.account_id} TelegramConflictError.")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(f"Bot poller stopped unexpectedly for account_id={self.account_id}: {exc}")
        finally:
            try:
                me = await self.bot.me()
                logger.info(
                    f"Bot polling stopped: account_id={self.account_id} "
                    f"bot=@{me.username} id={self.bot.id}"
                )
            except Exception:
                pass

    async def stop(self):
        if self.poll_task:
            self.poll_task.cancel()
            try:
                await self.poll_task
            except asyncio.CancelledError:
                pass
            self.poll_task = None

        try:
            await self.dispatcher.stop_polling()
        except Exception:
            pass

        await self.bot.session.close()
        await bot_sender.close(self.bot_token)


_bot_runtimes: dict[int, BotPollerRuntime] = {}


def _create_runtime(account: Account) -> BotPollerRuntime:
    bot_token = AccountService.get_bot_token(account)
    bot = Bot(
        token=bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dispatcher = Dispatcher()
    return BotPollerRuntime(
        account_id=account.id,
        owner_user_id=account.owner_user_id or 0,
        bot_token=bot_token,
        account_name=account.name or f"Bot {account.id}",
        bot=bot,
        dispatcher=dispatcher,
    )


async def _load_bot_accounts() -> list[Account]:
    async with async_session_factory() as db:
        return await AccountService.get_active_bot_accounts(db)


async def start_bot_pollers():
    await refresh_bot_pollers()


async def refresh_bot_pollers():
    # 账号配置变更频率很低，直接整体重载最稳，避免半更新状态下的 token 串用。
    await stop_bot_pollers()

    accounts = await _load_bot_accounts()
    if not accounts:
        logger.info("No active bot accounts configured, bot pollers not started")
        return

    for account in accounts:
        if account.account_type != AccountType.BOT or not AccountService.get_bot_token(account):
            continue
        runtime = _create_runtime(account)
        _bot_runtimes[account.id] = runtime
        await runtime.start()


async def stop_bot_pollers():
    runtimes = list(_bot_runtimes.values())
    _bot_runtimes.clear()
    for runtime in runtimes:
        await runtime.stop()
    if runtimes:
        logger.info("All bot pollers stopped")


async def _has_external_get_updates_conflict(bot_token: str) -> bool:
    url = f"https://api.telegram.org/bot{bot_token}/getUpdates"
    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.get(url, params={"timeout": 0, "limit": 1})
    payload = response.json()
    return response.status_code == 409 or (
        payload.get("ok") is False and payload.get("error_code") == 409
    )
