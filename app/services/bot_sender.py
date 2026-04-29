class BotSender:
    def __init__(self):
        self._bots: dict[str, object] = {}

    async def _ensure_bot(self, bot_token: str):
        normalized_token = (bot_token or "").strip()
        if not normalized_token:
            raise ValueError("Bot token not configured")
        if normalized_token not in self._bots:
            from aiogram import Bot
            from aiogram.client.default import DefaultBotProperties
            from aiogram.enums import ParseMode

            self._bots[normalized_token] = Bot(
                token=normalized_token,
                default=DefaultBotProperties(parse_mode=ParseMode.HTML),
            )
        return self._bots[normalized_token]

    async def send_message(self, bot_token: str, chat_id: int | str, text: str) -> dict:
        from loguru import logger

        bot = await self._ensure_bot(bot_token)
        try:
            msg = await bot.send_message(chat_id=chat_id, text=text)
            logger.info(f"Bot message sent to {chat_id}")
            return {"success": True, "message_id": msg.message_id}
        except Exception as e:
            logger.error(f"Bot send failed to {chat_id}: {e}")
            raise

    async def close(self, bot_token: str | None = None):
        if bot_token is not None:
            normalized_token = (bot_token or "").strip()
            bot = self._bots.pop(normalized_token, None)
            if bot:
                await bot.session.close()
            return

        for bot in self._bots.values():
            await bot.session.close()
        self._bots.clear()


bot_sender = BotSender()
