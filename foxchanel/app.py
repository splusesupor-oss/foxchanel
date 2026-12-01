from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any

from .core import (
    Registry,
    UserFacingError,
    channel_link_from_text,
    is_authorized,
    normalize_channel_link,
    parse_command,
)

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = Path(os.getenv("FOXCHANEL_STATE_PATH", str(ROOT / "data" / "state.json")))
OWNER_CONFIG = ROOT / "config" / "owner.json"


def load_local_env() -> None:
    """Read this repository's .env without ever consulting other bot configs."""
    path = ROOT / ".env"
    try:
        rows = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for row in rows:
        if not row or row.lstrip().startswith("#") or "=" not in row:
            continue
        key, value = row.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def load_owner_id() -> int:
    try:
        value = json.loads(OWNER_CONFIG.read_text(encoding="utf-8"))["user_id"]
        return int(value)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as error:
        raise RuntimeError("شناسهٔ مالک سراسری در config/owner.json معتبر نیست.") from error


def invite_hash(link: str) -> tuple[str, str]:
    return normalize_channel_link(link)


class FoxChanel:
    """Three bounded worker queues keep owner, setup and publish work independent."""

    def __init__(self, client: Any, global_owner_id: int, state_path: Path = STATE_PATH):
        self.client = client
        self.global_owner_id = global_owner_id
        self.registry = Registry(state_path)
        self.queues: dict[str, asyncio.Queue] = {
            "owner": asyncio.Queue(maxsize=32),
            "channel": asyncio.Queue(maxsize=32),
            "send": asyncio.Queue(maxsize=32),
        }
        self.channel_cache: dict[str, Any] = {}
        self.workers: list[asyncio.Task] = []

    async def start(self) -> None:
        await self.registry.load()
        for kind, queue in self.queues.items():
            self.workers.append(asyncio.create_task(self._worker(kind, queue), name=f"foxchanel-{kind}"))

    async def close(self) -> None:
        for task in self.workers:
            task.cancel()
        if self.workers:
            await asyncio.gather(*self.workers, return_exceptions=True)

    async def on_message(self, event: Any) -> None:
        parsed = parse_command(getattr(event, "raw_text", "") or "")
        if not parsed:
            return
        kind, argument = parsed
        if kind == "activate":
            try:
                replied = await event.get_reply_message()
                if replied is None:
                    raise UserFacingError("روی پیام لینک کانال ریپلای کنید و «فعال سازی» بفرستید.")
                argument = channel_link_from_text(getattr(replied, "raw_text", "") or "")
                kind = "channel"
            except UserFacingError as error:
                await event.reply(str(error))
                return
        group_id = getattr(event, "chat_id", None)
        sender_id = getattr(event, "sender_id", None)
        if group_id is None or getattr(event, "is_private", False):
            await event.reply("این فرمان فقط در گروه مدیریتی قابل استفاده است.")
            return
        try:
            group_id, sender_id = int(group_id), int(sender_id) if sender_id is not None else None
        except (TypeError, ValueError):
            await event.reply("شناسهٔ گروه یا فرستنده قابل تشخیص نیست.")
            return

        record = await self.registry.group(group_id)
        owners = [int(x) for x in record.get("owners", [])]
        if kind == "owner":
            if sender_id != self.global_owner_id:
                await event.reply("فقط مالک سراسری می‌تواند مالک گروه را ثبت کند.")
                return
        elif not is_authorized(self.global_owner_id, owners, sender_id):
            return

        queue = self.queues[kind]
        try:
            queue.put_nowait((event, group_id, sender_id, argument))
        except asyncio.QueueFull:
            await event.reply("صف این دسته از فرمان‌ها موقتاً پر است؛ کمی بعد دوباره تلاش کنید.")

    async def _worker(self, kind: str, queue: asyncio.Queue) -> None:
        while True:
            event, group_id, sender_id, argument = await queue.get()
            try:
                if kind == "owner":
                    await self._register_owner(event, group_id)
                elif kind == "channel":
                    await self._register_channel(event, group_id, argument)
                else:
                    await self._send_message(event, group_id, argument)
            except asyncio.CancelledError:
                raise
            except UserFacingError as error:
                await event.reply(str(error))
            except Exception as error:
                # Deliberately avoid logging message text, links, session data or RPC payloads.
                await event.reply(f"عملیات انجام نشد ({type(error).__name__}). جزئیات محرمانه در لاگ ذخیره نمی‌شود.")
            finally:
                queue.task_done()

    async def _register_owner(self, event: Any, group_id: int) -> None:
        reply = await event.get_reply_message()
        user_id = getattr(reply, "sender_id", None) if reply else None
        if user_id is None:
            await event.reply("برای ثبت مالک، روی پیام همان شخص ریپلای کنید و «ثبت مالک» بفرستید.")
            return
        await self.registry.set_owner(group_id, int(user_id))
        await event.reply("✅ مالک این گروه و کانالِ متصل ثبت شد.")

    async def _resolve_channel(self, link: str) -> Any:
        cached = self.channel_cache.get(link)
        if cached is not None:
            return cached
        try:
            kind, target = invite_hash(link)
        except ValueError as error:
            raise UserFacingError(str(error)) from None
        if kind == "public":
            entity = await self.client.get_entity(target)
        else:
            from splusthon.tl import functions
            result = await self.client(functions.messages.CheckChatInviteRequest(hash=target))
            chat = getattr(result, "chat", None)
            if chat is None:
                raise UserFacingError("حساب سشن‌دار عضو این کانال خصوصی نیست؛ لینک فقط بررسی شد و عضویت خودکار انجام نمی‌شود.")
            entity = chat
        if entity is None:
            raise ValueError("کانال از روی لینک پیدا نشد.")
        self.channel_cache[link] = entity
        return entity

    async def _register_channel(self, event: Any, group_id: int, link: str) -> None:
        # Validate before changing persistent association; never auto-join invite links.
        await self._resolve_channel(link)
        await self.registry.set_channel(group_id, link)
        await event.reply("✅ کانال برای همین گروه ثبت شد. حساب سشن‌دار باید از قبل عضو و ادمینِ کانال باشد.")

    async def _send_message(self, event: Any, group_id: int, text: str) -> None:
        record = await self.registry.group(group_id)
        link = record.get("channel")
        if not link:
            await event.reply("ابتدا کانال همین گروه را با «ثبت کانال [لینک]» ثبت کنید.")
            return
        entity = await self._resolve_channel(link)
        await self.client.send_message(entity, text)
        await event.reply("✅ پیام در کانال ارسال شد.")


async def run() -> None:
    load_local_env()
    session_string = os.getenv("FOXCHANEL_SESSION_STRING", "").strip()
    if not session_string:
        raise SystemExit("FOXCHANEL_SESSION_STRING تنظیم نیست؛ ابتدا python login_session.py را اجرا کنید.")
    try:
        from splusthon import SoroushClient, events
        from splusthon.sessions import StringSession
    except ImportError as error:
        raise SystemExit("وابستگی SPlusthon نصب نیست؛ requirements.txt را نصب کنید.") from error

    # Never fall back to any generic/other bot session variable.
    api_id, api_hash = os.getenv("FOXCHANEL_API_ID"), os.getenv("FOXCHANEL_API_HASH")
    if api_id and api_hash:
        client = SoroushClient(StringSession(session_string), int(api_id), api_hash, sequential_updates=False)
    else:
        client = SoroushClient(StringSession(session_string), sequential_updates=False)
    logging.getLogger("splusthon").setLevel(logging.WARNING)
    app = FoxChanel(client, load_owner_id())
    try:
        await client.connect()
        if not await client.is_user_authorized():
            raise SystemExit("نشست Foxchanel مجاز نیست؛ ابزار ورود را برای همین حساب اختصاصی دوباره اجرا کنید.")
        await app.start()
        client.add_event_handler(app.on_message, events.NewMessage(incoming=True))
        print("foxchanel فعال است؛ متن پیام‌ها و اطلاعات نشست در لاگ چاپ نمی‌شود.")
        await client.run_until_disconnected()
    finally:
        await app.close()
        await client.disconnect()


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("foxchanel متوقف شد.")


if __name__ == "__main__":
    main()
