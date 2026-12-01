from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from .core import (
    Registry,
    UserFacingError,
    channel_link_from_text,
    is_authorized,
    normalize_channel_link,
    normalize_command_text,
    parse_command,
)

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = Path(os.getenv("FOXCHANEL_STATE_PATH", str(ROOT / "data" / "state.json")))
OWNER_CONFIG = ROOT / "config" / "owner.json"
PHOTO_SESSION_TTL = 900
PHOTO_COMMANDS = {"فعال سازی": "فعال سازی", "فعال‌سازی": "فعال سازی", "ثبت مالک": "ثبت مالک"}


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
            "photo": asyncio.Queue(maxsize=16),
        }
        self.channel_cache: dict[str, Any] = {}
        self.photo_sessions: dict[tuple[int, int], tuple[str, float]] = {}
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
        raw_text = getattr(event, "raw_text", "") or ""
        parsed = parse_command(raw_text)
        group_id = getattr(event, "chat_id", None)
        sender_id = getattr(event, "sender_id", None)
        if group_id is None or getattr(event, "is_private", False):
            if parsed:
                await event.reply("این فرمان فقط در گروه مدیریتی قابل استفاده است.")
            return
        try:
            group_id = int(group_id)
            sender_id = int(sender_id) if sender_id is not None else None
        except (TypeError, ValueError):
            if parsed:
                await event.reply("شناسهٔ گروه یا فرستنده قابل تشخیص نیست.")
            return

        session_key = (group_id, sender_id) if sender_id is not None else None
        pending = self.photo_sessions.get(session_key) if session_key else None
        if pending and time.monotonic() - pending[1] > PHOTO_SESSION_TTL:
            self.photo_sessions.pop(session_key, None)
            pending = None
        if pending and sender_id == self.global_owner_id:
            normalized = normalize_command_text(raw_text)
            if normalized == "لغو تنظیم عکس":
                parsed = ("photo_cancel", "")
            elif self._is_photo_message(getattr(event, "message", None)):
                parsed = ("photo_capture", pending[0])
            elif parsed is None:
                await event.reply("لطفاً عکس را ارسال کنید یا «لغو تنظیم عکس» بنویسید.")
                return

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

        if kind.startswith("photo_"):
            if sender_id != self.global_owner_id:
                await event.reply("فقط مالک سراسری می‌تواند عکس دستورات را تنظیم کند.")
                return
            queue_name = "photo"
        else:
            record = await self.registry.group(group_id)
            owners = [int(x) for x in record.get("owners", [])]
            if kind == "owner":
                if sender_id != self.global_owner_id:
                    await event.reply("فقط مالک سراسری می‌تواند مالک گروه را ثبت کند.")
                    return
            elif not is_authorized(self.global_owner_id, owners, sender_id):
                return
            queue_name = kind

        queue = self.queues[queue_name]
        queued_argument = (kind, argument) if queue_name == "photo" else argument
        try:
            queue.put_nowait((event, group_id, sender_id, queued_argument))
        except asyncio.QueueFull:
            await event.reply("صف این دسته از فرمان‌ها موقتاً پر است؛ کمی بعد دوباره تلاش کنید.")

    @staticmethod
    def _is_photo_message(message: Any) -> bool:
        if message is None:
            return False
        media = getattr(message, "media", None)
        return getattr(message, "photo", None) is not None or type(media).__name__ == "MessageMediaPhoto"

    async def _worker(self, kind: str, queue: asyncio.Queue) -> None:
        while True:
            event, group_id, sender_id, argument = await queue.get()
            try:
                if kind == "owner":
                    await self._register_owner(event, group_id)
                elif kind == "channel":
                    await self._register_channel(event, group_id, argument)
                elif kind == "photo":
                    action, value = argument
                    await self._handle_photo_action(event, group_id, sender_id, action, value)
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

    @staticmethod
    def _display_name(user: Any) -> str:
        if user is None:
            return "شناسایی نشد"
        username = getattr(user, "username", None)
        if username:
            return f"@{username.lstrip('@')}"
        name = " ".join(
            str(value).strip()
            for value in (getattr(user, "first_name", None), getattr(user, "last_name", None))
            if value and str(value).strip()
        )
        return name or getattr(user, "title", None) or "شناسایی نشد"

    @staticmethod
    def _utf16_length(value: str) -> int:
        return len(value.encode("utf-16-le")) // 2

    @classmethod
    def _blockquote_entities(cls, text: str, quoted_lines: set[str]) -> list[Any]:
        from splusthon.tl.types import MessageEntityBlockquote

        entities = []
        offset = 0
        for line in text.split("\n"):
            if line in quoted_lines:
                entities.append(MessageEntityBlockquote(offset=offset, length=cls._utf16_length(line)))
            offset += cls._utf16_length(line) + 1
        return entities

    async def _group_title(self, event: Any) -> str:
        try:
            chat = await event.get_chat()
            return str(getattr(chat, "title", None) or "دریافت نشد")
        except Exception:
            return "دریافت نشد"

    async def _register_owner(self, event: Any, group_id: int) -> None:
        reply = await event.get_reply_message()
        user_id = getattr(reply, "sender_id", None) if reply else None
        if user_id is None:
            await event.reply("برای ثبت مالک، روی پیام همان شخص ریپلای کنید و «ثبت مالک» بفرستید.")
            return
        user = getattr(reply, "sender", None)
        if user is None and hasattr(reply, "get_sender"):
            try:
                user = await reply.get_sender()
            except Exception:
                user = None
        await self.registry.set_owner(group_id, int(user_id))
        record = await self.registry.group(group_id)
        channel_title = "ثبت نشده"
        link = record.get("channel")
        if link:
            try:
                channel = await self._resolve_channel(link)
                channel_title = str(getattr(channel, "title", None) or "دریافت نشد")
            except Exception:
                channel_title = "دریافت نشد"
        lines = [
            f"◓ مالک ثبت شد: {self._display_name(user)}",
            f"◓ نام کانال: {channel_title}",
            f"◓ نام گروه: {await self._group_title(event)}",
        ]
        await self._reply_with_command_photo(event, "ثبت مالک", "\n".join(lines))

    async def _channel_admin_info(self, entity: Any) -> tuple[str, list[str]]:
        from splusthon.tl import functions, types

        channel = await self.client.get_input_entity(entity)
        owner = None
        admins: list[str] = []
        seen_admins: set[int] = set()
        offset = 0
        limit = 100
        for _ in range(10):
            result = await self.client(
                functions.channels.GetParticipantsRequest(
                    channel=channel,
                    filter=types.ChannelParticipantsAdmins(),
                    offset=offset,
                    limit=limit,
                    hash=0,
                )
            )
            users = getattr(result, "users", None) or []
            participants = getattr(result, "participants", None) or []
            user_by_id = {getattr(user, "id", None): user for user in users}
            for participant in participants:
                user_id = getattr(participant, "user_id", None)
                user = user_by_id.get(user_id)
                participant_type = type(participant).__name__.lower()
                is_creator = "creator" in participant_type or bool(getattr(participant, "is_creator", False))
                if is_creator:
                    owner = self._display_name(user)
                elif "admin" in participant_type and user_id not in seen_admins:
                    seen_admins.add(user_id)
                    admins.append(self._display_name(user))
            if len(users) < limit:
                break
            offset += len(users)
        return owner or "شناسایی نشد", admins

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
        entity = await self._resolve_channel(link)
        await self.registry.set_channel(group_id, link)
        try:
            channel_owner, admins = await self._channel_admin_info(entity)
        except Exception:
            channel_owner, admins = "دریافت نشد (دسترسی کافی نیست)", []
        admin_lines = [f"{index}- {name}" for index, name in enumerate(admins, 1)] or ["ندارد"]
        help_channel = os.getenv("FOXCHANEL_HELP_CHANNEL", "ثبت نشده").strip() or "ثبت نشده"
        lines = [
            "روباه در چنل فعال سازی شد",
            "مالک کانال",
            f"🧔: {channel_owner}",
            "ادمین های کانال",
            *admin_lines,
            "برای دریافت دستورات بنویسید راهنما",
            "به درستی راهنما رو بخوانید",
            f"کانال راهنما: {help_channel}",
        ]
        text = "\n".join(lines)
        entities = self._blockquote_entities(text, {"مالک کانال", "ادمین های کانال"})
        await self._reply_with_command_photo(event, "فعال سازی", text, entities)

    async def _handle_photo_action(
        self, event: Any, group_id: int, sender_id: int, action: str, value: str
    ) -> None:
        key = (group_id, sender_id)
        command = PHOTO_COMMANDS.get(normalize_command_text(value))
        if action == "photo_setup":
            if command is None:
                await event.reply("دستور عکس معتبر نیست؛ نمونه: تنظیم عکس فعال سازی یا تنظیم عکس ثبت مالک")
                return
            self.photo_sessions[key] = (command, time.monotonic())
            await event.reply(f"🖼 عکسِ دستور «{command}» را همین‌جا بفرستید؛ کپشن عکس نادیده گرفته می‌شود.")
            return
        if action == "photo_cancel":
            if self.photo_sessions.pop(key, None) is None:
                await event.reply("تنظیم عکسی در انتظار نیست.")
            else:
                await event.reply("✅ تنظیم عکس لغو شد.")
            return
        if action == "photo_reset":
            if command is None:
                await event.reply("دستور عکس معتبر نیست؛ نمونه: لغو عکس فعال سازی")
                return
            removed = await self.registry.delete_command_photo(command)
            await event.reply(
                f"✅ عکس دستور «{command}» حذف شد." if removed
                else f"برای دستور «{command}» عکسی ثبت نشده است."
            )
            return
        if action == "photo_capture":
            pending = self.photo_sessions.get(key)
            if not pending or pending[0] != command:
                return
            if time.monotonic() - pending[1] > PHOTO_SESSION_TTL:
                self.photo_sessions.pop(key, None)
                await event.reply("⏱ زمان تنظیم عکس تمام شد؛ دوباره «تنظیم عکس فعال سازی» را بفرستید.")
                return
            message = getattr(event, "message", None)
            media = getattr(message, "media", None) or getattr(message, "photo", None)
            message_id = getattr(message, "id", None) or getattr(event, "id", None)
            if not self._is_photo_message(message) or message_id is None:
                await event.reply("❌ پیام عکس معتبر نیست؛ دوباره عکس را ارسال کنید.")
                return
            source = {"chat_id": group_id, "message_id": int(message_id)}
            archived = False
            try:
                copied = await self.client.send_file("me", media, caption="")
                if isinstance(copied, (list, tuple)):
                    copied = copied[0] if copied else None
                copied_id = getattr(copied, "id", None)
                if copied_id is not None:
                    source = {"chat_id": "me", "message_id": int(copied_id)}
                    archived = True
            except Exception:
                pass
            await self.registry.set_command_photo(command, source)
            self.photo_sessions.pop(key, None)
            status = "" if archived else " ⚠️ پیام اصلی عکس را حذف نکنید."
            await event.reply(f"✅ عکس دستور «{command}» تنظیم شد.{status}")

    async def _reply_with_command_photo(
        self, event: Any, command: str, text: str, entities: list[Any] | None = None
    ) -> None:
        entry = await self.registry.command_photo(command)
        if entry:
            try:
                message = await self.client.get_messages(
                    entry.get("chat_id"), ids=entry.get("message_id")
                )
                media = getattr(message, "media", None) or getattr(message, "photo", None)
                if message is not None and self._is_photo_message(message) and media is not None:
                    reply_to = getattr(getattr(event, "message", None), "id", None)
                    kwargs = {"caption": text, "formatting_entities": entities or []}
                    if reply_to is not None:
                        kwargs["reply_to"] = reply_to
                    await self.client.send_file(event.chat_id, media, **kwargs)
                    return
            except Exception:
                # If the saved reference is stale, preserve the original text response.
                pass
        if entities:
            await event.reply(text, formatting_entities=entities)
        else:
            await event.reply(text)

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
