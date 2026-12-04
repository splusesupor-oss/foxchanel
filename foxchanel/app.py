from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

from .core import (
    Registry,
    UserFacingError,
    append_formatted_text,
    channel_link_from_text,
    is_authorized,
    message_link_from_text,
    parse_message_link,
    replace_formatted_fragment,
    slice_formatted_entities,
    normalize_channel_link,
    normalize_command_text,
    parse_command,
    parse_delay_seconds,
)

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = Path(os.getenv("FOXCHANEL_STATE_PATH", str(ROOT / "data" / "state.json")))
OWNER_CONFIG = ROOT / "config" / "owner.json"
PHOTO_SESSION_TTL = 900
PHOTO_COMMANDS = {"فعال سازی": "فعال سازی", "فعال‌سازی": "فعال سازی", "ثبت مالک": "ثبت مالک"}
POST_FLOW_TTL = 3600
EDIT_FLOW_TTL = 900
DELETE_FLOW_TTL = 900
BULK_DELETE_IDLE_SECONDS = 1.2
MAX_BULK_DELETE_TARGETS = 100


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
    """Bounded, independent command queues plus a separate timed publisher."""

    def __init__(
        self,
        client: Any,
        global_owner_id: int,
        state_path: Path = STATE_PATH,
        bulk_delete_idle_seconds: float = BULK_DELETE_IDLE_SECONDS,
    ):
        self.client = client
        self.global_owner_id = global_owner_id
        self.bulk_delete_idle_seconds = max(0.01, float(bulk_delete_idle_seconds))
        self.registry = Registry(state_path)
        self.queues: dict[str, asyncio.Queue] = {
            "owner": asyncio.Queue(maxsize=32),
            "channel": asyncio.Queue(maxsize=32),
            "send": asyncio.Queue(maxsize=32),
            "photo": asyncio.Queue(maxsize=16),
            "post": asyncio.Queue(maxsize=32),
            "edit": asyncio.Queue(maxsize=32),
            "delete": asyncio.Queue(maxsize=256),
        }
        self.publish_queue: asyncio.Queue = asyncio.Queue(maxsize=32)
        self.delete_queue: asyncio.Queue = asyncio.Queue(maxsize=32)
        self.channel_cache: dict[str, Any] = {}
        self.photo_sessions: dict[tuple[int, int], tuple[str, float]] = {}
        self.post_flows: dict[tuple[int, int], dict[str, Any]] = {}
        self.edit_flows: dict[tuple[int, int], dict[str, Any]] = {}
        self.delete_flows: dict[tuple[int, int], dict[str, Any]] = {}
        self.content_finalize_tasks: dict[tuple[int, int], asyncio.Task] = {}
        self.delete_finalize_tasks: dict[tuple[int, int], asyncio.Task] = {}
        self.schedule_tasks: dict[str, asyncio.Task] = {}
        self.workers: list[asyncio.Task] = []

    async def start(self) -> None:
        await self.registry.load()
        for kind, queue in self.queues.items():
            self.workers.append(asyncio.create_task(self._worker(kind, queue), name=f"foxchanel-{kind}"))
        self.workers.append(asyncio.create_task(self._publish_worker(), name="foxchanel-publisher"))
        self.workers.append(asyncio.create_task(self._delete_worker(), name="foxchanel-temporary-deleter"))
        for post_id, post in (await self.registry.scheduled_posts()).items():
            if post.get("status") in {"scheduled", "delete_scheduled"}:
                self._arm_scheduled_post(post_id, post)
            elif post.get("status") == "deleting":
                await self.registry.update_scheduled_post(post_id, status="delete_scheduled")
                post["status"] = "delete_scheduled"
                self._arm_scheduled_post(post_id, post)
            elif post.get("status") == "sending":
                if post.get("temporary") and post.get("published_message_ids"):
                    sent_at = float(post.get("sent_at") or time.time())
                    delete_at = max(time.time(), sent_at + max(1, int(post.get("retention_seconds") or 0)))
                    await self.registry.update_scheduled_post(
                        post_id,
                        status="delete_scheduled",
                        delete_at=delete_at,
                        error="interrupted_after_partial_publish",
                    )
                    post["status"] = "delete_scheduled"
                    post["delete_at"] = delete_at
                    self._arm_scheduled_post(post_id, post)
                else:
                    await self.registry.update_scheduled_post(post_id, status="failed", error="process_interrupted")
                    try:
                        await self.client.send_message(
                            post.get("group_id"),
                            "⚠️ اجرای قبلی هنگام ارسال قطع شد؛ ممکن است پست کامل یا ناقص رسیده باشد. برای جلوگیری از تکرار، خودکار دوباره فرستاده نشد.",
                        )
                    except Exception:
                        pass

    async def close(self) -> None:
        all_tasks = [
            *self.workers,
            *self.schedule_tasks.values(),
            *self.content_finalize_tasks.values(),
            *self.delete_finalize_tasks.values(),
        ]
        for task in all_tasks:
            task.cancel()
        if all_tasks:
            await asyncio.gather(*all_tasks, return_exceptions=True)
        self.workers.clear()
        self.schedule_tasks.clear()
        self.content_finalize_tasks.clear()
        self.delete_finalize_tasks.clear()

    def _arm_scheduled_post(self, post_id: str, post: dict[str, Any]) -> None:
        if post_id in self.schedule_tasks:
            return

        async def wait_and_enqueue() -> None:
            try:
                deleting = post.get("status") == "delete_scheduled"
                target_time = post.get("delete_at", 0) if deleting else post.get("send_at", 0)
                delay = max(0.0, float(target_time) - time.time())
                if delay:
                    await asyncio.sleep(delay)
                if deleting:
                    await self.delete_queue.put(post_id)
                else:
                    await self.publish_queue.put(post_id)
            except asyncio.CancelledError:
                raise
            finally:
                self.schedule_tasks.pop(post_id, None)

        self.schedule_tasks[post_id] = asyncio.create_task(
            wait_and_enqueue(), name=f"foxchanel-scheduled-{post_id[:8]}"
        )

    async def on_message(self, event: Any) -> None:
        raw_text = getattr(event, "raw_text", "") or ""
        normalized = normalize_command_text(raw_text)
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
        photo_pending = self.photo_sessions.get(session_key) if session_key else None
        if photo_pending and time.monotonic() - photo_pending[1] > PHOTO_SESSION_TTL:
            self.photo_sessions.pop(session_key, None)
            photo_pending = None
        if photo_pending and sender_id == self.global_owner_id:
            if normalized == "لغو تنظیم عکس":
                parsed = ("photo_cancel", "")
            elif self._is_photo_message(getattr(event, "message", None)):
                parsed = ("photo_capture", photo_pending[0])
            elif parsed is None:
                await event.reply("لطفاً عکس را ارسال کنید یا «لغو تنظیم عکس» بنویسید.")
                return
        if normalized == "ویرایش پیام" and photo_pending:
            await event.reply("ابتدا مرحلهٔ تنظیم عکس را با «لغو تنظیم عکس» ببندید؛ سپس «ویرایش پیام» را بفرستید.")
            return
        if normalized == "پاک پیام" and photo_pending:
            await event.reply("ابتدا مرحلهٔ تنظیم عکس را با «لغو تنظیم عکس» ببندید؛ سپس «پاک پیام» را بفرستید.")
            return

        post_pending = self.post_flows.get(session_key) if session_key else None
        if post_pending and time.monotonic() - post_pending.get("created", 0) > POST_FLOW_TTL:
            self.post_flows.pop(session_key, None)
            finalize_task = self.content_finalize_tasks.pop(session_key, None)
            if finalize_task:
                finalize_task.cancel()
            post_pending = None

        if normalized == "ویرایش پیام" and post_pending:
            await event.reply("ابتدا فرایند پست باز را با «لغو» ببندید؛ سپس «ویرایش پیام» را بفرستید.")
            return
        if normalized == "پاک پیام" and post_pending:
            await event.reply("ابتدا فرایند پست باز را با «لغو» ببندید؛ سپس «پاک پیام» را بفرستید.")
            return

        edit_pending = self.edit_flows.get(session_key) if session_key else None
        if edit_pending and time.monotonic() - edit_pending.get("created", 0) > EDIT_FLOW_TTL:
            self.edit_flows.pop(session_key, None)
            edit_pending = None
            if normalized != "ویرایش پیام":
                await event.reply("⏱ زمان ویرایش تمام شد؛ برای شروع دوباره «ویرایش پیام» را بفرستید.")
                return
        if normalized == "پاک پیام" and edit_pending:
            await event.reply("ابتدا فرایند ویرایش را با «لغو» ببندید؛ سپس «پاک پیام» را بفرستید.")
            return

        forwarded_message = self._message_has_forward_header(getattr(event, "message", None))
        delete_pending = self.delete_flows.get(session_key) if session_key else None
        if delete_pending and time.monotonic() - delete_pending.get("created", 0) > DELETE_FLOW_TTL:
            self._clear_delete_flow(session_key)
            delete_pending = None
            if normalized != "پاک پیام" and (parsed is None or forwarded_message):
                await event.reply("⏱ زمان پاک پیام تمام شد؛ برای شروع دوباره «پاک پیام» را بفرستید.")
                return
        if (
            delete_pending
            and not forwarded_message
            and not delete_pending.get("message_ids")
            and parsed is not None
            and parsed[0] not in {"post_cancel", "post_confirm", "post_finish"}
        ):
            self._clear_delete_flow(session_key)
            delete_pending = None
        if normalized == "ویرایش پیام" and delete_pending and not forwarded_message:
            await event.reply("در حال حذف پیام‌های انتخابی هستید؛ چند لحظه صبر کنید.")
            return
        if normalized == "پاک پیام" and delete_pending and not forwarded_message:
            await event.reply("در حال حذف پیام‌های انتخابی هستید؛ چند لحظه صبر کنید.")
            return

        if normalized == "ویرایش پیام" and not (delete_pending and forwarded_message):
            parsed = ("edit_start", "")
        elif edit_pending:
            if normalized in {"لغو", "لغو ویرایش"}:
                parsed = ("edit_cancel", "")
            else:
                stage = edit_pending.get("stage")
                if stage == "link":
                    parsed = ("edit_link", raw_text)
                elif stage == "choice":
                    if normalized in {"1", "۱", "١", "ویرایش متن", "1- ویرایش متن", "۱- ویرایش متن"}:
                        parsed = ("edit_choose_text", "")
                    elif normalized in {
                        "2", "۲", "٢", "اضافه کردن متن", "افزودن متن",
                        "2- اضافه کردن متن", "۲- اضافه کردن متن",
                    }:
                        parsed = ("edit_choose_append", "")
                    else:
                        parsed = ("edit_invalid_choice", "")
                elif stage == "text":
                    if normalized in {"ویرایش بخشی", "بخشی از متن"}:
                        parsed = ("edit_partial_start", "")
                    else:
                        parsed = ("edit_replace_full", "")
                elif stage == "partial_old":
                    parsed = ("edit_partial_old", "")
                elif stage == "partial_new":
                    parsed = ("edit_partial_new", "")
                elif stage == "append":
                    parsed = ("edit_append", "")
                else:
                    parsed = ("edit_invalid_flow", "")

        if post_pending:
            stage = post_pending.get("stage")
            if stage == "content":
                if normalized == "پایان محتوا":
                    parsed = ("post_finish", "")
                elif normalized == "لغو":
                    parsed = ("post_cancel", "")
                else:
                    parsed = ("post_content", "")
            elif stage == "time":
                if normalized == "لغو":
                    parsed = ("post_cancel", "")
                else:
                    parsed = ("post_time", raw_text)
            elif stage == "confirm":
                if normalized in {"تایید", "تأیید"}:
                    parsed = ("post_confirm", "")
                elif normalized == "لغو":
                    parsed = ("post_cancel", "")
                elif parsed is None:
                    await event.reply("برای نهایی‌کردن بنویسید «تایید» یا برای لغو «لغو».")
                    return

        if delete_pending:
            flow_id = str(delete_pending.get("flow_id") or "")
            if normalized in {"لغو", "لغو پاک پیام"} and not forwarded_message:
                parsed = ("delete_cancel", flow_id)
            else:
                stage = delete_pending.get("stage")
                if stage == "choice":
                    if (
                        normalized in {"1", "۱", "١", "یک پیام", "1- یک پیام", "۱- یک پیام"}
                        and not forwarded_message
                    ):
                        parsed = ("delete_choose_single", flow_id)
                    elif (
                        normalized
                        in {"2", "۲", "٢", "دست جمعی", "دسته جمعی", "2- دست جمعی", "۲- دست جمعی"}
                        and not forwarded_message
                    ):
                        parsed = ("delete_choose_bulk", flow_id)
                    else:
                        parsed = ("delete_invalid_choice", flow_id)
                elif stage == "single":
                    parsed = ("delete_single_input", flow_id)
                elif stage == "bulk":
                    if (
                        normalized in {"حذف", "پایان", "انجام"}
                        and not forwarded_message
                        and delete_pending.get("message_ids")
                    ):
                        parsed = ("delete_bulk_finish", flow_id)
                    else:
                        parsed = ("delete_bulk_input", flow_id)
                else:
                    parsed = ("delete_invalid_flow", flow_id)
        elif normalized == "پاک پیام" and not forwarded_message:
            parsed = ("delete_start", "")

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
        elif kind == "help":
            queue_name = "post"
        else:
            record = await self.registry.group(group_id)
            owners = [int(x) for x in record.get("owners", [])]
            if kind == "owner":
                if sender_id != self.global_owner_id:
                    await event.reply("فقط مالک سراسری می‌تواند مالک گروه را ثبت کند.")
                    return
            elif not is_authorized(self.global_owner_id, owners, sender_id):
                return
            if kind.startswith("post_"):
                queue_name = "post"
            elif kind.startswith("edit_"):
                queue_name = "edit"
            elif kind.startswith("delete_"):
                queue_name = "delete"
            else:
                queue_name = kind

        queue = self.queues[queue_name]
        if queue_name in {"photo", "post", "edit", "delete"}:
            queued_argument = (kind, argument)
        elif queue_name == "send":
            body_start = len(raw_text) - len(argument)
            entities = slice_formatted_entities(
                raw_text,
                self._message_entities(getattr(event, "message", None)),
                body_start,
            )
            queued_argument = (argument, entities)
        else:
            queued_argument = argument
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
                elif kind == "post":
                    action, value = argument
                    await self._handle_post_action(event, group_id, sender_id, action, value)
                elif kind == "edit":
                    action, value = argument
                    await self._handle_edit_action(event, group_id, sender_id, action, value)
                elif kind == "delete":
                    action, value = argument
                    await self._handle_delete_action(event, group_id, sender_id, action, value)
                elif kind == "send":
                    text, entities = argument
                    await self._send_message(event, group_id, text, entities)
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

    @classmethod
    def _template_entities(
        cls, text: str, quoted_lines: set[str], bold_lines: set[str]
    ) -> list[Any]:
        from splusthon.tl.types import MessageEntityBlockquote, MessageEntityBold

        entities = []
        offset = 0
        for line in text.split("\n"):
            length = cls._utf16_length(line)
            if line in quoted_lines and line:
                entities.append(MessageEntityBlockquote(offset=offset, length=length))
            if line in bold_lines and line:
                entities.append(MessageEntityBold(offset=offset, length=length))
            offset += length + 1
        return entities

    async def _reply_edit_header(self, event: Any, header: str, body: str) -> None:
        text = f"{header}\n{body}"
        entities = self._template_entities(text, {header}, {header})
        await event.reply(text, formatting_entities=entities)

    async def _reply_edit_link_prompt(self, event: Any) -> None:
        await self._reply_edit_header(
            event,
            "ویرایشگر متن",
            "لطفاً لینک پیامی که میخواهید ویرایش بشه رو ارسال کنید داخل کانال روی پیام کلیک کن و لینک پیام رو انتخاب و اینجا ارسال کنید",
        )

    async def _reply_edit_choice_prompt(self, event: Any) -> None:
        question = "میخواهید خود متن قسمتی ویرایش یا حذف بشه یا متن جدید به متن فعلی اضافه بشه؟"
        option_edit = "1- ویرایش متن"
        option_append = "2- اضافه کردن متن"
        text = "\n".join((question, "", option_edit, option_append))
        entities = self._template_entities(
            text,
            {option_edit, option_append},
            {question, option_edit, option_append},
        )
        await event.reply(text, formatting_entities=entities)

    @staticmethod
    def _raw_message_text(message: Any, fallback: str = "") -> str:
        if message is None:
            return str(fallback or "")
        value = getattr(message, "raw_text", None)
        if value is None:
            value = getattr(message, "message", None)
        if value is None:
            value = fallback
        return str(value or "")

    @staticmethod
    def _message_entities(message: Any) -> list[Any]:
        return list(getattr(message, "entities", None) or []) if message is not None else []

    @staticmethod
    def _message_file(message: Any) -> Any | None:
        if message is None:
            return None
        media = getattr(message, "media", None)
        if media is None or type(media).__name__ in {"MessageMediaEmpty", "MessageMediaWebPage"}:
            return None
        media_name = type(media).__name__
        if media_name in {"MessageMediaPhoto", "MessageMediaDocument"}:
            return media
        if getattr(message, "photo", None) is not None or getattr(message, "document", None) is not None:
            return media
        return None

    @classmethod
    def _has_unsupported_edit_media(cls, message: Any) -> bool:
        media = getattr(message, "media", None) if message is not None else None
        return bool(
            media is not None
            and type(media).__name__ not in {"MessageMediaEmpty", "MessageMediaWebPage"}
            and cls._message_file(message) is None
        )

    @classmethod
    def _message_link_from_event(cls, event: Any) -> tuple[str, int]:
        message = getattr(event, "message", None)
        text = cls._raw_message_text(message, getattr(event, "raw_text", ""))
        try:
            return message_link_from_text(text)
        except UserFacingError:
            for entity in cls._message_entities(message):
                url = getattr(entity, "url", None)
                if url:
                    try:
                        return parse_message_link(url)
                    except ValueError:
                        continue
            raise

    @staticmethod
    def _forward_header(message: Any) -> Any | None:
        if message is None:
            return None
        header = getattr(message, "fwd_from", None)
        if header is None:
            header = getattr(message, "forward", None)
        return getattr(header, "original_fwd", header) if header is not None else None

    @classmethod
    def _message_has_forward_header(cls, message: Any) -> bool:
        return cls._forward_header(message) is not None

    @classmethod
    def _forwarded_message_target(cls, message: Any) -> tuple[Any, int] | None:
        header = cls._forward_header(message)
        if header is None:
            return None
        saved_peer = getattr(header, "saved_from_peer", None)
        saved_id = getattr(header, "saved_from_msg_id", None)
        if saved_peer is not None and saved_id is not None:
            try:
                return saved_peer, int(saved_id)
            except (TypeError, ValueError):
                return None
        source_peer = getattr(header, "from_id", None)
        channel_post = getattr(header, "channel_post", None)
        if source_peer is not None and channel_post is not None:
            try:
                return source_peer, int(channel_post)
            except (TypeError, ValueError):
                return None
        return None

    async def _peer_marked_id(self, peer: Any) -> int:
        getter = getattr(self.client, "get_peer_id", None)
        if getter is not None:
            try:
                value = getter(peer)
                if hasattr(value, "__await__"):
                    value = await value
                return int(value)
            except Exception:
                pass
        try:
            from splusthon import utils
            return int(utils.get_peer_id(peer))
        except Exception:
            pass
        peer_type = type(peer).__name__.lower()
        if hasattr(peer, "channel_id"):
            return -(1_000_000_000_000 + int(peer.channel_id))
        if hasattr(peer, "chat_id"):
            return -int(peer.chat_id)
        if hasattr(peer, "user_id"):
            return int(peer.user_id)
        if "channel" in peer_type and hasattr(peer, "id"):
            return -(1_000_000_000_000 + int(peer.id))
        raise UserFacingError("شناسهٔ کانال قابل تشخیص نیست؛ لینک مستقیم پیام را بفرستید.")

    async def _registered_channel_entity(self, group_id: int) -> Any:
        record = await self.registry.group(group_id)
        link = record.get("channel")
        if not link:
            raise UserFacingError("ابتدا کانال این گروه را با «ثبت کانال [لینک]» ثبت کنید.")
        try:
            return await self._resolve_channel(link)
        except UserFacingError:
            raise
        except Exception as error:
            raise UserFacingError(
                f"کانال ثبت‌شده در دسترس نیست ({type(error).__name__})."
            ) from None

    @classmethod
    def _message_link_candidates(cls, event: Any) -> list[tuple[str, int]]:
        message = getattr(event, "message", None)
        text = cls._raw_message_text(message, getattr(event, "raw_text", ""))
        candidates = re.findall(
            r"https?://(?:(?!https?://)[^\s<>])+", text, flags=re.IGNORECASE
        )
        candidates.extend(
            str(url) for entity in cls._message_entities(message)
            if (url := getattr(entity, "url", None))
        )
        links: list[tuple[str, int]] = []
        for candidate in candidates:
            try:
                parsed = parse_message_link(candidate)
            except ValueError:
                continue
            if parsed not in links:
                links.append(parsed)
        return links

    async def _delete_targets_from_event(self, event: Any, group_id: int) -> list[int]:
        registered = await self._registered_channel_entity(group_id)
        registered_peer_id = await self._peer_marked_id(registered)
        message = getattr(event, "message", None)
        if self._message_has_forward_header(message):
            forwarded = self._forwarded_message_target(message)
            if forwarded is None:
                raise UserFacingError(
                    "مبدأ این فوروارد مشخص نیست؛ لینک مستقیم پیام کانال را بفرستید."
                )
            source_peer, message_id = forwarded
            try:
                source_peer_id = await self._peer_marked_id(source_peer)
            except Exception:
                raise UserFacingError(
                    "مبدأ فوروارد قابل شناسایی نیست؛ لینک مستقیم پیام کانال را بفرستید."
                ) from None
            if source_peer_id != registered_peer_id:
                raise UserFacingError("این پیام فورواردشده متعلق به کانال ثبت‌شدهٔ این گروه نیست.")
            if message_id <= 0:
                raise UserFacingError("شناسهٔ پیام اصلی در فوروارد معتبر نیست.")
            return [message_id]

        links = self._message_link_candidates(event)
        if not links:
            raise UserFacingError(
                "لینک مستقیم پیام سروش‌پلاس یا خود پیام فورواردشدهٔ کانال را بفرستید."
            )
        message_ids: list[int] = []
        for channel_ref, message_id in links:
            try:
                linked_entity = await self._resolve_message_channel(channel_ref)
                linked_peer_id = await self._peer_marked_id(linked_entity)
            except UserFacingError:
                raise
            except Exception:
                raise UserFacingError(
                    "کانالِ لینک پیام پیدا نشد یا حساب به آن دسترسی ندارد."
                ) from None
            if linked_peer_id != registered_peer_id:
                raise UserFacingError("همهٔ لینک‌ها باید مربوط به کانال ثبت‌شدهٔ همین گروه باشند.")
            message_ids.append(int(message_id))
        return list(dict.fromkeys(message_ids))

    async def _delete_channel_messages(
        self, event: Any, group_id: int, message_ids: list[int]
    ) -> None:
        message_ids = list(dict.fromkeys(int(message_id) for message_id in message_ids))
        if not message_ids:
            raise UserFacingError("هیچ پیامی برای پاک‌کردن انتخاب نشده است.")
        entity = await self._registered_channel_entity(group_id)
        request_ids: Any = message_ids[0] if len(message_ids) == 1 else message_ids
        try:
            fetched = await self.client.get_messages(entity, ids=request_ids)
        except Exception as error:
            raise UserFacingError(
                f"دسترسی به پیام‌های کانال ممکن نشد ({type(error).__name__})؛ هیچ پیامی پاک نشد."
            ) from None
        messages = list(fetched) if isinstance(fetched, (list, tuple)) else [fetched]
        found_ids = {
            int(message.id)
            for message in messages
            if message is not None
            and type(message).__name__ != "MessageEmpty"
            and getattr(message, "id", None) is not None
        }
        missing = [message_id for message_id in message_ids if message_id not in found_ids]
        if missing:
            raise UserFacingError(
                f"{len(missing)} پیام پیدا نشد یا در دسترس نیست؛ برای جلوگیری از حذف اشتباه هیچ‌کدام پاک نشدند."
            )
        try:
            await self.client.delete_messages(entity, message_ids)
        except Exception as error:
            name = type(error).__name__
            if any(word in name.lower() for word in ("adminrequired", "rightforbidden", "authorrequired")):
                raise UserFacingError(
                    "سروش اجازهٔ حذف نداد؛ حساب سشن‌دار باید دسترسی حذف پیام در کانال داشته باشد."
                ) from None
            raise UserFacingError(
                f"حذف پیام‌ها انجام نشد ({name})؛ دسترسی حذف در کانال را بررسی کنید."
            ) from None
        count = len(message_ids)
        await event.reply("✅ پیام از کانال پاک شد." if count == 1 else f"✅ {count} پیام از کانال پاک شد.")

    async def _reply_delete_choice_prompt(self, event: Any) -> None:
        header = "پاک پیام های کانال"
        question = "میخواهید یک پیام رو پاک کنید یا دست جمعی چند پیام رو؟"
        single = "1- یک پیام"
        bulk = "2- دست جمعی"
        lines = [header, question, single, bulk]
        text = "\n".join(lines)
        entities = self._template_entities(
            text,
            {header},
            {header, question},
        )
        await event.reply(text, formatting_entities=entities)

    async def _reply_delete_single_prompt(self, event: Any) -> None:
        await self._reply_edit_header(
            event,
            "پاک یک پیام",
            "لینک همان پیامی که میخواهید پاک بشه ارسال کنید یا پیام رو فوروارد کنید.",
        )

    async def _reply_delete_bulk_prompt(self, event: Any) -> None:
        await self._reply_edit_header(
            event,
            "پاک دست جمعی",
            "لینک پیام‌هایی که میخواهید پاک بشن ارسال کنید یا پیام‌ها رو دست جمعی فوروارد کنید.",
        )

    def _clear_delete_flow(self, key: tuple[int, int] | None) -> dict[str, Any] | None:
        if key is None:
            return None
        task = self.delete_finalize_tasks.pop(key, None)
        if task and task is not asyncio.current_task():
            task.cancel()
        return self.delete_flows.pop(key, None)

    def _arm_bulk_delete_finalize(
        self,
        key: tuple[int, int],
        event: Any,
        group_id: int,
        sender_id: int,
        flow_id: str,
        seq: int,
    ) -> None:
        previous = self.delete_finalize_tasks.pop(key, None)
        if previous:
            previous.cancel()

        async def finalize_after_pause() -> None:
            try:
                await asyncio.sleep(self.bulk_delete_idle_seconds)
                flow = self.delete_flows.get(key)
                if (
                    flow
                    and flow.get("flow_id") == flow_id
                    and flow.get("stage") == "bulk"
                    and flow.get("seq") == seq
                    and flow.get("message_ids")
                ):
                    await self.queues["delete"].put(
                        (event, group_id, sender_id, ("delete_bulk_auto_finish", (flow_id, seq)))
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                if self.delete_finalize_tasks.get(key) is asyncio.current_task():
                    self.delete_finalize_tasks.pop(key, None)

        self.delete_finalize_tasks[key] = asyncio.create_task(
            finalize_after_pause(), name=f"foxchanel-bulk-delete-{group_id}"
        )

    async def _resolve_message_channel(self, channel_ref: str) -> Any:
        if channel_ref.startswith(("http://", "https://")):
            return await self._resolve_channel(channel_ref)
        if channel_ref.lstrip("-").isdigit():
            raw_id = int(channel_ref)
            candidates = [raw_id]
            if raw_id > 0:
                # SPlusthon marks channel peers as -(10^12 + channel_id).
                candidates = [-(1_000_000_000_000 + raw_id), raw_id]
            for channel_id in candidates:
                try:
                    return await self.client.get_entity(channel_id)
                except Exception:
                    continue
            raise UserFacingError(
                "کانالِ لینک پیام پیدا نشد؛ حساب سشن‌دار باید عضو کانال باشد یا لینک عمومی بفرستید."
            ) from None
        try:
            return await self._resolve_channel("@" + channel_ref.lstrip("@"))
        except Exception:
            raise UserFacingError("کانالِ لینک پیام پیدا نشد یا حساب به آن دسترسی ندارد.") from None

    async def _handle_edit_action(
        self, event: Any, group_id: int, sender_id: int, action: str, value: str
    ) -> None:
        key = (group_id, sender_id)
        flow = self.edit_flows.get(key)

        if action == "edit_start":
            self.edit_flows[key] = {"stage": "link", "created": time.monotonic()}
            await self._reply_edit_link_prompt(event)
            return
        if action == "edit_cancel":
            self.edit_flows.pop(key, None)
            await event.reply("✅ فرایند ویرایش پیام لغو شد.")
            return
        if flow is None:
            await event.reply("فرایند ویرایش فعال نیست؛ برای شروع «ویرایش پیام» را بفرستید.")
            return

        if action == "edit_link":
            channel_ref, message_id = self._message_link_from_event(event)
            try:
                entity = await self._resolve_message_channel(channel_ref)
                target = await self.client.get_messages(entity, ids=message_id)
                if isinstance(target, (list, tuple)):
                    target = target[0] if target else None
            except UserFacingError:
                raise
            except Exception:
                raise UserFacingError(
                    "پیام از روی لینک پیدا نشد؛ مطمئن شوید لینک مستقیم همان پیام است و حساب به کانال دسترسی دارد."
                ) from None
            if target is None:
                raise UserFacingError("پیامِ لینک‌شده پیدا نشد یا حساب به آن دسترسی ندارد.")
            flow.update({
                "stage": "choice",
                "entity": entity,
                "message_id": int(message_id),
                "original_text": self._raw_message_text(target),
                "original_entities": self._message_entities(target),
                "target_has_media": self._message_file(target) is not None,
            })
            await self._reply_edit_choice_prompt(event)
            return

        if action == "edit_invalid_choice":
            await event.reply("لطفاً فقط گزینهٔ ۱ یا ۲ را بفرستید.")
            await self._reply_edit_choice_prompt(event)
            return

        if action == "edit_choose_text":
            flow["stage"] = "text"
            await self._reply_edit_header(
                event,
                "ویرایش متن",
                "متن جدید را بفرستید تا متن کامل جایگزین شود. برای ویرایش بخشی، «ویرایش بخشی» را بفرستید.",
            )
            return

        if action == "edit_choose_append":
            flow["stage"] = "append"
            await self._reply_edit_header(
                event,
                "اضافه کردن متن",
                "متن یا عکس، ویدئو، موسیقی یا فایل را بفرستید؛ متن جدید با یک خط خالی زیر متن فعلی قرار میگیرد.",
            )
            return

        if action == "edit_partial_start":
            flow["stage"] = "partial_old"
            await self._reply_edit_header(
                event,
                "ویرایش بخشی",
                "عبارت فعلی را دقیقاً و به‌تنهایی بفرستید.",
            )
            return

        if action == "edit_partial_old":
            message = getattr(event, "message", None)
            old_fragment = self._raw_message_text(message, getattr(event, "raw_text", ""))
            if (
                not old_fragment
                or self._message_file(message) is not None
                or self._has_unsupported_edit_media(message)
            ):
                raise UserFacingError("برای پیدا کردن بخش قبلی، فقط همان عبارت متنی را بفرستید.")
            try:
                replace_formatted_fragment(
                    flow.get("original_text", ""), flow.get("original_entities", []),
                    old_fragment, "", [],
                )
            except ValueError as error:
                raise UserFacingError(str(error)) from None
            flow["old_fragment"] = old_fragment
            flow["stage"] = "partial_new"
            await self._reply_edit_header(
                event,
                "متن جایگزین",
                "متن یا فایلِ همراهِ کپشن را بفرستید؛ برای حذف این قسمت، «حذف» را بفرستید.",
            )
            return

        if action not in {"edit_replace_full", "edit_partial_new", "edit_append"}:
            await event.reply("مرحلهٔ ویرایش شناخته نشد؛ «لغو» بفرستید و دوباره شروع کنید.")
            return

        message = getattr(event, "message", None)
        new_text = self._raw_message_text(message, getattr(event, "raw_text", ""))
        new_entities = self._message_entities(message)
        new_media = self._message_file(message)
        if self._has_unsupported_edit_media(message):
            raise UserFacingError("این نوع رسانه قابل پیوست به پیام نیست؛ عکس، ویدئو، موسیقی یا فایل بفرستید.")
        if action == "edit_partial_new" and normalize_command_text(new_text) == "حذف" and new_media is None:
            new_text, new_entities = "", []
        if not new_text and new_media is None:
            raise UserFacingError("متن یا فایلِ پشتیبانی‌شده‌ای دریافت نشد؛ متن، عکس، ویدئو، موسیقی یا فایل بفرستید.")

        try:
            if action == "edit_replace_full":
                result_text, result_entities = new_text, new_entities
                success = "✅ متن پیام ویرایش شد."
            elif action == "edit_append":
                result_text, result_entities = append_formatted_text(
                    flow.get("original_text", ""), flow.get("original_entities", []),
                    new_text, new_entities,
                )
                success = "✅ متن و پیوست به همان پیام اضافه شد."
            else:
                result_text, result_entities = replace_formatted_fragment(
                    flow.get("original_text", ""), flow.get("original_entities", []),
                    flow.get("old_fragment", ""), new_text, new_entities,
                )
                success = "✅ بخش انتخاب‌شده از متن ویرایش شد."
        except ValueError as error:
            raise UserFacingError(str(error)) from None

        if not result_text and new_media is None and not flow.get("target_has_media"):
            try:
                await self.client.delete_messages(flow["entity"], [flow["message_id"]])
            except Exception as error:
                raise UserFacingError(
                    f"متن خالی قابل ذخیره نیست و حذف پیام هم انجام نشد ({type(error).__name__})."
                ) from None
            self.edit_flows.pop(key, None)
            await event.reply("✅ متن پیام کاملاً حذف شد.")
            return

        try:
            await self.client.edit_message(
                flow["entity"],
                int(flow["message_id"]),
                result_text,
                formatting_entities=result_entities,
                **({"file": new_media} if new_media is not None else {}),
            )
        except Exception as error:
            name = type(error).__name__
            if any(token in name.lower() for token in ("authorrequired", "chatadminrequired", "messageidinvalid")):
                raise UserFacingError(
                    "سروش اجازهٔ ویرایش این پیام را نداد؛ حساب سشن‌دار باید نویسنده یا دارای دسترسی ویرایش کانال باشد."
                ) from None
            raise UserFacingError(f"ویرایش پیام انجام نشد ({name})؛ لینک و دسترسی کانال را بررسی کنید.") from None

        self.edit_flows.pop(key, None)
        if new_media is not None:
            success += " رسانهٔ ارسالی به همان پیام پیوست شد."
        await event.reply(success)

    async def _handle_delete_action(
        self, event: Any, group_id: int, sender_id: int, action: str, value: Any
    ) -> None:
        key = (group_id, sender_id)
        flow = self.delete_flows.get(key)

        if action == "delete_start":
            record = await self.registry.group(group_id)
            if not record.get("channel"):
                await event.reply("ابتدا کانال این گروه را با «ثبت کانال [لینک]» ثبت کنید.")
                return
            self._clear_delete_flow(key)
            self.delete_flows[key] = {
                "flow_id": uuid.uuid4().hex,
                "stage": "choice",
                "created": time.monotonic(),
            }
            await self._reply_delete_choice_prompt(event)
            return

        if action == "delete_bulk_auto_finish":
            target_flow_id, target_seq = value
            if (
                flow is None
                or flow.get("flow_id") != target_flow_id
                or flow.get("stage") != "bulk"
                or flow.get("seq") != target_seq
            ):
                return
            message_ids = list(flow.get("message_ids", []))
            self._clear_delete_flow(key)
            if not message_ids:
                return
            await self._delete_channel_messages(event, group_id, message_ids)
            return

        if action == "delete_cancel":
            if flow is None:
                return
            self._clear_delete_flow(key)
            await event.reply("✅ فرایند پاک پیام لغو شد؛ هیچ پیامی پاک نشد.")
            return

        if flow is None or (value and flow.get("flow_id") != value):
            if action in {"delete_single_input", "delete_bulk_input", "delete_bulk_finish"} and value:
                return
            await event.reply("فرایند پاک پیام فعال نیست؛ برای شروع «پاک پیام» را بفرستید.")
            return

        if action == "delete_invalid_choice":
            await event.reply("لطفاً فقط گزینهٔ ۱ یا ۲ را بفرستید.")
            await self._reply_delete_choice_prompt(event)
            return
        if action == "delete_choose_single":
            flow.update({"stage": "single", "created": time.monotonic()})
            await self._reply_delete_single_prompt(event)
            return
        if action == "delete_choose_bulk":
            flow.update({
                "stage": "bulk",
                "message_ids": [],
                "seq": 0,
                "created": time.monotonic(),
            })
            await self._reply_delete_bulk_prompt(event)
            return

        if action == "delete_single_input":
            message_ids = await self._delete_targets_from_event(event, group_id)
            if len(message_ids) != 1:
                raise UserFacingError(
                    "برای پاک یک پیام، فقط یک لینک یا یک پیام فورواردشده بفرستید."
                )
            await self._delete_channel_messages(event, group_id, message_ids)
            self._clear_delete_flow(key)
            return

        if action == "delete_bulk_input":
            try:
                incoming_ids = await self._delete_targets_from_event(event, group_id)
            except UserFacingError as error:
                now = time.monotonic()
                if (
                    flow.get("last_error") == str(error)
                    and now - float(flow.get("last_error_at") or 0) < 1.5
                ):
                    return
                flow["last_error"] = str(error)
                flow["last_error_at"] = now
                raise
            existing_ids = list(flow.get("message_ids", []))
            combined_ids = list(dict.fromkeys([*existing_ids, *incoming_ids]))
            if len(combined_ids) > MAX_BULK_DELETE_TARGETS:
                self._clear_delete_flow(key)
                raise UserFacingError(
                    f"حداکثر {MAX_BULK_DELETE_TARGETS} پیام را در هر نوبت می‌توانید پاک کنید؛ هیچ پیامی پاک نشد."
                )
            seq = int(flow.get("seq", 0)) + 1
            flow["message_ids"] = combined_ids
            flow["seq"] = seq
            flow["created"] = time.monotonic()
            flow.pop("last_error", None)
            flow.pop("last_error_at", None)
            self._arm_bulk_delete_finalize(
                key, event, group_id, sender_id, str(flow["flow_id"]), seq
            )
            return

        if action == "delete_bulk_finish":
            message_ids = list(flow.get("message_ids", []))
            self._clear_delete_flow(key)
            if not message_ids:
                return
            await self._delete_channel_messages(event, group_id, message_ids)
            return

        await event.reply("مرحلهٔ پاک پیام شناخته نشد؛ دوباره «پاک پیام» را بفرستید.")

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
        help_channel = os.getenv("FOXCHANEL_HELP_CHANNEL", "@plunai").strip() or "@plunai"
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

    async def _handle_post_action(
        self, event: Any, group_id: int, sender_id: int, action: str, value: str
    ) -> None:
        key = (group_id, sender_id)
        flow = self.post_flows.get(key)
        if action == "help":
            await self._send_help(event)
            return
        if action in {"post_start", "post_temp_start"}:
            if flow:
                await event.reply("یک فرایند پست باز دارید؛ آن را با «لغو» ببندید یا ادامه دهید.")
                return
            record = await self.registry.group(group_id)
            if not record.get("channel"):
                await event.reply("ابتدا کانال این گروه را با «ثبت کانال [لینک]» یا ریپلای و «فعال سازی» ثبت کنید.")
                return
            mode = "temporary" if action == "post_temp_start" else "scheduled"
            self.post_flows[key] = {
                "stage": "content", "refs": [], "created": time.monotonic(), "mode": mode
            }
            text, entities = self._post_content_prompt(mode)
            await event.reply(text, formatting_entities=entities)
            return
        if action == "post_cancel":
            if not flow:
                await event.reply("پست در حال تنظیمی ندارید.")
                return
            self.post_flows.pop(key, None)
            finalize_task = self.content_finalize_tasks.pop(key, None)
            if finalize_task:
                finalize_task.cancel()
            await self._delete_post_sources(flow.get("refs", []))
            await event.reply("✅ پیش‌نویس پست لغو شد و هیچ پستی ارسال نمی‌شود.")
            return
        if not flow:
            await event.reply("فرایند پست پیدا نشد؛ دوباره «پست خودکار» را بفرستید.")
            return
        if action == "post_content":
            if flow.get("stage") != "content":
                return
            message = getattr(event, "message", None)
            if message is None or (not getattr(message, "raw_text", None) and not getattr(message, "media", None)):
                await event.reply("این پیام محتوای قابل‌ارسال ندارد؛ متن یا رسانه بفرستید.")
                return
            message_id = getattr(message, "id", None) or getattr(event, "id", None)
            if message_id is None:
                await event.reply("شناسهٔ پیام دریافت نشد؛ این بخش به پیش‌نویس اضافه نشد.")
                return
            flow["refs"].append({
                "chat_id": group_id,
                "message_id": int(message_id),
                "album_id": getattr(message, "grouped_id", None),
            })
            self._arm_post_content_finalize(key, group_id)
            return
        if action == "post_finish":
            if flow.get("stage") != "content" or not flow.get("refs"):
                await event.reply("هنوز محتوایی دریافت نشده؛ ابتدا متن یا رسانه بفرستید.")
                return
            await self._ask_post_time(event, key, flow)
            return
        if action == "post_time":
            if flow.get("stage") != "time":
                return
            delay = parse_delay_seconds(value)
            mode = flow.get("mode", "scheduled")
            if delay is None or (mode == "temporary" and delay == 0):
                await event.reply("مدت را با واحد بنویسید؛ مثل «۱ دقیقه»، «۵ دقیقه» یا «۱ ساعت». پست موقت باید بیشتر از صفر بماند.")
                return
            record = await self.registry.group(group_id)
            link = record.get("channel")
            if not link:
                await event.reply("کانال این گروه ثبت نیست؛ پیش‌نویس لغو شد. ابتدا کانال را ثبت کنید.")
                self.post_flows.pop(key, None)
                return
            try:
                await self._copy_post_content(group_id, flow["refs"])
                entity = await self._resolve_channel(link)
                title = str(getattr(entity, "title", None) or "کانال ثبت‌شده")
            except Exception:
                await event.reply("❌ پیش‌نمایش ساخته نشد؛ پیام‌ها در کانال زمان‌بندی نشدند. دوباره تلاش کنید یا «لغو» بنویسید.")
                return
            flow["delay_seconds"] = delay
            flow["send_at"] = time.time() + delay
            flow["channel_link"] = link
            flow["stage"] = "confirm"
            timing = "همین حالا" if delay == 0 else f"{self._duration_label(delay)} دیگر"
            if mode == "temporary":
                preview_body = (
                    f"《 کانال «{title}» است.\n"
                    f"《 پس از ارسال، پست {self._duration_label(delay)} در کانال می‌ماند.\n"
                    "برای نهایی کردن و انتشار بنویسید\n"
                    "«تایید»؛ برای لغو «لغو» را بفرستید."
                )
            else:
                preview_body = (
                    f"《 کانال «{title}» است.\n"
                    f"《 زمان ارسال: {timing}\n"
                    "برای نهایی کردن و زمان بندی بنویسید\n"
                    "«تایید»؛ برای لغو «لغو» را بفرستید."
                )
            preview_text, preview_entities = self._quoted_template(
                "پیش نمایش بالا برای 📋", preview_body
            )
            await event.reply(preview_text, formatting_entities=preview_entities)
            return
        if action == "post_confirm":
            if flow.get("stage") != "confirm":
                await event.reply("ابتدا محتوا و زمان پست را مشخص کنید.")
                return
            post_id = uuid.uuid4().hex
            try:
                archived_refs = await self._archive_post_refs(flow["refs"])
            except Exception:
                await event.reply("❌ ذخیرهٔ دائمی محتوا انجام نشد؛ پست زمان‌بندی نشد. دوباره تایید کنید یا «لغو» بزنید.")
                return
            post = {
                "group_id": group_id,
                "sender_id": sender_id,
                "channel_link": flow["channel_link"],
                "refs": archived_refs,
                "send_at": time.time() if flow.get("mode") == "temporary" else float(flow["send_at"]),
                "status": "scheduled",
                "temporary": flow.get("mode") == "temporary",
                "retention_seconds": int(flow["delay_seconds"]) if flow.get("mode") == "temporary" else None,
            }
            await self.registry.put_scheduled_post(post_id, post)
            self.post_flows.pop(key, None)
            self._arm_scheduled_post(post_id, post)
            warning = " بخشی از محتوا فقط از پیام اصلی خوانده می‌شود؛ آن پیام‌ها را حذف نکنید." if any(not ref.get("archived") for ref in archived_refs) else ""
            if flow.get("mode") == "temporary":
                await event.reply(
                    f"✅ پست موقت تایید شد؛ انتشار در کانال شروع شد و پس از {self._duration_label(int(flow['delay_seconds']))} پاک می‌شود."
                    + warning
                )
            elif int(flow["delay_seconds"]) == 0:
                await event.reply("✅ پست تایید شد؛ انتشار در کانال شروع شد." + warning)
            else:
                await event.reply(f"✅ پست تایید شد و برای {self._duration_label(int(flow['delay_seconds']))} دیگر زمان‌بندی شد." + warning)
            return

    @staticmethod
    def _duration_label(seconds: int) -> str:
        hours, rest = divmod(max(0, seconds), 3600)
        minutes, seconds = divmod(rest, 60)
        parts = []
        if hours:
            parts.append(f"{hours} ساعت")
        if minutes:
            parts.append(f"{minutes} دقیقه")
        if seconds or not parts:
            parts.append(f"{seconds} ثانیه")
        return " و ".join(parts).translate(str.maketrans("0123456789", "۰۱۲۳۴۵۶۷۸۹"))

    def _quoted_template(self, header: str, body: str) -> tuple[str, list[Any]]:
        from splusthon.tl.types import MessageEntityBlockquote, MessageEntityBold

        text = f"{header}\n{body}"
        entities = [
            MessageEntityBlockquote(offset=0, length=self._utf16_length(header)),
            MessageEntityBold(offset=0, length=self._utf16_length(text)),
        ]
        return text, entities

    def _post_content_prompt(self, mode: str = "scheduled") -> tuple[str, list[Any]]:
        title = "پست موقت" if mode == "temporary" else "پست خودکار 🎯"
        return self._quoted_template(
            title,
            "لطفا متن ؛ فیلم ؛ گیف و .. رو همراه کپشن یا بدون کپشن ارسال کنید تا در کانال منتشر کنم",
        )

    def _post_time_prompt(self, mode: str = "scheduled") -> tuple[str, list[Any]]:
        if mode == "temporary":
            return self._quoted_template(
                "مدت ماندگاری پست در کانال",
                "در چه زمانی پس از ارسال پاک شود؟\n۱ دقیقه\n۵ دقیقه\n۱ ساعت",
            )
        return self._quoted_template(
            "در چه ساعت / دقیقه / ثانیه به کانال ارسال شود ؟ مثال دستوری",
            "۱ ساعت\n۱ دقیقه\n۳ ثانیه\n\nاگر میخواهید همین حالا ارسال شود بنویسید «الان»",
        )

    def _arm_post_content_finalize(self, key: tuple[int, int], group_id: int) -> None:
        previous = self.content_finalize_tasks.pop(key, None)
        if previous:
            previous.cancel()

        async def finalize_after_pause() -> None:
            try:
                await asyncio.sleep(1.5)
                flow = self.post_flows.get(key)
                if flow and flow.get("stage") == "content" and flow.get("refs"):
                    flow["stage"] = "time"
                    text, entities = self._post_time_prompt(flow.get("mode", "scheduled"))
                    await self.client.send_message(group_id, text, formatting_entities=entities)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                if self.content_finalize_tasks.get(key) is asyncio.current_task():
                    self.content_finalize_tasks.pop(key, None)

        self.content_finalize_tasks[key] = asyncio.create_task(
            finalize_after_pause(), name=f"foxchanel-post-prompt-{group_id}"
        )

    async def _ask_post_time(self, event: Any, key: tuple[int, int], flow: dict[str, Any]) -> None:
        task = self.content_finalize_tasks.pop(key, None)
        if task:
            task.cancel()
        flow["stage"] = "time"
        text, entities = self._post_time_prompt(flow.get("mode", "scheduled"))
        await event.reply(text, formatting_entities=entities)

    async def _send_help(self, event: Any) -> None:
        lines = [
            "🛰برای گذاشتن پست خودکار در کانال بنویسید",
            "پست خودکار",
            "🕯برای ارسال پست موقتی در کانال بنویسید",
            "پست موقت",
            "✂️ برای ویرایش یک پیام در کانال بنویسید",
            "ویرایش پیام",
            "📮برای ارسال در لحظه یک پیام بنویسید؛ قالب‌های بولد و نقل‌قول هم حفظ می‌شوند",
            "ارسال پیام [متن]",
            "ارسال پیام سلام",
            "🧹برای پاک کردن یک یا چند پیام در کانال بنویسید",
            "پاک پیام",
        ]
        text = "\n".join(lines)
        entities = self._template_entities(
            text,
            {"پست خودکار", "پست موقت", "ویرایش پیام", "پاک پیام"},
            set(lines),
        )
        from splusthon.tl.types import MessageEntityBlockquote

        send_block_offset = self._utf16_length("\n".join(lines[:7]) + "\n")
        send_block_text = "\n".join(lines[7:9])
        entities.append(
            MessageEntityBlockquote(
                offset=send_block_offset,
                length=self._utf16_length(send_block_text),
            )
        )
        entities.sort(
            key=lambda entity: (
                int(getattr(entity, "offset", 0) or 0),
                0 if isinstance(entity, MessageEntityBlockquote) else 1,
            )
        )
        await event.reply(text, formatting_entities=entities)

    async def _archive_post_refs(self, refs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        messages = await self._load_post_messages(refs)
        archived_refs = []
        for original, message in zip(refs, messages):
            ref = dict(original)
            try:
                copied = await self.client.send_message("me", message)
                if isinstance(copied, (list, tuple)):
                    copied = copied[0] if copied else None
                copied_id = getattr(copied, "id", None)
                if copied_id is not None:
                    ref["chat_id"], ref["message_id"], ref["archived"] = "me", int(copied_id), True
                else:
                    ref["archived"] = False
            except Exception:
                ref["archived"] = False
            archived_refs.append(ref)
        return archived_refs

    async def _load_post_messages(self, refs: list[dict[str, Any]]) -> list[Any]:
        messages = []
        for ref in refs:
            message = await self.client.get_messages(ref.get("chat_id"), ids=ref.get("message_id"))
            if isinstance(message, (list, tuple)):
                message = message[0] if message else None
            if message is None:
                raise ValueError("source message unavailable")
            messages.append(message)
        return messages

    @staticmethod
    def _result_messages(result: Any) -> list[Any]:
        if result is None:
            return []
        if isinstance(result, (list, tuple)):
            return [message for message in result if message is not None]
        return [result]

    async def _copy_post_content(
        self,
        target: Any,
        refs: list[dict[str, Any]],
        on_sent: Any = None,
    ) -> list[int]:
        messages = await self._load_post_messages(refs)
        sent_ids: list[int] = []

        async def record_result(result: Any) -> None:
            outputs = self._result_messages(result)
            ids = [int(message.id) for message in outputs if getattr(message, "id", None) is not None]
            if len(ids) != len(outputs):
                raise RuntimeError("channel send did not return every published message id")
            if not ids:
                raise RuntimeError("channel send returned no published message ids")
            sent_ids.extend(ids)
            if on_sent:
                await on_sent(list(sent_ids))

        index = 0
        while index < len(messages):
            album_id = refs[index].get("album_id")
            if album_id is not None and getattr(messages[index], "media", None) is not None:
                end = index + 1
                while (
                    end < len(messages)
                    and refs[end].get("album_id") == album_id
                    and getattr(messages[end], "media", None) is not None
                ):
                    end += 1
                if end - index > 1:
                    batch = messages[index:end]
                    result = await self.client.send_file(
                        target,
                        [message.media for message in batch],
                        caption=[getattr(message, "message", "") or "" for message in batch],
                        formatting_entities=[getattr(message, "entities", None) or [] for message in batch],
                        parse_mode=None,
                    )
                    await record_result(result)
                    index = end
                    continue
            result = await self.client.send_message(target, messages[index])
            await record_result(result)
            index += 1
        return sent_ids

    async def _delete_post_sources(self, refs: list[dict[str, Any]]) -> None:
        grouped: dict[str, list[int]] = {}
        for ref in refs:
            if ref.get("chat_id") == "me" and isinstance(ref.get("message_id"), int):
                grouped.setdefault("me", []).append(ref["message_id"])
        for chat, message_ids in grouped.items():
            try:
                await self.client.delete_messages(chat, message_ids)
            except Exception:
                pass

    async def _publish_worker(self) -> None:
        while True:
            post_id = await self.publish_queue.get()
            post = (await self.registry.scheduled_posts()).get(post_id)
            sent_at: float | None = None
            sent_ids: list[int] = []
            try:
                if not post or post.get("status") != "scheduled":
                    continue
                await self.registry.update_scheduled_post(post_id, status="sending")
                entity = await self._resolve_channel(post["channel_link"])

                async def remember_sent(message_ids: list[int]) -> None:
                    nonlocal sent_at, sent_ids
                    if sent_at is None:
                        sent_at = time.time()
                    sent_ids = list(message_ids)
                    if post.get("temporary"):
                        await self.registry.update_scheduled_post(
                            post_id, published_message_ids=sent_ids, sent_at=sent_at
                        )

                await self._copy_post_content(entity, post["refs"], on_sent=remember_sent)
                if post.get("temporary"):
                    retention = max(1, int(post.get("retention_seconds") or 0))
                    sent_at = time.time()
                    delete_at = sent_at + retention
                    await self.registry.update_scheduled_post(
                        post_id,
                        status="delete_scheduled",
                        published_message_ids=sent_ids,
                        sent_at=sent_at,
                        delete_at=delete_at,
                    )
                    updated = (await self.registry.scheduled_posts()).get(post_id, {})
                    self._arm_scheduled_post(post_id, updated)
                    await self._delete_post_sources(post["refs"])
                    try:
                        await self.client.send_message(
                            post["group_id"],
                            f"✅ پست موقت در کانال منتشر شد و پس از {self._duration_label(retention)} پاک می‌شود.",
                        )
                    except Exception:
                        pass
                else:
                    await self.registry.delete_scheduled_post(post_id)
                    await self._delete_post_sources(post["refs"])
                    try:
                        await self.client.send_message(post["group_id"], "✅ پست خودکار در کانال ارسال شد.")
                    except Exception:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception:
                if post:
                    if post.get("temporary") and sent_ids:
                        sent_at = sent_at or time.time()
                        retention = max(1, int(post.get("retention_seconds") or 0))
                        delete_at = max(time.time(), sent_at + retention)
                        await self.registry.update_scheduled_post(
                            post_id,
                            status="delete_scheduled",
                            published_message_ids=sent_ids,
                            sent_at=sent_at,
                            delete_at=delete_at,
                            error="partial_publish",
                        )
                        updated = (await self.registry.scheduled_posts()).get(post_id, {})
                        self._arm_scheduled_post(post_id, updated)
                        message = "⚠️ انتشار پست موقت کامل نشد؛ پیام‌هایی که منتشر شدند برای پاک‌سازی زمان‌بندی شدند."
                    else:
                        await self.registry.update_scheduled_post(post_id, status="failed", error="publish_failed")
                        message = "❌ ارسال پست کامل نشد. برای جلوگیری از ارسال تکراری، خودکار دوباره امتحان نمی‌شود."
                    try:
                        await self.client.send_message(post["group_id"], message)
                    except Exception:
                        pass
            finally:
                self.publish_queue.task_done()

    async def _delete_worker(self) -> None:
        while True:
            post_id = await self.delete_queue.get()
            post = (await self.registry.scheduled_posts()).get(post_id)
            try:
                if not post or post.get("status") not in {"delete_scheduled", "deleting"}:
                    continue
                message_ids = [int(value) for value in post.get("published_message_ids", [])]
                if not message_ids:
                    await self.registry.update_scheduled_post(
                        post_id, status="failed", error="published_message_ids_missing"
                    )
                    continue
                await self.registry.update_scheduled_post(post_id, status="deleting")
                entity = await self._resolve_channel(post["channel_link"])
                await self.client.delete_messages(entity, message_ids)
                await self.registry.delete_scheduled_post(post_id)
                try:
                    await self.client.send_message(post["group_id"], "✅ پست موقت از کانال پاک شد.")
                except Exception:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception:
                if post:
                    retry_at = time.time() + 60
                    await self.registry.update_scheduled_post(
                        post_id, status="delete_scheduled", delete_at=retry_at, error="delete_failed"
                    )
                    updated = (await self.registry.scheduled_posts()).get(post_id, {})
                    self._arm_scheduled_post(post_id, updated)
                    try:
                        await self.client.send_message(
                            post["group_id"],
                            "⚠️ حذف پست موقت از کانال با خطا مواجه شد؛ ربات یک دقیقهٔ دیگر دوباره تلاش می‌کند.",
                        )
                    except Exception:
                        pass
            finally:
                self.delete_queue.task_done()

    async def _send_message(
        self, event: Any, group_id: int, text: str, entities: list[Any] | None = None
    ) -> None:
        record = await self.registry.group(group_id)
        link = record.get("channel")
        if not link:
            await event.reply("ابتدا کانال همین گروه را با «ثبت کانال [لینک]» ثبت کنید.")
            return
        entity = await self._resolve_channel(link)
        await self.client.send_message(
            entity, text, formatting_entities=list(entities or [])
        )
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
        client = SoroushClient(StringSession(session_string), int(api_id), api_hash, sequential_updates=True)
    else:
        client = SoroushClient(StringSession(session_string), sequential_updates=True)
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
