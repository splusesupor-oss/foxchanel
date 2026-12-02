"""Small, offline-testable command and state helpers for foxchanel."""
from __future__ import annotations

import asyncio
import copy
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


OWNER_COMMAND = "ثبت مالک"
CHANNEL_PREFIX = "ثبت کانال "
SEND_PREFIX = "ارسال پیام "
PHOTO_SETUP_PREFIX = "تنظیم عکس "
PHOTO_RESET_PREFIX = "لغو عکس "
PHOTO_CANCEL = "لغو تنظیم عکس"
AUTO_POST = "پست خودکار"
EDIT_MESSAGE = "ویرایش پیام"
DELETE_MESSAGE = "پاک پیام"
POST_FINISH = "پایان محتوا"
POST_CONFIRM = "تایید"
POST_CANCEL = "لغو"
_DIGIT_TRANSLATION = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")


def normalize_command_text(text: str) -> str:
    return " ".join(str(text or "").replace("\u200c", " ").replace("ي", "ی").replace("ك", "ک").split())


class UserFacingError(Exception):
    """A short, reviewed error string safe to show in the management group."""


def _raw_send_body(text: str) -> str | None:
    """Extract the exact text after the send command, without normalizing its body."""
    raw_text = str(text or "")
    tokenized = raw_text.replace("\u200c", " ")
    tokens = list(re.finditer(r"\S+", tokenized))
    if len(tokens) < 3:
        return None
    command = " ".join(normalize_command_text(token.group(0)) for token in tokens[:2])
    if command != "ارسال پیام":
        return None

    body_start = tokens[1].end()
    while body_start < len(raw_text) and (raw_text[body_start].isspace() or raw_text[body_start] == "\u200c"):
        body_start += 1
    body = raw_text[body_start:]
    return body if body.strip() else None


def parse_command(text: str) -> tuple[str, str] | None:
    """Return (kind, argument) for supported Persian group commands."""
    raw_text = str(text or "")
    text = normalize_command_text(raw_text)
    if text == OWNER_COMMAND:
        return "owner", ""
    if text in {"فعال سازی", "فعال‌سازی"}:
        return "activate", ""
    if text == PHOTO_CANCEL:
        return "photo_cancel", ""
    if text == AUTO_POST:
        return "post_start", ""
    if text == EDIT_MESSAGE:
        return "edit_start", ""
    if text == DELETE_MESSAGE:
        return "delete_start", ""
    if text == "پست موقت":
        return "post_temp_start", ""
    if text == POST_FINISH:
        return "post_finish", ""
    if text in {POST_CONFIRM, "تأیید"}:
        return "post_confirm", ""
    if text == POST_CANCEL:
        return "post_cancel", ""
    if text == "راهنما":
        return "help", ""
    if text.startswith(PHOTO_SETUP_PREFIX):
        command = normalize_command_text(text[len(PHOTO_SETUP_PREFIX):])
        return ("photo_setup", command) if command else None
    if text.startswith(PHOTO_RESET_PREFIX):
        command = normalize_command_text(text[len(PHOTO_RESET_PREFIX):])
        return ("photo_reset", command) if command else None
    if text.startswith(CHANNEL_PREFIX):
        value = text[len(CHANNEL_PREFIX):].strip()
        return ("channel", value) if value else None
    if text.startswith(SEND_PREFIX):
        value = _raw_send_body(raw_text)
        return ("send", value) if value is not None else None
    return None


def parse_delay_seconds(value: str) -> int | None:
    """Parse Persian/English durations; M:SS and H:MM:SS are supported."""
    text = normalize_command_text(value).translate(_DIGIT_TRANSLATION).lower()
    if text in {"الان", "همین الان"}:
        return 0
    if re.fullmatch(r"\d+(?::\d+){1,2}", text):
        parts = [int(part) for part in text.split(":")]
        if len(parts) == 2:
            minutes, seconds = parts
            if seconds >= 60:
                return None
            total = minutes * 60 + seconds
        else:
            hours, minutes, seconds = parts
            if minutes >= 60 or seconds >= 60:
                return None
            total = hours * 3600 + minutes * 60 + seconds
        return total if 0 < total <= 31_536_000 else None

    unit_pattern = re.compile(r"(\d+)\s*(ساعته|ساعت|دقایق|دقیقه|ثانیه)")
    matches = list(unit_pattern.finditer(text))
    if not matches:
        return None
    residual = unit_pattern.sub("", text)
    if re.sub(r"[\s،,و]+", "", residual):
        return None
    total = 0
    for match in matches:
        amount = int(match.group(1))
        unit = match.group(2)
        if unit in {"ساعت", "ساعته"}:
            total += amount * 3600
        elif unit in {"دقیقه", "دقایق"}:
            total += amount * 60
        else:
            total += amount
    return total if 0 < total <= 31_536_000 else None


def normalize_channel_link(value: str) -> tuple[str, str]:
    """Validate known Soroush public/invite links; return (kind, target).

    Private invite links are only inspected, never imported/joined. The account
    must already be a member of the target channel.
    """
    raw = (value or "").strip()
    if re.fullmatch(r"@[A-Za-z0-9_]{3,64}", raw):
        return "public", raw[1:]
    if not raw.startswith(("https://", "http://")):
        raise ValueError("لینک باید با @ یا آدرس کامل سروش‌پلاس باشد.")
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower()
    if host not in {"splus.ir", "www.splus.ir", "web.splus.ir", "soroushplus.com", "www.soroushplus.com"}:
        raise ValueError("فقط لینک‌های دامنهٔ سروش‌پلاس پذیرفته می‌شوند.")
    path = parsed.path.strip("/")
    invite = re.search(r"(?:^|/)(?:joingroup|joinchat|invite)/([A-Za-z0-9_-]+)$", path)
    if invite:
        return "private", invite.group(1)
    if path.startswith("+") and re.fullmatch(r"\+[A-Za-z0-9_-]+", path):
        return "private", path[1:]
    if re.fullmatch(r"@?[A-Za-z0-9_]{3,64}", path):
        return "public", path.lstrip("@")
    raise ValueError("قالب لینک کانال سروش‌پلاس شناخته نشد.")


def channel_link_from_text(text: str) -> str:
    """Extract the first supported Soroush channel URL/@username from text."""
    candidates = re.findall(r"https?://[^\s<>]+|@[A-Za-z0-9_]{3,64}", text or "")
    for candidate in candidates:
        candidate = candidate.rstrip(".,؛،!؟)】]")
        try:
            normalize_channel_link(candidate)
            return candidate
        except ValueError:
            continue
    raise UserFacingError("پیام ریپلای‌شده لینک معتبر کانال سروش‌پلاس ندارد.")


def is_authorized(global_owner_id: int, group_owner_ids: list[int], sender_id: int | None) -> bool:
    return sender_id is not None and sender_id in {global_owner_id, *group_owner_ids}


_MESSAGE_LINK_HOSTS = {
    "splus.ir", "www.splus.ir", "web.splus.ir",
    "soroushplus.com", "www.soroushplus.com",
}
_MESSAGE_QUERY_KEYS = (
    "message_id", "messageid", "msg_id", "msgid", "post_id", "postid", "post", "msg", "mid", "m",
)
_MESSAGE_ID_RE = re.compile(r"-?\d{1,20}")


def parse_message_link(value: str) -> tuple[str, int]:
    """Return (channel reference, message id) from a Soroush Plus message URL.

    Supported shapes include public links like ``/channel/123``, channel-ID
    links like ``/c/12345/678``, invite links with a trailing message ID, and
    a channel path with a message ID in its query string. Arbitrary hosts and
    non-message links are rejected before any network request is made.
    """
    from urllib.parse import parse_qs, unquote, urlparse

    raw = str(value or "").strip().strip("<>")
    candidates = re.findall(r"https?://[^\s<>]+", raw, flags=re.IGNORECASE)
    if candidates:
        raw = candidates[0].rstrip(".,؛،!؟)]}>'\"»")
    if not raw:
        raise ValueError("لینک پیام خالی است.")
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower()
    if parsed.scheme.lower() not in {"http", "https"} or host not in _MESSAGE_LINK_HOSTS:
        raise ValueError("فقط لینک پیام‌های سروش‌پلاس پذیرفته می‌شوند.")

    parts = [unquote(part).strip() for part in parsed.path.split("/") if part.strip()]
    query = {key.lower(): values for key, values in parse_qs(parsed.query).items()}
    message_id: int | None = None
    channel_ref: str | None = None

    if len(parts) >= 2 and _MESSAGE_ID_RE.fullmatch(parts[-1]):
        message_id = int(parts[-1])
        before = parts[:-1]
        if before and before[-1].lower() in {"message", "messages", "post", "posts", "msg"}:
            before = before[:-1]
        first = before[0].lower() if before else ""
        if first in {"c", "channel", "channels", "chat"} and len(before) == 2:
            channel_ref = before[1]
        elif first in {"joingroup", "joinchat", "invite"} and len(before) == 2:
            channel_ref = f"https://{host}/{before[0]}/{before[1]}"
        elif first.startswith("+") and len(before) == 1:
            channel_ref = f"https://{host}/{before[0]}"
        elif len(before) == 1:
            channel_ref = before[0]
    else:
        query_id = next(
            (values[0] for key in _MESSAGE_QUERY_KEYS for values in [query.get(key, [])] if values),
            None,
        )
        if query_id and _MESSAGE_ID_RE.fullmatch(query_id):
            message_id = int(query_id)
            query_parts = list(parts)
            if query_parts and query_parts[-1].lower() in {"message", "messages", "post", "posts", "msg"}:
                query_parts = query_parts[:-1]
            if len(query_parts) >= 2 and query_parts[0].lower() in {"c", "channel", "channels", "chat"}:
                channel_ref = query_parts[1]
            elif len(query_parts) >= 2 and query_parts[0].lower() in {"joingroup", "joinchat", "invite"}:
                channel_ref = f"https://{host}/{query_parts[0]}/{query_parts[1]}"
            elif query_parts and query_parts[0].startswith("+"):
                channel_ref = f"https://{host}/{query_parts[0]}"
            elif query_parts:
                channel_ref = query_parts[-1]

    if message_id is None or message_id <= 0 or not channel_ref:
        raise ValueError("قالب لینک پیام سروش‌پلاس شناخته نشد؛ لینک مستقیم همان پیام را بفرستید.")
    if not _MESSAGE_ID_RE.fullmatch(channel_ref) and not channel_ref.startswith("https://"):
        channel_ref = channel_ref.lstrip("@").strip()
        if not channel_ref or channel_ref.lower() in {"c", "channel", "channels", "chat"}:
            raise ValueError("شناسهٔ کانال در لینک پیام پیدا نشد.")
    return channel_ref, message_id


def message_link_from_text(text: str) -> tuple[str, int]:
    """Find the first valid Soroush Plus message URL inside a message."""
    candidates = re.findall(r"https?://[^\s<>]+", str(text or ""), flags=re.IGNORECASE)
    for candidate in candidates:
        try:
            return parse_message_link(candidate)
        except ValueError:
            continue
    raise UserFacingError("لینک پیام معتبر سروش‌پلاس در پیام پیدا نشد.")


def utf16_length(text: str) -> int:
    """Return the offset unit used by Soroush message formatting entities."""
    return len(str(text).encode("utf-16-le")) // 2


def _entity_slice(entity: Any, start: int, end: int) -> Any | None:
    """Shallow-copy a message entity while retaining its non-range fields."""
    if end <= start:
        return None
    result = copy.copy(entity)
    result.offset = int(start)
    result.length = int(end - start)
    return result


def _clip_entity_range(
    entity: Any, start: int, end: int, shift: int = 0
) -> Any | None:
    entity_start = int(getattr(entity, "offset", 0) or 0)
    entity_end = entity_start + int(getattr(entity, "length", 0) or 0)
    clipped_start = max(entity_start, start)
    clipped_end = min(entity_end, end)
    if clipped_end <= clipped_start:
        return None
    return _entity_slice(entity, clipped_start + shift, clipped_end + shift)


def slice_formatted_entities(
    text: str, entities: list[Any] | None, start_index: int
) -> list[Any]:
    """Clip entities to text[start_index:] and shift offsets to the slice origin."""
    text = str(text or "")
    start_index = max(0, min(len(text), int(start_index)))
    start = utf16_length(text[:start_index])
    end = utf16_length(text)
    return [
        clipped for entity in entities or []
        if (clipped := _clip_entity_range(entity, start, end, -start)) is not None
    ]


def append_formatted_text(
    current_text: str,
    current_entities: list[Any] | None,
    added_text: str,
    added_entities: list[Any] | None,
) -> tuple[str, list[Any]]:
    """Append text with exactly one blank line and shift UTF-16 entities."""
    current_text = str(current_text or "")
    added_text = str(added_text or "")
    left_entities = list(current_entities or [])
    right_entities = list(added_entities or [])
    if not current_text:
        return added_text, right_entities
    if not added_text:
        return current_text, left_entities

    left_end_index = len(current_text)
    while left_end_index and current_text[left_end_index - 1] in "\r\n":
        left_end_index -= 1
    right_start_index = 0
    while right_start_index < len(added_text) and added_text[right_start_index] in "\r\n":
        right_start_index += 1
    left_text = current_text[:left_end_index]
    right_text = added_text[right_start_index:]
    if not left_text:
        return added_text, right_entities
    if not right_text:
        return current_text, left_entities

    left_end = utf16_length(left_text)
    right_start = utf16_length(added_text[:right_start_index])
    right_end = utf16_length(added_text)
    right_shift = left_end + 2 - right_start
    preserved = [
        clipped for entity in left_entities
        if (clipped := _clip_entity_range(entity, 0, left_end)) is not None
    ]
    shifted = [
        clipped for entity in right_entities
        if (clipped := _clip_entity_range(entity, right_start, right_end, right_shift)) is not None
    ]
    return left_text + "\n\n" + right_text, preserved + shifted


def replace_formatted_fragment(
    current_text: str,
    current_entities: list[Any] | None,
    old_fragment: str,
    new_text: str,
    new_entities: list[Any] | None,
) -> tuple[str, list[Any]]:
    """Replace one unique literal substring and preserve/shift Soroush entities.

    Existing formatting is clipped around the replaced range; formatting on the
    incoming replacement is copied at its new UTF-16 offset. Requiring one
    exact match prevents accidental edits to multiple similar phrases.
    """
    current_text = str(current_text or "")
    old_fragment = str(old_fragment or "")
    new_text = str(new_text or "")
    if not old_fragment:
        raise ValueError("عبارت قبلی نمی‌تواند خالی باشد.")
    matches = []
    cursor = 0
    while True:
        match = current_text.find(old_fragment, cursor)
        if match < 0:
            break
        matches.append(match)
        cursor = match + 1
    if not matches:
        raise ValueError("عبارت قبلی در متن پیام پیدا نشد.")
    if len(matches) > 1:
        raise ValueError("عبارت در پیام چند بار آمده است؛ عبارت طولانی‌تر و یکتایی بفرستید.")

    start_index = matches[0]
    end_index = start_index + len(old_fragment)
    start = utf16_length(current_text[:start_index])
    end = utf16_length(current_text[:end_index])
    new_length = utf16_length(new_text)
    delta = new_length - (end - start)
    result_text = current_text[:start_index] + new_text + current_text[end_index:]

    result_entities: list[Any] = []
    for entity in current_entities or []:
        entity_start = int(getattr(entity, "offset", 0) or 0)
        entity_length = int(getattr(entity, "length", 0) or 0)
        entity_end = entity_start + entity_length
        if entity_length <= 0:
            continue
        if entity_end <= start:
            clipped = _entity_slice(entity, entity_start, entity_end)
            if clipped:
                result_entities.append(clipped)
        elif entity_start >= end:
            clipped = _entity_slice(entity, entity_start + delta, entity_end + delta)
            if clipped:
                result_entities.append(clipped)
        else:
            if entity_start < start:
                clipped = _entity_slice(entity, entity_start, start)
                if clipped:
                    result_entities.append(clipped)
            if entity_end > end:
                suffix_start = start + new_length
                suffix_end = entity_end + delta
                clipped = _entity_slice(entity, suffix_start, suffix_end)
                if clipped:
                    result_entities.append(clipped)

    for entity in new_entities or []:
        entity_start = int(getattr(entity, "offset", 0) or 0)
        entity_length = int(getattr(entity, "length", 0) or 0)
        clipped = _entity_slice(entity, start + entity_start,
                                start + entity_start + entity_length)
        if clipped:
            result_entities.append(clipped)
    return result_text, result_entities


class Registry:
    """Atomic JSON registry; tiny state, no database daemon or background polling."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = asyncio.Lock()
        self.data: dict[str, Any] = {"groups": {}, "command_photos": {}, "scheduled_posts": {}}

    async def load(self) -> None:
        async with self.lock:
            try:
                value = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(value, dict) and isinstance(value.get("groups"), dict):
                    self.data = value
                    if not isinstance(self.data.get("command_photos"), dict):
                        self.data["command_photos"] = {}
                    if not isinstance(self.data.get("scheduled_posts"), dict):
                        self.data["scheduled_posts"] = {}
            except FileNotFoundError:
                pass
            except (OSError, json.JSONDecodeError):
                raise RuntimeError(f"فایل دادهٔ برنامه معتبر نیست: {self.path}")

    async def group(self, group_id: int) -> dict[str, Any]:
        async with self.lock:
            return dict(self.data["groups"].get(str(group_id), {}))

    async def set_owner(self, group_id: int, user_id: int) -> None:
        async with self.lock:
            row = self.data["groups"].setdefault(str(group_id), {"owners": [], "channel": None})
            owners = set(int(x) for x in row.get("owners", []))
            owners.add(int(user_id))
            row["owners"] = sorted(owners)
            await self._save_locked()

    async def set_channel(self, group_id: int, link: str) -> None:
        async with self.lock:
            row = self.data["groups"].setdefault(str(group_id), {"owners": [], "channel": None})
            row["channel"] = link
            row.setdefault("owners", [])
            await self._save_locked()

    async def command_photo(self, command: str) -> dict[str, Any] | None:
        key = normalize_command_text(command)
        async with self.lock:
            entry = self.data.get("command_photos", {}).get(key)
            return dict(entry) if isinstance(entry, dict) else None

    async def set_command_photo(self, command: str, source: dict[str, Any]) -> None:
        key = normalize_command_text(command)
        async with self.lock:
            self.data.setdefault("command_photos", {})[key] = dict(source)
            await self._save_locked()

    async def delete_command_photo(self, command: str) -> bool:
        key = normalize_command_text(command)
        async with self.lock:
            removed = self.data.setdefault("command_photos", {}).pop(key, None) is not None
            if removed:
                await self._save_locked()
            return removed

    async def put_scheduled_post(self, post_id: str, post: dict[str, Any]) -> None:
        async with self.lock:
            self.data.setdefault("scheduled_posts", {})[str(post_id)] = dict(post)
            await self._save_locked()

    async def scheduled_posts(self) -> dict[str, dict[str, Any]]:
        async with self.lock:
            return {
                str(key): dict(value)
                for key, value in self.data.setdefault("scheduled_posts", {}).items()
                if isinstance(value, dict)
            }

    async def update_scheduled_post(self, post_id: str, **changes: Any) -> None:
        async with self.lock:
            post = self.data.setdefault("scheduled_posts", {}).get(str(post_id))
            if isinstance(post, dict):
                post.update(changes)
                await self._save_locked()

    async def delete_scheduled_post(self, post_id: str) -> dict[str, Any] | None:
        async with self.lock:
            post = self.data.setdefault("scheduled_posts", {}).pop(str(post_id), None)
            if post is not None:
                await self._save_locked()
            return dict(post) if isinstance(post, dict) else None

    async def _save_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(prefix=".state-", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(self.data, stream, ensure_ascii=False, separators=(",", ":"))
                stream.write("\n")
            os.chmod(temp_name, 0o600)
            os.replace(temp_name, self.path)
        finally:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass
