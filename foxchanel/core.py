"""Small, offline-testable command and state helpers for foxchanel."""
from __future__ import annotations

import asyncio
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


def normalize_command_text(text: str) -> str:
    return " ".join(str(text or "").replace("\u200c", " ").replace("ي", "ی").replace("ك", "ک").split())


class UserFacingError(Exception):
    """A short, reviewed error string safe to show in the management group."""


def parse_command(text: str) -> tuple[str, str] | None:
    """Return (kind, argument) for supported Persian group commands."""
    text = normalize_command_text(text)
    if text == OWNER_COMMAND:
        return "owner", ""
    if text in {"فعال سازی", "فعال‌سازی"}:
        return "activate", ""
    if text == PHOTO_CANCEL:
        return "photo_cancel", ""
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
        value = text[len(SEND_PREFIX):]
        return ("send", value) if value.strip() else None
    return None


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
    if host not in {"splus.ir", "www.splus.ir", "soroushplus.com", "www.soroushplus.com"}:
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


class Registry:
    """Atomic JSON registry; tiny state, no database daemon or background polling."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = asyncio.Lock()
        self.data: dict[str, Any] = {"groups": {}, "command_photos": {}}

    async def load(self) -> None:
        async with self.lock:
            try:
                value = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(value, dict) and isinstance(value.get("groups"), dict):
                    self.data = value
                    if not isinstance(self.data.get("command_photos"), dict):
                        self.data["command_photos"] = {}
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
