#!/usr/bin/env python3
"""One-shot interactive login that writes only this project's session key."""
from __future__ import annotations

import asyncio
import getpass
import os
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"
SESSION_KEY = "FOXCHANEL_SESSION_STRING"


def load_env() -> None:
    if not ENV_FILE.exists():
        return
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        if not line or line.lstrip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def save_session(value: str) -> None:
    rows = ENV_FILE.read_text(encoding="utf-8").splitlines() if ENV_FILE.exists() else []
    prefix = SESSION_KEY + "="
    out, replaced = [], False
    for row in rows:
        if row.startswith(prefix):
            out.append(prefix + value)
            replaced = True
        else:
            out.append(row)
    if not replaced:
        out.append(prefix + value)
    fd, temp = tempfile.mkstemp(prefix=".env.login-", dir=ROOT)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write("\n".join(out) + "\n")
        os.chmod(temp, 0o600)
        os.replace(temp, ENV_FILE)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


async def login() -> None:
    load_env()
    try:
        from splusthon import SoroushClient
        from splusthon.sessions import StringSession
    except ImportError as error:
        raise SystemExit("ابتدا pip install -r requirements.txt را اجرا کنید.") from error

    api_id, api_hash = os.getenv("FOXCHANEL_API_ID"), os.getenv("FOXCHANEL_API_HASH")
    if api_id and api_hash:
        client = SoroushClient(StringSession(), int(api_id), api_hash)
    else:
        client = SoroushClient(StringSession())
    try:
        await asyncio.wait_for(client.connect(), timeout=30)
        phone = input("شمارهٔ حساب اختصاصی سروش‌پلاس (با پیش‌شماره): ").strip()
        await asyncio.wait_for(client.send_code_request(phone), timeout=30)
        code = input("کد ورود سروش‌پلاس: ").strip()
        try:
            await asyncio.wait_for(client.sign_in(phone, code), timeout=45)
        except Exception as error:
            if "password" not in type(error).__name__.lower():
                raise
            password = getpass.getpass("رمز دومرحله‌ای: ")
            await asyncio.wait_for(client.sign_in(password=password), timeout=45)
        value = client.session.save()
        if not value:
            raise RuntimeError("کتابخانه نشست معتبری برنگرداند.")
        save_session(value)
        print(f"✅ نشست در {SESSION_KEY} داخل .env همین پروژه ذخیره شد؛ خود مقدار نمایش داده نمی‌شود.")
        print("آن حساب باید جداگانه عضو کانال شود و دسترسی ادمینی لازم را داشته باشد.")
    except Exception as error:
        print(f"❌ ورود ناموفق بود ({type(error).__name__}). هیچ نشست دیگری خوانده یا تغییر داده نشد.")
        raise SystemExit(1) from error
    finally:
        try:
            await asyncio.wait_for(client.disconnect(), timeout=10)
        except Exception:
            pass


if __name__ == "__main__":
    asyncio.run(login())
