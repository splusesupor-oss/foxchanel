import asyncio
import tempfile
import unittest
from pathlib import Path

from foxchanel.app import FoxChanel
from foxchanel.core import (
    Registry,
    channel_link_from_text,
    is_authorized,
    normalize_channel_link,
    parse_command,
)


class FakeReply:
    sender_id = 2468
    raw_text = "https://splus.ir/joingroup/AYyWMHOAvPTuT_KEiwZpMQ"


class FakeEvent:
    def __init__(self, text, sender_id=37858988, chat_id=-10001, reply=None):
        self.raw_text = text
        self.sender_id = sender_id
        self.chat_id = chat_id
        self.is_private = False
        self.reply_target = reply
        self.replies = []

    async def reply(self, text):
        self.replies.append(text)

    async def get_reply_message(self):
        return self.reply_target


class FakeClient:
    def __init__(self):
        self.sent = []

    async def get_entity(self, target):
        return {"public": target}

    async def __call__(self, request):
        return type("InviteResult", (), {"chat": {"private": request.hash}})()

    async def send_message(self, entity, text):
        self.sent.append((entity, text))


class CoreTests(unittest.TestCase):
    def test_command_parser(self):
        self.assertEqual(parse_command("ثبت مالک"), ("owner", ""))
        self.assertEqual(parse_command("فعال سازی"), ("activate", ""))
        self.assertEqual(parse_command("فعال‌سازی"), ("activate", ""))
        self.assertEqual(parse_command("ثبت کانال @my_channel"), ("channel", "@my_channel"))
        self.assertEqual(parse_command("ارسال پیام سلام"), ("send", "سلام"))
        self.assertIsNone(parse_command("ارسال پیام   "))
        self.assertIsNone(parse_command("سلام"))

    def test_link_validation(self):
        self.assertEqual(normalize_channel_link("@test_channel"), ("public", "test_channel"))
        self.assertEqual(normalize_channel_link("https://splus.ir/test_channel"), ("public", "test_channel"))
        self.assertEqual(normalize_channel_link("https://splus.ir/joingroup/AbC_12"), ("private", "AbC_12"))
        self.assertEqual(
            channel_link_from_text("https://splus.ir/joingroup/AYyWMHOAvPTuT_KEiwZpMQ فعال سازی"),
            "https://splus.ir/joingroup/AYyWMHOAvPTuT_KEiwZpMQ",
        )
        with self.assertRaises(ValueError):
            normalize_channel_link("https://t.me/test_channel")

    def test_owner_authorization_uses_numeric_ids(self):
        self.assertTrue(is_authorized(1, [2], 2))
        self.assertTrue(is_authorized(1, [], 1))
        self.assertFalse(is_authorized(1, [2], 3))
        self.assertFalse(is_authorized(1, [2], None))


class AsyncStateTests(unittest.IsolatedAsyncioTestCase):
    async def test_registry_persists_owner_and_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "data" / "state.json"
            registry = Registry(path)
            await registry.load()
            await registry.set_owner(-10, 2468)
            await registry.set_channel(-10, "@test_channel")
            other = Registry(path)
            await other.load()
            row = await other.group(-10)
            self.assertEqual(row["owners"], [2468])
            self.assertEqual(row["channel"], "@test_channel")

    async def test_first_acceptance_flow_with_fake_client(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                owner_event = FakeEvent("ثبت مالک", reply=FakeReply())
                await app.on_message(owner_event)
                await app.queues["owner"].join()
                self.assertTrue(any("مالک" in reply for reply in owner_event.replies))

                setup_event = FakeEvent("فعال سازی", sender_id=2468, reply=FakeReply())
                await app.on_message(setup_event)
                await app.queues["channel"].join()
                self.assertTrue(any("ثبت شد" in reply for reply in setup_event.replies))

                send_event = FakeEvent("ارسال پیام سلام", sender_id=2468)
                await app.on_message(send_event)
                await app.queues["send"].join()
                self.assertEqual(
                    client.sent,
                    [({"private": "AYyWMHOAvPTuT_KEiwZpMQ"}, "سلام")],
                )
                self.assertTrue(any("ارسال شد" in reply for reply in send_event.replies))
            finally:
                await app.close()

    async def test_non_owner_cannot_configure_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = FoxChanel(FakeClient(), global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                event = FakeEvent("ثبت کانال @test_channel", sender_id=999)
                await app.on_message(event)
                self.assertEqual(event.replies, [])
                self.assertTrue(app.queues["channel"].empty())
            finally:
                await app.close()
