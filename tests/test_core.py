import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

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
    def __init__(self, text, sender_id=37858988, chat_id=-10001, reply=None, message=None):
        self.raw_text = text
        self.message = message or SimpleNamespace(id=3, media=None)
        self.id = getattr(self.message, "id", None)
        self.sender_id = sender_id
        self.chat_id = chat_id
        self.is_private = False
        self.reply_target = reply
        self.replies = []
        self.reply_entities = []

    async def reply(self, text, **kwargs):
        self.replies.append(text)
        self.reply_entities.append(kwargs.get("formatting_entities", []))

    async def get_chat(self):
        return type("Chat", (), {"title": "گروه آزمایشی"})()

    async def get_reply_message(self):
        return self.reply_target


class FakeClient:
    def __init__(self):
        self.sent = []
        self.sent_files = []
        self.saved_messages = {}

    async def get_entity(self, target):
        return SimpleNamespace(title=target)

    async def get_input_entity(self, entity):
        return entity

    async def __call__(self, request):
        if hasattr(request, "filter"):
            return type("Participants", (), {"users": [], "participants": []})()
        return SimpleNamespace(chat=SimpleNamespace(title="کانال آزمایشی"))

    async def get_messages(self, entity, ids):
        return self.saved_messages.get((str(entity), ids))

    async def send_file(self, entity, media, **kwargs):
        self.sent_files.append((entity, media, kwargs))
        if entity == "me":
            message = SimpleNamespace(id=501, media=media, photo=object())
            self.saved_messages[("me", 501)] = message
            return message
        return SimpleNamespace(id=502)

    async def send_message(self, entity, text):
        self.sent.append((entity, text))


class CoreTests(unittest.TestCase):
    def test_command_parser(self):
        self.assertEqual(parse_command("ثبت مالک"), ("owner", ""))
        self.assertEqual(parse_command("فعال سازی"), ("activate", ""))
        self.assertEqual(parse_command("فعال‌سازی"), ("activate", ""))
        self.assertEqual(parse_command("تنظیم عکس فعال سازی"), ("photo_setup", "فعال سازی"))
        self.assertEqual(parse_command("لغو عکس ثبت مالک"), ("photo_reset", "ثبت مالک"))
        self.assertEqual(parse_command("لغو تنظیم عکس"), ("photo_cancel", ""))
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
            await registry.set_command_photo("فعال سازی", {"chat_id": "me", "message_id": 77})
            other = Registry(path)
            await other.load()
            row = await other.group(-10)
            self.assertEqual(row["owners"], [2468])
            self.assertEqual(row["channel"], "@test_channel")
            self.assertEqual(
                await other.command_photo("فعال سازی"),
                {"chat_id": "me", "message_id": 77},
            )

    async def test_first_acceptance_flow_with_fake_client(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                owner_event = FakeEvent("ثبت مالک", reply=FakeReply())
                await app.on_message(owner_event)
                await app.queues["owner"].join()
                self.assertEqual(
                    owner_event.replies[0],
                    "◓ مالک ثبت شد: شناسایی نشد\n◓ نام کانال: ثبت نشده\n◓ نام گروه: گروه آزمایشی",
                )

                setup_event = FakeEvent("فعال سازی", sender_id=2468, reply=FakeReply())
                await app.on_message(setup_event)
                await app.queues["channel"].join()
                self.assertEqual(
                    setup_event.replies[0],
                    "روباه در چنل فعال سازی شد\nمالک کانال\n🧔: شناسایی نشد\n"
                    "ادمین های کانال\nندارد\nبرای دریافت دستورات بنویسید راهنما\n"
                    "به درستی راهنما رو بخوانید\nکانال راهنما: ثبت نشده",
                )
                self.assertEqual(len(setup_event.reply_entities[0]), 2)
                self.assertNotIn("\n\n", setup_event.replies[0])

                send_event = FakeEvent("ارسال پیام سلام", sender_id=2468)
                await app.on_message(send_event)
                await app.queues["send"].join()
                self.assertEqual(
                    client.sent,
                    [(SimpleNamespace(title="کانال آزمایشی"), "سلام")],
                )
                self.assertTrue(any("ارسال شد" in reply for reply in send_event.replies))
            finally:
                await app.close()

    async def test_global_owner_can_configure_and_use_activation_photo(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                setup = FakeEvent("تنظیم عکس فعال سازی")
                await app.on_message(setup)
                await app.queues["photo"].join()
                self.assertTrue(setup.replies[0].startswith("🖼 عکسِ دستور"))

                photo = SimpleNamespace(id=44, media=SimpleNamespace(), photo=object())
                photo_event = FakeEvent("کپشن باید نادیده گرفته شود", message=photo)
                await app.on_message(photo_event)
                await app.queues["photo"].join()
                self.assertIn("عکس دستور «فعال سازی» تنظیم شد", photo_event.replies[0])
                self.assertEqual(
                    await app.registry.command_photo("فعال سازی"),
                    {"chat_id": "me", "message_id": 501},
                )

                response = FakeEvent("فعال سازی")
                await app._reply_with_command_photo(response, "فعال سازی", "قالب کپشن")
                self.assertEqual(client.sent_files[-1][0], response.chat_id)
                self.assertEqual(client.sent_files[-1][2]["caption"], "قالب کپشن")
                self.assertFalse(response.replies)
            finally:
                await app.close()

    async def test_channel_owner_and_admins_are_mapped_from_participant_roles(self):
        class ParticipantCreator:
            user_id = 101

        class ParticipantAdmin:
            user_id = 202

        class AdminClient:
            async def get_input_entity(self, entity):
                return entity

            async def __call__(self, request):
                return SimpleNamespace(
                    users=[
                        SimpleNamespace(id=101, username="channelboss", first_name=""),
                        SimpleNamespace(id=202, username="mod_one", first_name=""),
                    ],
                    participants=[ParticipantCreator(), ParticipantAdmin()],
                )

        with tempfile.TemporaryDirectory() as tmp:
            app = FoxChanel(AdminClient(), global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            owner, admins = await app._channel_admin_info(object())
            self.assertEqual(owner, "@channelboss")
            self.assertEqual(admins, ["@mod_one"])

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
