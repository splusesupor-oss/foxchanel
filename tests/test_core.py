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
    parse_delay_seconds,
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
        self.copied_messages = {}
        self.copy_id = 800

    async def get_entity(self, target):
        return SimpleNamespace(title=target)

    async def get_input_entity(self, entity):
        return entity

    async def __call__(self, request):
        if hasattr(request, "filter"):
            return type("Participants", (), {"users": [], "participants": []})()
        return SimpleNamespace(chat=SimpleNamespace(title="کانال آزمایشی"))

    async def get_messages(self, entity, ids):
        return self.saved_messages.get((str(entity), ids)) or self.copied_messages.get((str(entity), ids))

    async def send_file(self, entity, media, **kwargs):
        self.sent_files.append((entity, media, kwargs))
        if entity == "me":
            message = SimpleNamespace(id=501, media=media, photo=object())
            self.saved_messages[("me", 501)] = message
            return message
        return SimpleNamespace(id=502)

    async def send_message(self, entity, text, **kwargs):
        if entity == "me":
            self.copy_id += 1
            copied = SimpleNamespace(
                id=self.copy_id,
                raw_text=getattr(text, "raw_text", str(text)),
                message=getattr(text, "message", str(text)),
                media=getattr(text, "media", None),
                photo=getattr(text, "photo", None),
                entities=getattr(text, "entities", []),
                grouped_id=getattr(text, "grouped_id", None),
            )
            self.copied_messages[("me", self.copy_id)] = copied
            return copied
        self.sent.append((entity, text))

    async def delete_messages(self, entity, ids):
        for message_id in ids:
            self.saved_messages.pop((str(entity), message_id), None)
            self.copied_messages.pop((str(entity), message_id), None)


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

    def test_delay_parser(self):
        self.assertEqual(parse_delay_seconds("الان"), 0)
        self.assertEqual(parse_delay_seconds("۱ ساعت و ۲۰ ثانیه"), 3620)
        self.assertEqual(parse_delay_seconds("1:20"), 80)
        self.assertEqual(parse_delay_seconds("1:00:20"), 3620)
        self.assertIsNone(parse_delay_seconds("1:90"))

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
            await registry.put_scheduled_post(
                "post-1",
                {"status": "scheduled", "send_at": 123.0, "refs": [{"chat_id": "me", "message_id": 78}]},
            )
            other = Registry(path)
            await other.load()
            row = await other.group(-10)
            self.assertEqual(row["owners"], [2468])
            self.assertEqual(row["channel"], "@test_channel")
            self.assertEqual(
                await other.command_photo("فعال سازی"),
                {"chat_id": "me", "message_id": 77},
            )
            self.assertEqual((await other.scheduled_posts())["post-1"]["status"], "scheduled")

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

    async def test_help_uses_bold_intro_and_bold_blockquote_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = FoxChanel(FakeClient(), global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            event = FakeEvent("راهنما")
            await app._send_help(event)
            lines = event.replies[0].splitlines()
            self.assertEqual(
                lines,
                ["🛰برای گذاشتن پست خودکار در کانال بنویسید", "پست خودکار"],
            )
            entities = event.reply_entities[0]
            self.assertEqual(len(entities), 3)
            self.assertEqual(type(entities[0]).__name__, "MessageEntityBold")
            self.assertEqual(type(entities[1]).__name__, "MessageEntityBlockquote")
            self.assertEqual(type(entities[2]).__name__, "MessageEntityBold")

    async def test_autopost_preview_confirm_and_immediate_publish(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@test_channel")
                start = FakeEvent("پست خودکار")
                await app.on_message(start)
                await app.queues["post"].join()
                self.assertEqual(
                    start.replies[0],
                    "پست خودکار 🎯\nلطفا متن ؛ فیلم ؛ گیف و .. رو همراه کپشن یا بدون کپشن ارسال کنید تا در کانال منتشر کنم",
                )
                self.assertEqual(len(start.reply_entities[0]), 2)

                content_msg = SimpleNamespace(
                    id=100, raw_text="متن نمونه با قالب", message="متن نمونه با قالب",
                    media=None, photo=None, entities=["bold"], grouped_id=None,
                )
                content = FakeEvent("متن نمونه با قالب", message=content_msg)
                client.copied_messages[(str(content.chat_id), content_msg.id)] = content_msg
                await app.on_message(content)
                await app.queues["post"].join()

                finalize_task = app.content_finalize_tasks[(-10001, 37858988)]
                await asyncio.wait_for(finalize_task, timeout=3)
                expected_time_prompt = (
                    "در چه ساعت / دقیقه / ثانیه به کانال ارسال شود ؟ مثال دستوری\n"
                    "۱ ساعت\n۱ دقیقه\n۳ ثانیه\n\nاگر میخواهید همین حالا ارسال شود بنویسید «الان»"
                )
                self.assertEqual(app.post_flows[(-10001, 37858988)]["stage"], "time")
                self.assertTrue(any(text == expected_time_prompt for _, text in client.sent))

                now = FakeEvent("الان")
                await app.on_message(now)
                await app.queues["post"].join()
                self.assertEqual(app.post_flows[(-10001, 37858988)]["stage"], "confirm")
                self.assertEqual(
                    now.replies[0],
                    "پیش نمایش بالا برای 📋\n《 کانال «test_channel» است.\n"
                    "《 زمان ارسال: همین حالا\nبرای نهایی کردن و زمان بندی بنویسید\n"
                    "«تایید»؛ برای لغو «لغو» را بفرستید.",
                )
                self.assertEqual(len(now.reply_entities[0]), 2)

                confirm = FakeEvent("تایید")
                await app.on_message(confirm)
                await app.queues["post"].join()
                tasks = list(app.schedule_tasks.values())
                if tasks:
                    await asyncio.gather(*tasks)
                await asyncio.wait_for(app.publish_queue.join(), timeout=2)
                self.assertFalse(await app.registry.scheduled_posts())
                self.assertTrue(any(
                    getattr(peer, "title", None) == "test_channel"
                    and getattr(payload, "message", None) == "متن نمونه با قالب"
                    and getattr(payload, "entities", None) == ["bold"]
                    for peer, payload in client.sent
                ))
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
