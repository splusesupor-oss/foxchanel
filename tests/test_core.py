import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from foxchanel.app import FoxChanel
from foxchanel.core import (
    Registry,
    append_formatted_text,
    channel_link_from_text,
    is_authorized,
    message_link_from_text,
    normalize_channel_link,
    parse_command,
    parse_delay_seconds,
    parse_message_link,
    replace_formatted_fragment,
    utf16_length,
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
        self.sent_calls = []
        self.sent_files = []
        self.saved_messages = {}
        self.copied_messages = {}
        self.peer_ids = {}
        self.copy_id = 800
        self.deleted = []
        self.edits = []

    async def get_entity(self, target):
        return SimpleNamespace(title=target)

    async def get_peer_id(self, peer, add_mark=True):
        if isinstance(peer, int):
            return peer
        if hasattr(peer, "channel_id"):
            marked = -(1_000_000_000_000 + int(peer.channel_id))
            return marked if add_mark else int(peer.channel_id)
        title = str(getattr(peer, "title", peer)).lstrip("@")
        if title not in self.peer_ids:
            self.peer_ids[title] = -(1_000_000_000_000 + len(self.peer_ids) + 1)
        marked = self.peer_ids[title]
        return marked if add_mark else -marked - 1_000_000_000_000

    async def get_input_entity(self, entity):
        return entity

    async def __call__(self, request):
        if hasattr(request, "filter"):
            return type("Participants", (), {"users": [], "participants": []})()
        return SimpleNamespace(chat=SimpleNamespace(title="کانال آزمایشی"))

    async def get_messages(self, entity, ids):
        def lookup(message_id):
            return self.saved_messages.get((str(entity), message_id)) or self.copied_messages.get((str(entity), message_id))

        if isinstance(ids, (list, tuple)):
            return [message for message_id in ids if (message := lookup(message_id)) is not None]
        return lookup(ids)

    async def send_file(self, entity, media, **kwargs):
        self.sent_files.append((entity, media, kwargs))
        if entity == "me":
            message = SimpleNamespace(id=501, media=media, photo=object())
            self.saved_messages[("me", 501)] = message
            return message
        message = SimpleNamespace(id=502)
        return message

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
        self.sent_calls.append((entity, text, kwargs))
        self.copy_id += 1
        return SimpleNamespace(id=self.copy_id)

    async def edit_message(self, entity, message_id, text, **kwargs):
        self.edits.append((entity, message_id, text, kwargs))
        return SimpleNamespace(id=message_id, raw_text=text, message=text)

    async def delete_messages(self, entity, ids):
        self.deleted.append((entity, list(ids)))
        for message_id in ids:
            self.saved_messages.pop((str(entity), message_id), None)
            self.copied_messages.pop((str(entity), message_id), None)


class CoreTests(unittest.TestCase):
    def test_command_parser(self):
        self.assertEqual(parse_command("ثبت مالک"), ("owner", ""))
        self.assertEqual(parse_command("فعال سازی"), ("activate", ""))
        self.assertEqual(parse_command("پست موقت"), ("post_temp_start", ""))
        self.assertEqual(parse_command("ویرایش پیام"), ("edit_start", ""))
        self.assertEqual(parse_command("پاک پیام"), ("delete_start", ""))
        self.assertEqual(parse_command("فعال‌سازی"), ("activate", ""))
        self.assertEqual(parse_command("تنظیم عکس فعال سازی"), ("photo_setup", "فعال سازی"))
        self.assertEqual(parse_command("لغو عکس ثبت مالک"), ("photo_reset", "ثبت مالک"))
        self.assertEqual(parse_command("لغو تنظیم عکس"), ("photo_cancel", ""))
        self.assertEqual(parse_command("ثبت کانال @my_channel"), ("channel", "@my_channel"))
        self.assertEqual(parse_command("ارسال پیام سلام"), ("send", "سلام"))
        self.assertEqual(
            parse_command("ارسال پیام  سلام\nخط دوم"),
            ("send", "سلام\nخط دوم"),
        )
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

    def test_message_link_parser_accepts_soroush_message_url_shapes(self):
        self.assertEqual(parse_message_link("https://splus.ir/test_channel/123"), ("test_channel", 123))
        self.assertEqual(parse_message_link("https://splus.ir/c/12345/678"), ("12345", 678))
        self.assertEqual(
            parse_message_link("https://splus.ir/test_channel?message_id=99"),
            ("test_channel", 99),
        )
        self.assertEqual(
            parse_message_link("https://splus.ir/joingroup/AbC_12/77"),
            ("https://splus.ir/joingroup/AbC_12", 77),
        )
        self.assertEqual(
            message_link_from_text("پیام: https://splus.ir/test_channel/123."),
            ("test_channel", 123),
        )
        with self.assertRaises(ValueError):
            parse_message_link("https://t.me/test_channel/123")
        with self.assertRaises(ValueError):
            parse_message_link("https://splus.ir/test_channel")

    def test_formatted_append_and_partial_replacement_use_utf16_offsets(self):
        from splusthon.tl.types import MessageEntityBold, MessageEntityItalic

        original = "😀 old tail"
        original_entities = [MessageEntityItalic(offset=3, length=3)]
        added_entities = [MessageEntityBold(offset=0, length=3)]
        appended, entities = append_formatted_text(
            original, original_entities, "new", added_entities
        )
        self.assertEqual(appended, "😀 old tail\n\nnew")
        self.assertEqual([(e.offset, e.length) for e in entities], [(3, 3), (13, 3)])
        normalized, normalized_entities = append_formatted_text(
            "old\n", [MessageEntityItalic(offset=0, length=4)],
            "\nnew", [MessageEntityBold(offset=1, length=3)],
        )
        self.assertEqual(normalized, "old\n\nnew")
        self.assertEqual([(e.offset, e.length) for e in normalized_entities], [(0, 3), (5, 3)])

        replaced, entities = replace_formatted_fragment(
            original,
            [MessageEntityBold(offset=0, length=utf16_length("😀 old")),
             MessageEntityItalic(offset=utf16_length("😀 old "), length=utf16_length("tail"))],
            "old",
            "new",
            added_entities,
        )
        self.assertEqual(replaced, "😀 new tail")
        self.assertEqual(
            [(type(e).__name__, e.offset, e.length) for e in entities],
            [("MessageEntityBold", 0, 3), ("MessageEntityItalic", 7, 4),
             ("MessageEntityBold", 3, 3)],
        )
        with self.assertRaises(ValueError):
            replace_formatted_fragment("echo echo", [], "echo", "x", [])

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
                    "به درستی راهنما رو بخوانید\nکانال راهنما: @plunai",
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
                self.assertEqual(client.sent_calls[-1][2]["formatting_entities"], [])
                self.assertTrue(any("ارسال شد" in reply for reply in send_event.replies))
            finally:
                await app.close()

    async def test_send_message_preserves_bold_and_blockquote_entities(self):
        from splusthon.tl.types import MessageEntityBlockquote, MessageEntityBold

        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@test_channel")
                prefix = "ارسال پیام "
                body = "😀 سلام\nخط دوم"
                incoming_entities = [
                    MessageEntityBlockquote(
                        offset=utf16_length(prefix), length=utf16_length(body)
                    ),
                    MessageEntityBold(
                        offset=utf16_length(prefix + "😀 "), length=utf16_length("سلام")
                    ),
                ]
                message = SimpleNamespace(id=9, media=None, entities=incoming_entities)
                event = FakeEvent(prefix + body, message=message)
                await app.on_message(event)
                await app.queues["send"].join()

                _, sent_text, kwargs = client.sent_calls[-1]
                self.assertEqual(sent_text, body)
                self.assertEqual(
                    [
                        (type(entity).__name__, entity.offset, entity.length)
                        for entity in kwargs["formatting_entities"]
                    ],
                    [
                        ("MessageEntityBlockquote", 0, utf16_length(body)),
                        (
                            "MessageEntityBold",
                            utf16_length("😀 "),
                            utf16_length("سلام"),
                        ),
                    ],
                )
            finally:
                await app.close()

    async def test_delete_one_message_by_link_uses_only_registered_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("delete_channel")
            client.saved_messages[(str(target_entity), 601)] = SimpleNamespace(id=601)
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@delete_channel")

                async def send(event):
                    await app.on_message(event)
                    await app.queues["delete"].join()

                start = FakeEvent("پاک پیام")
                await send(start)
                self.assertEqual(
                    start.replies[0],
                    "پاک پیام های کانال\nمیخواهید یک پیام رو پاک کنید یا دست جمعی چند پیام رو؟\n"
                    "1- یک پیام\n2- دست جمعی",
                )
                self.assertEqual(
                    [type(entity).__name__ for entity in start.reply_entities[0]],
                    ["MessageEntityBlockquote", "MessageEntityBold", "MessageEntityBold"],
                )

                choose = FakeEvent("1")
                await send(choose)
                self.assertIn("لینک همان پیامی که میخواهید پاک بشه", choose.replies[0])

                link = FakeEvent("https://splus.ir/delete_channel/601")
                await send(link)
                self.assertEqual(client.deleted[-1], (target_entity, [601]))
                self.assertEqual(link.replies[-1], "✅ پیام از کانال پاک شد.")
                self.assertFalse(app.delete_flows)
            finally:
                await app.close()

    async def test_bulk_delete_collects_multiple_links_and_forwards_automatically_without_confirm(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("batch_channel")
            for message_id in (701, 702, 703, 704):
                client.saved_messages[(str(target_entity), message_id)] = SimpleNamespace(id=message_id)
            app = FoxChanel(
                client,
                global_owner_id=37858988,
                state_path=Path(tmp) / "state.json",
                bulk_delete_idle_seconds=0.08,
            )
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@batch_channel")

                async def send(event):
                    await app.on_message(event)
                    await app.queues["delete"].join()

                # 1. Links sent in bulk mode delete automatically without typing «حذف» or «لغو».
                await send(FakeEvent("پاک پیام"))
                choose_bulk = FakeEvent("۲")
                await send(choose_bulk)
                self.assertNotIn("حذف", choose_bulk.replies[0])
                self.assertNotIn("لغو", choose_bulk.replies[0])

                links = FakeEvent(
                    "https://splus.ir/batch_channel/701\nhttps://splus.ir/batch_channel/702"
                )
                await send(links)
                finalize_task = app.delete_finalize_tasks[(-10001, 37858988)]
                await asyncio.wait_for(finalize_task, timeout=2)
                await app.queues["delete"].join()
                self.assertEqual(client.deleted[-1], (target_entity, [701, 702]))
                self.assertEqual(links.replies, ["✅ 2 پیام از کانال پاک شد."])
                self.assertFalse(app.delete_flows)

                # 2. Multi-selected forwarded messages arrive in a burst and delete in one batch without spam.
                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("2"))
                fwd_events = []
                for idx, post_id in enumerate((703, 704), start=55):
                    forwarded_message = SimpleNamespace(
                        id=idx,
                        raw_text="پیام فورواردشده",
                        media=None,
                        entities=[],
                        fwd_from=SimpleNamespace(
                            from_id=SimpleNamespace(title="batch_channel"),
                            channel_post=post_id,
                            saved_from_peer=None,
                            saved_from_msg_id=None,
                        ),
                    )
                    fwd_event = FakeEvent("پیام فورواردشده", message=forwarded_message)
                    fwd_events.append(fwd_event)
                    await app.on_message(fwd_event)
                await app.queues["delete"].join()
                finalize_task = app.delete_finalize_tasks[(-10001, 37858988)]
                await asyncio.wait_for(finalize_task, timeout=2)
                await app.queues["delete"].join()
                self.assertEqual(client.deleted[-1], (target_entity, [703, 704]))
                self.assertEqual(fwd_events[0].replies, [])
                self.assertEqual(fwd_events[1].replies, ["✅ 2 پیام از کانال پاک شد."])
                self.assertFalse(app.delete_flows)

                # 3. Missing message aborts safely AND closes flow so user doesn't have to type «لغو».
                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("2"))
                missing_link = FakeEvent("https://splus.ir/batch_channel/705")
                await send(missing_link)
                finalize_task = app.delete_finalize_tasks[(-10001, 37858988)]
                await asyncio.wait_for(finalize_task, timeout=2)
                await app.queues["delete"].join()
                self.assertEqual(len(client.deleted), 2)
                self.assertIn("هیچ‌کدام پاک نشدند", missing_link.replies[-1])
                self.assertFalse(app.delete_flows)

                # 4. Starting another command while an idle delete flow is open auto-closes it without «لغو».
                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("2"))
                self.assertIn((-10001, 37858988), app.delete_flows)
                restart = FakeEvent("پاک پیام")
                await send(restart)
                self.assertIn("پاک پیام های کانال", restart.replies[0])
            finally:
                await app.close()

    async def test_bulk_delete_handles_large_forward_burst_and_overflow_without_spam(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("burst_channel")
            for message_id in range(1, 110):
                client.saved_messages[(str(target_entity), message_id)] = SimpleNamespace(id=message_id)
            app = FoxChanel(
                client,
                global_owner_id=37858988,
                state_path=Path(tmp) / "state.json",
                bulk_delete_idle_seconds=0.08,
            )
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@burst_channel")

                async def send(event):
                    await app.on_message(event)
                    await app.queues["delete"].join()

                # 45 messages forwarded simultaneously (> old queue size 32) all delete in one batch.
                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("2"))
                batch_events = []
                for post_id in range(1, 46):
                    msg = SimpleNamespace(
                        id=1000 + post_id,
                        raw_text="پست",
                        media=None,
                        entities=[],
                        fwd_from=SimpleNamespace(
                            from_id=SimpleNamespace(title="burst_channel"),
                            channel_post=post_id,
                            saved_from_peer=None,
                            saved_from_msg_id=None,
                        ),
                    )
                    ev = FakeEvent("پست", message=msg)
                    batch_events.append(ev)
                    await app.on_message(ev)
                await app.queues["delete"].join()
                finalize_task = app.delete_finalize_tasks[(-10001, 37858988)]
                await asyncio.wait_for(finalize_task, timeout=2)
                await app.queues["delete"].join()
                self.assertEqual(client.deleted[-1], (target_entity, list(range(1, 46))))
                all_replies = [reply for ev in batch_events for reply in ev.replies]
                self.assertEqual(all_replies, ["✅ 45 پیام از کانال پاک شد."])

                # >100 forwarded messages abort cleanly with a single error and zero partial deletes.
                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("2"))
                overflow_events = []
                for post_id in range(1, 106):
                    msg = SimpleNamespace(
                        id=2000 + post_id,
                        raw_text="پست",
                        media=None,
                        entities=[],
                        fwd_from=SimpleNamespace(
                            from_id=SimpleNamespace(title="burst_channel"),
                            channel_post=post_id,
                            saved_from_peer=None,
                            saved_from_msg_id=None,
                        ),
                    )
                    ev = FakeEvent("پست", message=msg)
                    overflow_events.append(ev)
                    await app.on_message(ev)
                await app.queues["delete"].join()
                self.assertEqual(len(client.deleted), 1)
                overflow_replies = [reply for ev in overflow_events for reply in ev.replies]
                self.assertEqual(len(overflow_replies), 1)
                self.assertIn("هیچ پیامی پاک نشد", overflow_replies[0])
                self.assertFalse(app.delete_flows)
            finally:
                await app.close()

    async def test_delete_forwarded_channel_message_and_reject_other_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("forward_channel")
            client.saved_messages[(str(target_entity), 804)] = SimpleNamespace(id=804)
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@forward_channel")

                async def send(event):
                    await app.on_message(event)
                    await app.queues["delete"].join()

                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("1"))
                forwarded_message = SimpleNamespace(
                    id=44,
                    raw_text="متن پست",
                    media=None,
                    entities=[],
                    fwd_from=SimpleNamespace(
                        from_id=SimpleNamespace(title="forward_channel"),
                        channel_post=804,
                        saved_from_peer=None,
                        saved_from_msg_id=None,
                    ),
                )
                forwarded = FakeEvent("متن پست", message=forwarded_message)
                await send(forwarded)
                self.assertEqual(client.deleted[-1], (target_entity, [804]))

                await send(FakeEvent("پاک پیام"))
                await send(FakeEvent("1"))
                wrong_forward = SimpleNamespace(
                    id=45,
                    raw_text="پست دیگر",
                    media=None,
                    entities=[],
                    fwd_from=SimpleNamespace(
                        from_id=SimpleNamespace(title="unregistered_channel"),
                        channel_post=805,
                        saved_from_peer=None,
                        saved_from_msg_id=None,
                    ),
                )
                rejected = FakeEvent("پست دیگر", message=wrong_forward)
                await send(rejected)
                self.assertEqual(len(client.deleted), 1)
                self.assertIn("متعلق به کانال ثبت‌شده", rejected.replies[-1])
                self.assertIn((-10001, 37858988), app.delete_flows)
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

    async def test_help_includes_formatted_channel_commands_and_one_send_quote(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = FoxChanel(FakeClient(), global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            event = FakeEvent("راهنما")
            await app._send_help(event)
            lines = event.replies[0].splitlines()
            self.assertEqual(
                lines,
                [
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
                ],
            )
            self.assertNotIn("\n\n", event.replies[0])
            entities = event.reply_entities[0]
            names = [type(entity).__name__ for entity in entities]
            self.assertEqual(names.count("MessageEntityBold"), 11)
            self.assertEqual(names.count("MessageEntityBlockquote"), 5)

            send_quote_offset = utf16_length("\n".join(lines[:7]) + "\n")
            send_quote_length = utf16_length("\n".join(lines[7:9]))
            self.assertTrue(
                any(
                    name == "MessageEntityBlockquote"
                    and entity.offset == send_quote_offset
                    and entity.length == send_quote_length
                    for name, entity in zip(names, entities)
                )
            )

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

    async def test_temporary_post_publishes_and_restart_schedules_channel_deletion(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            state_path = Path(tmp) / "state.json"
            app = FoxChanel(client, global_owner_id=37858988, state_path=state_path)
            await app.registry.load()
            await app.registry.set_channel(-10001, "@test_channel")
            start_event = FakeEvent("پست موقت")
            await app._handle_post_action(start_event, -10001, 37858988, "post_temp_start", "")
            self.assertEqual(app.post_flows[(-10001, 37858988)]["mode"], "temporary")
            self.assertEqual(start_event.replies[0].splitlines()[0], "پست موقت")
            time_prompt, _ = app._post_time_prompt("temporary")
            self.assertIn("در چه زمانی پس از ارسال پاک شود؟", time_prompt)
            source = SimpleNamespace(
                id=111, raw_text="محتوای موقت", message="محتوای موقت", media=None,
                photo=None, entities=[], grouped_id=None,
            )
            client.copied_messages[("-10001", 111)] = source
            post = {
                "group_id": -10001,
                "sender_id": 37858988,
                "channel_link": "@test_channel",
                "refs": [{"chat_id": -10001, "message_id": 111, "album_id": None}],
                "send_at": 0,
                "status": "scheduled",
                "temporary": True,
                "retention_seconds": 60,
            }
            await app.registry.put_scheduled_post("temporary-1", post)
            await app.start()
            try:
                await app.publish_queue.put("temporary-1")
                await asyncio.wait_for(app.publish_queue.join(), timeout=2)
                saved = (await app.registry.scheduled_posts())["temporary-1"]
                self.assertEqual(saved["status"], "delete_scheduled")
                self.assertEqual(len(saved["published_message_ids"]), 1)
                self.assertGreaterEqual(saved["delete_at"], saved["sent_at"] + 59)
                self.assertEqual(client.deleted, [])
            finally:
                await app.close()

            # A fresh process restores due deletions into the delete worker, never the publisher.
            await app.registry.update_scheduled_post("temporary-1", delete_at=0)
            restarted = FoxChanel(client, global_owner_id=37858988, state_path=state_path)
            await restarted.start()
            try:
                tasks = list(restarted.schedule_tasks.values())
                if tasks:
                    await asyncio.gather(*tasks)
                await asyncio.wait_for(restarted.delete_queue.join(), timeout=2)
                self.assertEqual(len(client.deleted), 1)
                self.assertEqual(client.deleted[0][1], saved["published_message_ids"])
                self.assertFalse(await restarted.registry.scheduled_posts())
                self.assertIs(client.copied_messages[("-10001", 111)], source)
            finally:
                await restarted.close()

    async def test_temporary_post_user_flow_asks_retention_and_confirms(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                await app.registry.set_channel(-10001, "@test_channel")
                start = FakeEvent("پست موقت")
                await app.on_message(start)
                await app.queues["post"].join()
                self.assertEqual(start.replies[0].splitlines()[0], "پست موقت")

                content_msg = SimpleNamespace(
                    id=222, raw_text="محتوای موقت", message="محتوای موقت", media=None,
                    photo=None, entities=[], grouped_id=None,
                )
                client.copied_messages[("-10001", 222)] = content_msg
                content = FakeEvent("محتوای موقت", message=content_msg)
                await app.on_message(content)
                await app.queues["post"].join()
                await asyncio.wait_for(app.content_finalize_tasks[(-10001, 37858988)], timeout=3)
                self.assertIn(
                    "در چه زمانی پس از ارسال پاک شود؟",
                    next(text for _, text in client.sent if "در چه زمانی پس از ارسال" in text),
                )

                duration = FakeEvent("۱ دقیقه")
                await app.on_message(duration)
                await app.queues["post"].join()
                self.assertIn("پس از ارسال، پست ۱ دقیقه در کانال می‌ماند.", duration.replies[0])

                confirm = FakeEvent("تایید")
                await app.on_message(confirm)
                await app.queues["post"].join()
                self.assertIn("پس از ۱ دقیقه پاک می‌شود", confirm.replies[0])
                tasks = list(app.schedule_tasks.values())
                if tasks:
                    await asyncio.gather(*tasks)
                await asyncio.wait_for(app.publish_queue.join(), timeout=2)
                persisted = await app.registry.scheduled_posts()
                self.assertEqual(len(persisted), 1)
                self.assertEqual(next(iter(persisted.values()))["status"], "delete_scheduled")
            finally:
                await app.close()

    async def test_edit_workflow_matches_screenshot_and_replaces_full_text_with_entities(self):
        from splusthon.tl.types import MessageEntityBlockquote, MessageEntityBold

        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("sample_channel")
            target = SimpleNamespace(
                id=42, raw_text="متن قدیمی", message="متن قدیمی", media=None,
                photo=None, document=None, entities=[],
            )
            client.saved_messages[(str(target_entity), 42)] = target
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                async def send(event):
                    await app.on_message(event)
                    await app.queues["edit"].join()

                start = FakeEvent("ویرایش پیام")
                await send(start)
                self.assertEqual(
                    start.replies[0],
                    "ویرایشگر متن\n"
                    "لطفاً لینک پیامی که میخواهید ویرایش بشه رو ارسال کنید داخل کانال روی پیام کلیک کن و لینک پیام رو انتخاب و اینجا ارسال کنید",
                )
                self.assertTrue(any(isinstance(e, MessageEntityBlockquote) for e in start.reply_entities[0]))
                self.assertTrue(any(isinstance(e, MessageEntityBold) for e in start.reply_entities[0]))

                link = FakeEvent("https://splus.ir/sample_channel/42")
                await send(link)
                self.assertEqual(
                    link.replies[0],
                    "میخواهید خود متن قسمتی ویرایش یا حذف بشه یا متن جدید به متن فعلی اضافه بشه؟\n\n"
                    "1- ویرایش متن\n2- اضافه کردن متن",
                )
                quote_entities = [
                    e for e in link.reply_entities[0] if isinstance(e, MessageEntityBlockquote)
                ]
                self.assertEqual(len(quote_entities), 2)
                self.assertNotIn("1- ویرایش متن\n\n2- اضافه کردن متن", link.replies[0])

                choose = FakeEvent("۱")
                await send(choose)
                self.assertIn("متن کامل جایگزین شود", choose.replies[0])

                replacement_text = "متن تازه"
                replacement_entity = MessageEntityBold(offset=0, length=utf16_length(replacement_text))
                replacement_message = SimpleNamespace(
                    id=99, raw_text=replacement_text, message=replacement_text, media=None,
                    photo=None, document=None, entities=[replacement_entity],
                )
                replacement = FakeEvent(replacement_text, message=replacement_message)
                await send(replacement)

                self.assertEqual(len(client.edits), 1)
                _, message_id, text, kwargs = client.edits[0]
                self.assertEqual(message_id, 42)
                self.assertEqual(text, replacement_text)
                self.assertEqual(kwargs["formatting_entities"], [replacement_entity])
                self.assertNotIn("file", kwargs)
                self.assertFalse(app.edit_flows)
            finally:
                await app.close()

    async def test_partial_edit_preserves_utf16_formatting_outside_replaced_range(self):
        from splusthon.tl.types import MessageEntityBold, MessageEntityItalic

        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("partial_channel")
            original_text = "😀 old tail"
            original_entities = [
                MessageEntityBold(offset=0, length=utf16_length("😀 old")),
                MessageEntityItalic(offset=utf16_length("😀 old "), length=utf16_length("tail")),
            ]
            target = SimpleNamespace(
                id=43, raw_text=original_text, message=original_text, media=None,
                photo=None, document=None, entities=original_entities,
            )
            client.saved_messages[(str(target_entity), 43)] = target
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                async def send(event):
                    await app.on_message(event)
                    await app.queues["edit"].join()

                await send(FakeEvent("ویرایش پیام"))
                await send(FakeEvent("https://splus.ir/partial_channel/43"))
                await send(FakeEvent("1"))
                await send(FakeEvent("ویرایش بخشی"))
                await send(FakeEvent("old"))
                replacement_text = "new"
                replacement_entity = MessageEntityBold(offset=0, length=3)
                replacement_message = SimpleNamespace(
                    id=100, raw_text=replacement_text, message=replacement_text, media=None,
                    photo=None, document=None, entities=[replacement_entity],
                )
                await send(FakeEvent(replacement_text, message=replacement_message))

                _, message_id, text, kwargs = client.edits[0]
                self.assertEqual(message_id, 43)
                self.assertEqual(text, "😀 new tail")
                self.assertEqual(
                    [(type(e).__name__, e.offset, e.length) for e in kwargs["formatting_entities"]],
                    [("MessageEntityBold", 0, 3), ("MessageEntityItalic", 7, 4),
                     ("MessageEntityBold", 3, 3)],
                )
            finally:
                await app.close()

    async def test_append_text_and_document_to_same_post_with_blank_line_and_entities(self):
        from splusthon.tl.types import MessageEntityBold, MessageEntityItalic

        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            target_entity = await client.get_entity("append_channel")
            original_text = "old"
            original_entity = MessageEntityItalic(offset=0, length=3)
            target = SimpleNamespace(
                id=44, raw_text=original_text, message=original_text, media=None,
                photo=None, document=None, entities=[original_entity],
            )
            client.saved_messages[(str(target_entity), 44)] = target
            app = FoxChanel(client, global_owner_id=37858988, state_path=Path(tmp) / "state.json")
            await app.start()
            try:
                async def send(event):
                    await app.on_message(event)
                    await app.queues["edit"].join()

                await send(FakeEvent("ویرایش پیام"))
                await send(FakeEvent("https://splus.ir/append_channel/44"))
                await send(FakeEvent("2"))
                media = type("MessageMediaDocument", (), {})()
                caption = "new"
                caption_entity = MessageEntityBold(offset=0, length=3)
                media_message = SimpleNamespace(
                    id=101, raw_text=caption, message=caption, media=media,
                    photo=None, document=None, entities=[caption_entity],
                )
                await send(FakeEvent(caption, message=media_message))

                _, message_id, text, kwargs = client.edits[0]
                self.assertEqual(message_id, 44)
                self.assertEqual(text, "old\n\nnew")
                self.assertIs(kwargs["file"], media)
                self.assertEqual(
                    [(type(e).__name__, e.offset, e.length) for e in kwargs["formatting_entities"]],
                    [("MessageEntityItalic", 0, 3), ("MessageEntityBold", 5, 3)],
                )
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
