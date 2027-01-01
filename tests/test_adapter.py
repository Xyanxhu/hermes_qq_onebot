"""Offline checks for the installed QQ OneBot adapter. Run from the repository root."""

import asyncio
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import adapter
import install
import qqonebot as qq
from gateway.platform_registry import PlatformEntry, platform_registry


def make_adapter(**extra):
    config = qq.PlatformConfig(enabled=True, extra={"allowed_qq_ids": "2", **extra})
    with patch.object(platform_registry, "is_registered", return_value=True):
        bot = qq.QQAdapter(config)
    bot._blacklist_file = ""
    bot._resolve_group_name = AsyncMock()
    bot._emoji_like_bg = AsyncMock()
    bot._friend_poke_bg = AsyncMock()
    bot.handle_message = AsyncMock()
    return bot


def group_event(message, *, sender=2, bot=1, mid=5):
    return {
        "post_type": "message",
        "message_type": "group",
        "group_id": 3,
        "user_id": sender,
        "self_id": bot,
        "message_id": mid,
        "message": message,
    }


class Registration(unittest.IsolatedAsyncioTestCase):
    def test_manifests_declare_external_stt_dependency(self):
        root = Path(__file__).resolve().parents[1]
        for manifest in (root / "plugin.yaml", root / "plugins" / "qqonebot" / "plugin.yaml"):
            with self.subTest(manifest=manifest):
                self.assertIn('  - "httpx>=0.27,<1"', manifest.read_text(encoding="utf-8"))

    def test_installer_adds_only_missing_pinyin_to_the_active_interpreter(self):
        with (
            patch.object(
                install,
                "find_spec",
                side_effect=lambda name: object() if name == "websockets" else None,
            ),
            patch.object(install.subprocess, "run") as run,
            patch.object(install, "info"),
            patch.object(install, "ok"),
        ):
            self.assertTrue(install.install_deps())
            run.assert_called_once_with(
                [
                    "uv",
                    "pip",
                    "install",
                    "--python",
                    install.sys.executable,
                    "pypinyin==0.55.0",
                    "httpx>=0.27,<1",
                ],
                check=True,
            )

    def test_installer_places_adapter_beside_plugin_entry_point(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(install, "PLUGINS_DIR", Path(directory)),
            patch.object(install, "ok"),
        ):
            self.assertTrue(install.install_plugin())
            plugin = Path(directory) / "qqonebot"
            self.assertTrue((plugin / "adapter.py").is_file())
            self.assertEqual((plugin / "qqonebot.py").read_bytes(), Path(qq.__file__).read_bytes())

    async def test_package_reload_uses_own_adapter_and_sender_despite_cached_top_level_module(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(install, "PLUGINS_DIR", Path(directory)),
            patch.object(install, "ok"),
            patch.object(platform_registry, "is_registered", return_value=True),
        ):
            self.assertTrue(install.install_plugin())
            for root in (Path(qq.__file__).parent, Path(directory) / "qqonebot"):
                with self.subTest(root=root), patch.dict(sys.modules), patch.object(sys, "path", sys.path[:]):
                    # Hermes replaces the plugin package, but an old top-level qqonebot can stay cached.
                    name = "_reloaded_qqonebot"
                    spec = importlib.util.spec_from_file_location(name, root / "__init__.py")
                    module = importlib.util.module_from_spec(spec)
                    sys.modules[name] = module
                    spec.loader.exec_module(module)
                    ctx = Mock()
                    module.register(ctx)
                    opts = ctx.register_platform.call_args.kwargs
                    bot = opts["adapter_factory"](qq.PlatformConfig(enabled=True, extra={}))
                    self.assertEqual(type(bot).__module__, f"{name}.qqonebot")
                    self.assertIsNot(type(bot), qq.QQAdapter)
                    ws = bot._ws_client
                    ws.send_group_msg = AsyncMock(return_value={"status": "ok", "data": {"message_id": 7}})
                    loaded = sys.modules[type(bot).__module__]
                    with patch.dict(loaded._global_ws_clients, {"1": ws}):
                        result = await opts["standalone_sender_fn"](None, "qq_group_3", "hello")
                    self.assertTrue(result["success"])
                    ws.send_group_msg.assert_awaited_once_with("3", [qq._text_segment("hello")])

    async def test_hermes_target_and_media_registration(self):
        from gateway.outbound import send
        from gateway.outbound.targets import resolve_send_target

        ctx = Mock()
        original_send = send._send_to_platform
        adapter.register(ctx)
        entry = PlatformEntry(**ctx.register_platform.call_args.kwargs)
        self.assertIs(send._send_to_platform, original_send)
        entry.standalone_sender_fn = AsyncMock(return_value={"success": True})
        with (
            patch.object(platform_registry, "get", return_value=entry),
            patch.object(platform_registry, "is_registered", return_value=True),
        ):
            self.assertEqual(resolve_send_target("qqonebot", "qq_group_3_2:3"), ("qq_group_3_2", "3", None))
            self.assertEqual(resolve_send_target("qqonebot", "qq_2"), ("qq_2", None, None))
            files = [("photo.png", False)]
            result = await send._send_to_platform(
                qq.Platform("qqonebot"), None, "qq_2", "", media_files=files
            )
        self.assertTrue(result["success"])
        self.assertEqual(entry.standalone_sender_fn.await_args.kwargs["media_files"], files)

    def test_hermes_without_media_policy_keeps_native_target_parser(self):
        ctx = Mock()
        with patch(
            "gateway.platform_registry.PlatformEntry", type("Entry", (), {"parse_target_ref_fn": None})
        ):
            adapter.register(ctx)
        options = ctx.register_platform.call_args.kwargs
        self.assertNotIn("standalone_send", options)
        self.assertIs(options["standalone_sender_fn"], adapter.qqonebot_standalone_sender)
        parse = options["parse_target_ref_fn"]
        self.assertEqual(parse("qq_group_3:3"), ("qq_group_3", "3"))
        self.assertEqual(parse("qq_2"), ("qq_2", None))
        self.assertIsNone(parse("other"))


class Routing(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = make_adapter(connections=[{"bot_self_id": 1}, {"name": "other", "bot_self_id": "4"}])
        self.first, self.other = self.bot._ws_clients.values()

    async def test_unnamed_connection_is_started(self):
        self.bot._ws_loop = AsyncMock()
        with patch.object(self.bot, "_wire_plugin_handlers", create=True):
            await self.bot.connect()
            await asyncio.sleep(0)
            await self.bot.disconnect()
        calls = self.bot._ws_loop.await_args_list
        self.assertEqual([call.args[1] for call in calls], [self.first, self.other])

    async def test_long_reply_uses_routed_bot_with_and_without_history(self):
        ok = {"status": "ok", "data": {"message_id": 7}}
        self.first.send_group_forward_msg = AsyncMock(return_value=ok)
        self.other.send_group_forward_msg = AsyncMock(return_value=ok)
        text = "x" * (qq.MAX_MESSAGE_LENGTH + 1)
        self.bot._bot_self_id = "4"
        self.assertTrue((await self.bot.send("qq_group_3", text)).success)
        self.assertEqual(self.first.send_group_forward_msg.await_args.args[1][0]["data"]["uin"], 1)
        event = group_event([{"type": "at", "data": {"qq": 4}}, qq._text_segment("hello")], bot=4)
        await self.bot._handle_message_event(event, self.other)
        self.bot._bot_self_id = "1"
        self.assertTrue((await self.bot.send("qq_group_3", text, reply_to="5")).success)
        target, nodes = self.other.send_group_forward_msg.await_args.args
        self.assertEqual(target, "3")
        self.assertEqual(nodes[0]["data"], {"id": 5})
        self.assertEqual(nodes[1]["data"]["uin"], 4)

    async def test_share_dedup_chat_allowlist_and_hot_blacklist(self):
        url = "https://b23.tv/sample"
        self.bot.group_video_links = Mock(return_value=[url])
        publish = self.bot._platform_event_handler = AsyncMock()
        event = group_event([qq._text_segment("private text " + url)], sender=9)
        await self.bot._handle_message_event(event, self.first)
        await self.bot._handle_message_event(event, self.first)
        publish.assert_awaited_once()
        payload = publish.await_args.args[0]["payload"]
        self.assertEqual(payload["message"], url)
        self.assertEqual(payload["connection"], "conn-0")
        await self.bot._handle_message_event({**event, "self_id": 4}, self.other)
        self.assertEqual(publish.await_args.args[0]["payload"]["connection"], "other")
        await self.bot._handle_message_event(group_event("[CQ:at,qq=1] hello", sender=9, mid=6), self.first)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "blacklist"
            self.bot._blacklist_file = str(path)
            path.write_text("9 # blocked")
            await self.bot._handle_message_event({**event, "message_id": 7}, self.first)
            self.assertEqual(publish.await_count, 2)
            path.write_text("")
            await self.bot._handle_message_event({**event, "message_id": 8}, self.first)
        self.assertEqual(publish.await_count, 3)
        self.bot.handle_message.assert_not_awaited()

    async def test_napcat_file_url_uses_receiving_connection_and_filename(self):
        url = "https://example.com/download"
        result = {"status": "ok", "data": {"url": url}}
        self.other.get_group_file_url = AsyncMock(return_value=result)
        self.other.get_private_file_url = AsyncMock(return_value=result)
        segments = [{"type": "file", "data": {"file_id": "abc", "file": "notes.txt"}}]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "notes.txt"
            path.write_text("document")
            self.bot._download_media = AsyncMock(return_value=str(path))
            for group in ("3", ""):
                files, types = await self.bot._parse_media_segments(segments, group, self.other)
                self.bot._download_media.assert_awaited_with(url, "file", filename="notes.txt")
                self.assertIn("document", self.bot._inject_file_content("question", files, types))
        self.other.get_group_file_url.assert_awaited_once_with("3", "abc")
        self.other.get_private_file_url.assert_awaited_once_with("abc")
