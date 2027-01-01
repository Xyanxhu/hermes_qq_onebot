"""Offline group voice wake-up using the actual multi-client message path."""

import asyncio
import base64
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
from ruamel.yaml import YAML

import qqonebot as qq
from test_adapter import group_event, make_adapter

RECORD = [{"type": "record", "data": {"file": "clip.silk"}}]
MP3 = b"ID3\x04\x00\x00\x00\x00\x00\x00" + b"\xff\xfb\x90\x64" + bytes(413)
EXTERNAL = {
    "enabled": True,
    "provider": "openai_compatible",
    "base_url": "https://speech.example.test/v1/",
    "model": "test-transcriber",
    "api_key_env": "TEST_QQ_VOICE_KEY",
    "timeout": 2,
}


def response(text):
    return {"status": "ok", "retcode": 0, "data": {"text": text}}


def recording(audio=MP3):
    return {
        "status": "ok",
        "retcode": 0,
        "data": {
            "file": "/not/a/local/recording.mp3",
            "url": "https://ignored.example.test/clip",
            "base64": base64.b64encode(audio).decode(),
        },
    }


def voice_bot(**extra):
    options = dict(
        connections=[{"bot_self_id": 1}, {"bot_self_id": 4, "name": "second"}],
        voice_wake_enabled=True,
        mention_patterns=["爱弥斯"],
        voice_wake_aliases="艾米斯、艾弥斯; 爱米斯，艾蜜斯|爱弥丝\n艾米丝,艾米斯",
    )
    bot = make_adapter(**{**options, **extra})
    bot._publish_group_share = AsyncMock()
    bot._download_media = AsyncMock()
    for client in bot._ws_clients.values():
        client.call = AsyncMock(return_value=response("艾米斯，天气怎么样？"))
    return bot, *bot._ws_clients.values()


class VoiceWake(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {"QQ_ONEBOT_ALLOWED_USERS": "", "QQ_MENTION_PATTERNS": ""}))

    async def test_readme_example_loads_as_native_only_with_existing_user_allowlist(self):
        readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
        example = readme.split("## 群语音唤醒", 1)[1].split("```yaml", 1)[1].split("```", 1)[0]
        extra = YAML(typ="safe").load(example)
        os.environ["QQ_ONEBOT_ALLOWED_USERS"] = "2"
        os.environ["QQ_MENTION_PATTERNS"] = "爱弥斯"
        config = qq.PlatformConfig.from_dict({"enabled": True, "extra": extra})
        bot = make_adapter(allowed_qq_ids="", **config.extra)
        self.assertIsNone(bot._external_stt)
        self.assertEqual(bot._voice_aliases, ("爱弥斯", "爱丽丝"))
        self.assertEqual(bot._voice_timeout, 10)
        self.assertTrue(bot._voice_matches("爱弥斯"))
        self.assertTrue(bot._voice_matches("艾，米 斯"))
        self.assertTrue(bot._voice_matches("艾莉丝"))
        self.assertFalse(bot._voice_matches("艾丽诗"))
        self.assertFalse(bot._text_matches_keywords("艾米斯"))
        client = bot._ws_client
        client.call = AsyncMock(return_value=response("艾蜜斯，听得到吗？"))
        await bot._handle_message_event(group_event(RECORD), client)
        client.call.assert_awaited_once_with("fetch_ptt_text", {"message_id": "5"})
        bot.handle_message.assert_awaited_once()

    def test_toneless_names_match_both_pronunciations_only_at_phrase_starts(self):
        bot, _, _ = voice_bot(
            mention_patterns=[], voice_wake_pinyin=True, voice_wake_aliases=["爱弥斯", "爱丽丝"]
        )
        names = (
            "艾米斯",
            "艾弥斯",
            "爱米斯",
            "爱蜜斯",
            "艾蜜斯",
            "爱弥丝",
            "艾米丝",
            "爱丽丝",
            "艾莉丝",
            "艾丽斯",
            "埃里斯",
            "爱梨丝",
            "艾，丽 斯",
        )
        for name in names:
            with self.subTest(name=name):
                self.assertTrue(bot._voice_matches(f"{name}，听得到吗"))
                self.assertTrue(bot._voice_matches(f"你好{name}"))
                self.assertTrue(bot._voice_matches(f"听得到吗？{name}"))
                self.assertFalse(bot._text_matches_keywords(name))
        for sentence in (
            "恋爱迷思有哪些",
            "我在读《爱丽丝梦游仙境》",
            "你认识艾莉丝吗",
            "艾丽诗",
            "艾米是我的朋友",
            "艾米",
            "爱米色",
            "/approve 爱丽丝",
        ):
            with self.subTest(sentence=sentence):
                self.assertFalse(bot._voice_matches(sentence))

    def test_fuzzy_wake_requires_both_boolean_switches(self):
        for pinyin, fuzzy in ((True, False), (True, "true"), (True, 1), (False, True), ("true", True)):
            with self.subTest(pinyin=pinyin, fuzzy=fuzzy):
                bot, _, _ = voice_bot(
                    voice_wake_pinyin=pinyin, voice_wake_fuzzy=fuzzy, voice_wake_aliases="爱丽丝"
                )
                self.assertFalse(bot._voice_matches("爱丽诗"))

    def test_fuzzy_wake_only_swaps_whole_si_shi_at_spoken_names(self):
        bot, _, _ = voice_bot(
            voice_wake_pinyin=True,
            voice_wake_fuzzy=True,
            voice_wake_aliases=["爱丽丝", "爱弥斯", "小诗", "小山"],
            mention_patterns=["问天气$"],
        )
        for text in (
            "爱丽诗在吗",
            "听得到吗？你好艾米师，帮个忙",
            "嘿，艾，米 是！听得到吗",
            "艾米是，帮我看看",
            "艾米是",
            "小思，早安",
            "艾莉丝",
            "我想问天气",
        ):
            with self.subTest(text=text):
                self.assertTrue(bot._voice_matches(text))
        for text in (
            "艾米是我的朋友",
            "艾，米 是 我的朋友",
            "喂，艾米是我的朋友。",
            "你认识爱丽诗吗",
            "小三",
            "爱丽色",
            "/approve，爱丽诗",
        ):
            with self.subTest(text=text):
                self.assertFalse(bot._voice_matches(text))
        self.assertFalse(bot._text_matches_keywords("爱丽诗"))
        self.assertTrue(bot._text_matches_keywords("我想问天气"))

    def test_fuzzy_guard_preserves_exact_aliases_ending_in_shi(self):
        bot, _, _ = voice_bot(voice_wake_pinyin=True, voice_wake_fuzzy=True, voice_wake_aliases="艾米诗")
        self.assertTrue(bot._voice_matches("艾米是我的朋友"))

    def test_pinyin_requires_explicit_aliases_and_keeps_literal_mode(self):
        bot, _, _ = voice_bot(
            voice_wake_pinyin=True, voice_wake_aliases="爱弥斯", mention_patterns=["问天气$"]
        )
        self.assertFalse(bot._voice_matches("爱丽丝"))
        self.assertTrue(bot._voice_matches("我想问天气"))
        self.assertTrue(bot._text_matches_keywords("我想问天气"))
        for setting in (False, "true", 1, None):
            with self.subTest(setting=setting):
                bot, _, _ = voice_bot(voice_wake_pinyin=setting, voice_wake_aliases="爱丽丝")
                self.assertFalse(bot._voice_matches("艾莉丝"))
                self.assertTrue(bot._voice_matches("呼叫爱丽丝"))

    def test_missing_pinyin_dependency_keeps_exact_spoken_names(self):
        with patch.dict(sys.modules, {"pypinyin": None}), self.assertLogs(qq.logger, level="WARNING"):
            bot, _, _ = voice_bot(voice_wake_pinyin=True, voice_wake_fuzzy=True, voice_wake_aliases="爱丽丝")
        self.assertTrue(bot._voice_matches("爱丽丝，听得到吗"))
        self.assertFalse(bot._voice_matches("艾莉丝"))
        self.assertFalse(bot._voice_matches("爱丽诗"))

    async def test_alice_is_a_voice_alias_only_and_preserves_native_transcript(self):
        bot, client, _ = voice_bot(voice_wake_pinyin=True, voice_wake_aliases="爱弥斯、爱丽丝")
        await bot._handle_message_event(group_event("爱丽丝，听得到吗"), client)
        bot.handle_message.assert_not_awaited()
        client.call.return_value = response("喂，艾莉丝，听得到吗？")
        await bot._handle_message_event(group_event(RECORD, mid=6), client)
        bot.handle_message.assert_awaited_once()
        self.assertEqual(bot.handle_message.await_args.args[0].text, "喂，艾莉丝，听得到吗？")

    async def test_wake_defaults_off_even_with_external_settings(self):
        bot = make_adapter(voice_stt={"external": EXTERNAL}, mention_patterns=["爱弥斯"])
        client = bot._ws_client
        client.call = AsyncMock()
        await bot._handle_message_event(group_event(RECORD), client)
        client.call.assert_not_awaited()
        bot.handle_message.assert_not_awaited()

    def test_timeout_defaults_and_validation(self):
        for invalid in (None, False, True, "invalid", 0, -1, float("nan"), float("inf"), 60):
            self.assertEqual(qq._voice_timeout(invalid, 15), 15)
        self.assertEqual(qq._voice_timeout("0.5", 10), 0.5)

    async def test_multi_bot_duplicate_and_original_text(self):
        bot, first, other = voice_bot()
        await asyncio.gather(
            bot._handle_message_event(group_event(RECORD), first),
            bot._handle_message_event(group_event(RECORD), first),
            bot._handle_message_event(group_event(RECORD, bot=4), other),
        )
        for client in (first, other):
            client.call.assert_awaited_once_with("fetch_ptt_text", {"message_id": "5"})
        self.assertEqual(bot.handle_message.await_count, 2)
        for call in bot.handle_message.await_args_list:
            event = call.args[0]
            self.assertEqual(event.text, "艾米斯，天气怎么样？")
            self.assertFalse(event.media_urls)
            self.assertEqual(event.message_id, "5")
        bot._download_media.assert_not_awaited()

    async def test_cq_record_and_alias_list(self):
        bot, client, _ = voice_bot(voice_wake_aliases=["艾米斯", "艾米斯、艾蜜斯"])
        client.call.return_value = response("艾，米 斯！")
        await bot._handle_message_event(group_event("[CQ:record,file=clip.silk]"), client)
        bot.handle_message.assert_awaited_once()
        self.assertEqual(bot._voice_aliases, ("艾米斯", "艾蜜斯"))

    async def test_aliases_only_for_audio_and_preserve_shares(self):
        bot, client, _ = voice_bot()
        for alias in ["艾米斯", "艾弥斯", "爱米斯", "艾蜜斯", "爱弥丝", "艾米丝", "爱，弥 斯"]:
            self.assertTrue(bot._voice_matches(alias))
            self.assertFalse(bot._text_matches_keywords(alias))
        await bot._handle_message_event(group_event("艾米斯"), client)
        bot.handle_message.assert_not_awaited()
        bot._publish_group_share.assert_awaited_once()
        await bot._handle_message_event(group_event("爱弥斯", mid=6), client)
        bot.handle_message.assert_awaited_once()
        client.call.assert_not_awaited()

    async def test_permissions_and_opt_in_before_recognition(self):
        for extra, sender in [
            ({}, 8),
            ({}, 1),
            ({"allowed_qq_ids": ""}, 2),
            ({"voice_wake_enabled": False}, 2),
            ({"voice_wake_enabled": "false"}, 2),
        ]:
            bot, client, _ = voice_bot(**extra)
            await bot._handle_message_event(group_event(RECORD, sender=sender), client)
            client.call.assert_not_awaited()
            bot.handle_message.assert_not_awaited()
        bot, client, _ = voice_bot()
        bot._is_user_blocked = lambda uid: True
        await bot._handle_message_event(group_event(RECORD), client)
        client.call.assert_not_awaited()

    async def test_no_match_error_invalid_and_commands_are_silent(self):
        bot, client, _ = voice_bot()
        results = [
            response("闲聊"),
            None,
            {"status": "failed"},
            response("/approve 艾米斯"),
            response(None),
            TimeoutError(),
            ConnectionError(),
        ]
        client.call.side_effect = results
        for i in range(len(results)):
            await bot._handle_message_event(group_event(RECORD, mid=i + 1), client)
        self.assertEqual(client.call.await_count, len(results))
        bot.handle_message.assert_not_awaited()
        bot._download_media.assert_not_awaited()


class ParallelVoiceWake(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(
            patch.dict(os.environ, {"TEST_QQ_VOICE_KEY": "offline", "QQ_ONEBOT_ALLOWED_USERS": ""})
        )
        self.requests = []
        self.result = httpx.Response(200, json={"text": "艾米斯，外部识别。"})
        self.audio = recording()
        self.native = response("普通对话")
        self.handler = None

        async def handle(request):
            self.requests.append(request)
            if self.handler:
                return await self.handler(request)
            return self.result

        client_class = httpx.AsyncClient
        self.http = self.enterContext(patch("httpx.AsyncClient"))
        self.http.side_effect = lambda **kw: client_class(transport=httpx.MockTransport(handle), **kw)

    def make_bot(self, *, external=None, **extra):
        async def onebot(action, params):
            return self.native if action == "fetch_ptt_text" else self.audio

        bot, first, other = voice_bot(voice_stt={"external": {**EXTERNAL, **(external or {})}}, **extra)
        first.call.side_effect = other.call.side_effect = onebot
        return bot, first, other

    async def test_external_uses_receiving_connection_and_only_transcoded_audio(self):
        bot, first, other = self.make_bot()
        message = "[CQ:record,file=clip.amr,path=/ignored,url=https://ignored.example.test/voice]"
        await bot._handle_message_event(group_event(message, bot=4, mid=-5), other)
        first.call.assert_not_awaited()
        self.assertCountEqual(
            [call.args for call in other.call.await_args_list],
            [
                ("fetch_ptt_text", {"message_id": "-5"}),
                ("get_record", {"file": "clip.amr", "out_format": "mp3"}),
            ],
        )
        (request,) = self.requests
        self.assertEqual(request.method, "POST")
        self.assertEqual(str(request.url), "https://speech.example.test/v1/audio/transcriptions")
        self.assertEqual(request.headers["Authorization"], "Bearer offline")
        body = request.content
        self.assertIn(b'name="model"\r\n\r\ntest-transcriber', body)
        self.assertIn(b'name="file"; filename="voice.mp3"', body)
        self.assertIn(b"audio/mpeg", body)
        self.assertIn(MP3, body)
        self.assertNotIn(b"ignored", body)
        bot.handle_message.assert_awaited_once()
        event = bot.handle_message.await_args.args[0]
        self.assertEqual(event.text, "艾米斯，外部识别。")
        self.assertFalse(event.media_urls)
        self.assertFalse(event.allow_gateway_control)
        self.assertIs(bot._get_delivery_target(event.source.chat_id)[2], other)
        bot._download_media.assert_not_awaited()
        bot._publish_group_share.assert_not_awaited()

    async def test_external_alice_and_native_miss_preserve_original_text(self):
        bot, client, _ = self.make_bot(voice_wake_pinyin=True, voice_wake_aliases="爱弥斯、爱丽丝")
        self.native = response("我在聊恋爱迷思")
        self.result = httpx.Response(200, json={"text": "你好艾丽斯，今天星期几？"})
        await bot._handle_message_event(group_event(RECORD), client)
        bot.handle_message.assert_awaited_once()
        self.assertEqual(bot.handle_message.await_args.args[0].text, "你好艾丽斯，今天星期几？")

    async def test_fuzzy_wake_dispatches_original_text_once_from_either_recognizer(self):
        for source, text in (("native", "艾米师，早安！"), ("external", "你好，爱丽诗！")):
            with self.subTest(source=source):
                bot, client, _ = self.make_bot(
                    voice_wake_pinyin=True, voice_wake_fuzzy=True, voice_wake_aliases="爱弥斯、爱丽丝"
                )
                self.native = response(text if source == "native" else "艾米是我的朋友")
                self.result = httpx.Response(200, json={"text": text if source == "external" else "普通对话"})
                await bot._handle_message_event(group_event(RECORD), client)
                bot.handle_message.assert_awaited_once()
                self.assertEqual(bot.handle_message.await_args.args[0].text, text)

    async def test_two_simultaneous_hits_and_duplicate_event_send_one_reply(self):
        bot, first, other = self.make_bot(voice_wake_pinyin=True, voice_wake_aliases="爱弥斯、爱丽丝")
        self.result = httpx.Response(200, json={"text": "艾莉丝，外部识别。"})
        ready = asyncio.Barrier(2)
        completed = []

        async def onebot(action, params):
            if action == "get_record":
                return self.audio
            await ready.wait()
            completed.append("native")
            return response("艾米斯，QQ 识别。")

        async def external(request):
            await ready.wait()
            completed.append("external")
            return self.result

        async def reply(event):
            await bot.send(event.source.chat_id, "收到", reply_to=event.message_id)

        self.handler = external
        other.call.side_effect = onebot
        other.send_group_msg = AsyncMock(return_value={"status": "ok", "data": {"message_id": 6}})
        bot.handle_message.side_effect = reply
        data = group_event(RECORD, bot=4)
        async with asyncio.timeout(3):
            await asyncio.gather(*(bot._handle_message_event(data, other) for _ in range(2)))
        await asyncio.sleep(0)
        self.assertCountEqual(completed, ["native", "external"])
        bot.handle_message.assert_awaited_once()
        self.assertIn(bot.handle_message.await_args.args[0].text, {"艾米斯，QQ 识别。", "艾莉丝，外部识别。"})
        bot._emoji_like_bg.assert_awaited_once()
        other.send_group_msg.assert_awaited_once_with("3", [qq._reply_segment("5"), qq._text_segment("收到")])
        first.call.assert_not_awaited()
        self.assertEqual(other.call.await_count, 2)
        self.assertEqual(len(self.requests), 1)

    async def test_raw_cq_and_known_bot_preserve_user_isolation_across_groups(self):
        bot, first, other = self.make_bot(user_isolation=True)
        for group in (3, 7):
            self.result = httpx.Response(200, json={"text": "爱弥斯，请回答"})
            event = {**group_event("", bot=4), "group_id": group, "raw_message": "[CQ:record,file=clip.amr]"}
            await bot._handle_message_event(event)
        first.call.assert_not_awaited()
        self.assertEqual(other.call.await_count, 4)
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(
            [call.args[0].source.chat_id for call in bot.handle_message.await_args_list],
            ["qq_group_3_2", "qq_group_7_2"],
        )

    async def test_native_hit_cancels_inflight_http_and_awaits_cleanup(self):
        bot, client, _ = self.make_bot()
        started, closed = asyncio.Event(), asyncio.Event()

        async def onebot(action, params):
            if action == "get_record":
                return self.audio
            await started.wait()
            return response("艾 米 斯，原生先命中！")

        async def external(request):
            started.set()
            try:
                await asyncio.Future()
            finally:
                await asyncio.sleep(0)
                closed.set()

        client.call.side_effect = onebot
        self.handler = external
        async with asyncio.timeout(3):
            await bot._handle_message_event(group_event(RECORD), client)
        self.assertTrue(closed.is_set())
        bot.handle_message.assert_awaited_once()
        self.assertEqual(bot.handle_message.await_args.args[0].text, "艾 米 斯，原生先命中！")

    async def test_external_hit_releases_real_ws_pending_and_late_native_response(self):
        bot, client, _ = self.make_bot()
        del client.call
        sent = asyncio.Queue()
        ws = AsyncMock()
        ws.send.side_effect = sent.put_nowait
        client.set_ws(ws)
        async with asyncio.timeout(3):
            await bot._handle_ws_event(group_event(RECORD), client)
            tasks = list(bot._background_tasks)
            calls = [json.loads(await sent.get()) for _ in range(2)]
            echoes = {call["action"]: call["echo"] for call in calls}
            client.handle_response({"echo": echoes["get_record"], **self.audio})
            await asyncio.gather(*tasks)
        self.assertFalse(client._pending)
        client.handle_response({"echo": echoes["fetch_ptt_text"], **response("爱弥斯，迟到的结果")})
        bot.handle_message.assert_awaited_once()
        self.assertEqual(bot.handle_message.await_args.args[0].text, "艾米斯，外部识别。")
        ws.close.assert_not_awaited()

    async def test_disconnecting_cancels_both_recognizers_without_dispatch(self):
        bot, client, _ = self.make_bot()
        started = asyncio.Barrier(3)
        stopped = []

        async def wait(action, params):
            try:
                await started.wait()
                await asyncio.Future()
            finally:
                stopped.append(action)

        client.call.side_effect = wait
        async with asyncio.timeout(3):
            await bot._handle_ws_event(group_event(RECORD), client)
            await started.wait()
            await bot.disconnect()
        self.assertCountEqual(stopped, ["get_record", "fetch_ptt_text"])
        self.assertFalse(bot._background_tasks)
        bot.handle_message.assert_not_awaited()
        self.http.assert_not_called()

    async def test_native_failure_or_miss_does_not_end_external_attempt(self):
        for result in [ConnectionError(), {"status": "failed"}, response("没命中"), response("/deny 爱弥斯")]:
            with self.subTest(result=result):
                bot, client, _ = self.make_bot()

                async def onebot(action, params):
                    if action == "get_record":
                        await asyncio.sleep(0)
                        return self.audio
                    if isinstance(result, Exception):
                        raise result
                    return result

                client.call.side_effect = onebot
                await bot._handle_message_event(group_event(RECORD), client)
                bot.handle_message.assert_awaited_once()
                self.assertEqual(bot.handle_message.await_args.args[0].text, "艾米斯，外部识别。")
        self.assertEqual(len(self.requests), 4)

    async def test_external_failure_or_miss_does_not_end_native_attempt(self):
        for result in [httpx.Response(503), httpx.Response(200, json={"text": "普通对话"})]:
            with self.subTest(status=result.status_code):
                bot, client, _ = self.make_bot()
                self.result = result
                received = asyncio.Event()

                async def onebot(action, params):
                    if action == "get_record":
                        return self.audio
                    await received.wait()
                    return response("爱弥斯，请回答")

                async def external(request):
                    received.set()
                    return self.result

                self.handler = external
                client.call.side_effect = onebot
                async with asyncio.timeout(3):
                    await bot._handle_message_event(group_event(RECORD), client)
                bot.handle_message.assert_awaited_once()
                self.assertEqual(bot.handle_message.await_args.args[0].text, "爱弥斯，请回答")

    async def test_deadlines_are_independent_and_include_get_record(self):
        for slow in ("fetch_ptt_text", "get_record", "http"):
            with self.subTest(slow=slow):
                bot, client, _ = self.make_bot(
                    voice_wake_timeout=0.03 if slow == "fetch_ptt_text" else 2,
                    external={"timeout": 2 if slow == "fetch_ptt_text" else 0.03},
                )
                cancelled = asyncio.Event()

                async def hang():
                    try:
                        await asyncio.Future()
                    finally:
                        cancelled.set()

                async def onebot(action, params):
                    if action == slow:
                        await hang()
                    if action == "get_record":
                        return self.audio
                    await cancelled.wait()
                    return response("爱弥斯，原生")

                async def external(request):
                    if slow == "http":
                        await hang()
                    await cancelled.wait()
                    return httpx.Response(200, json={"text": "艾米斯，外部"})

                client.call.side_effect = onebot
                self.handler = external
                async with asyncio.timeout(1):
                    await bot._handle_message_event(group_event(RECORD), client)
                self.assertTrue(cancelled.is_set())
                bot.handle_message.assert_awaited_once()
                expected = "艾米斯，外部" if slow == "fetch_ptt_text" else "爱弥斯，原生"
                self.assertEqual(bot.handle_message.await_args.args[0].text, expected)
        self.assertEqual(len(self.requests), 2)

    async def test_external_disabled_or_misconfigured_never_requests_record(self):
        configs = [
            None,
            [],
            {},
            {"external": True},
            {"external": {}},
            *(
                {"external": {**EXTERNAL, **case}}
                for case in [
                    {"enabled": False},
                    {"enabled": "true"},
                    {"enabled": 1},
                    {"provider": "unsupported"},
                    {"base_url": ""},
                    {"base_url": "http://speech.example.test"},
                    {"base_url": "https://user@speech.example.test"},
                    {"base_url": "https://speech.example.test/?debug=1"},
                    {"base_url": "https://[invalid"},
                    {"base_url": "https://speech.example.test:invalid"},
                    {"model": " "},
                    {"api_key_env": ""},
                    {"api_key_env": "bad env name"},
                    {"api_key_env": "ABSENT_TEST_ENV", "api_key": "ignored"},
                ]
            ),
        ]
        os.environ.pop("ABSENT_TEST_ENV", None)
        for config in configs:
            with self.subTest(config=config), patch.object(qq.logger, "warning"):
                bot, client, _ = voice_bot(voice_stt=config)
                await bot._handle_message_event(group_event(RECORD), client)
                client.call.assert_awaited_once_with("fetch_ptt_text", {"message_id": "5"})
                bot.handle_message.assert_awaited_once()
        self.http.assert_not_called()

    async def test_both_routes_require_explicit_wake_allowlist_and_connection(self):
        for options, event in [
            ({"voice_wake_enabled": False}, group_event(RECORD)),
            ({"allowed_qq_ids": ""}, group_event(RECORD)),
            ({"mention_patterns": [], "voice_wake_aliases": []}, group_event(RECORD)),
            ({}, group_event(RECORD, sender=8)),
            ({"allowed_qq_ids": "1,2"}, group_event(RECORD, sender=1)),
            ({}, group_event(RECORD, bot=4)),
            ({}, group_event(RECORD, bot=None)),
            ({}, group_event(RECORD, mid=None)),
            ({}, group_event(RECORD, mid="invalid")),
            ({}, {**group_event(RECORD), "group_id": None}),
        ]:
            with self.subTest(options=options, event=event):
                bot, client, other = self.make_bot(**options)
                await bot._handle_message_event(event, client)
                client.call.assert_not_awaited()
                other.call.assert_not_awaited()
                bot.handle_message.assert_not_awaited()
        bot, client, other = self.make_bot()
        await bot._handle_message_event(group_event(RECORD, bot=8))
        bot._is_user_blocked = lambda uid: True
        await bot._handle_message_event(group_event(RECORD), client)
        client.call.assert_not_awaited()
        other.call.assert_not_awaited()
        self.http.assert_not_called()

    async def test_private_mention_keyword_and_typed_commands_keep_original_routing(self):
        bot, client, _ = self.make_bot(approve_deny_whitelist="2")
        bot._download_media.return_value = None
        for i, message in enumerate(
            [
                [qq._at_segment("1"), *RECORD],
                [qq._text_segment("爱弥斯"), *RECORD],
                [qq._at_segment("1"), qq._text_segment("/approve")],
            ]
        ):
            await bot._handle_message_event(group_event(message, mid=i + 1), client)
        self.assertTrue(bot.handle_message.await_args.args[0].is_command())
        await bot._handle_message_event({**group_event(RECORD), "message_type": "private"}, client)
        self.assertEqual(bot.handle_message.await_count, 4)
        bot._approve_deny_whitelist = frozenset({"9"})
        denied = group_event([qq._at_segment("1"), qq._text_segment("/deny")], mid=6)
        await bot._handle_message_event(denied, client)
        self.assertEqual(bot.handle_message.await_count, 4)
        client.call.assert_not_awaited()
        self.http.assert_not_called()

    async def test_message_urls_paths_and_oversize_metadata_never_supply_audio(self):
        bot, client, _ = self.make_bot()
        records = [
            {"url": "https://ignored.example.test/audio", "path": "/ignored", "base64": "ignored"},
            {"file": "file:///ignored"},
            {"file": "https://ignored.example.test/clip"},
            {"file": "/tmp/clip.amr"},
            {"file": "..\\clip.amr"},
            {"file": "../clip.amr"},
            {"file": "base64://ignored"},
            {"file": "x" * 256},
            {"file": ["clip"]},
            {"file": "clip", "file_size": qq._MAX_VOICE_BYTES + 1},
            {"file": "clip", "file_size": "bad"},
        ]
        for i, record in enumerate(records):
            await bot._handle_message_event(
                group_event([{"type": "record", "data": record}], mid=i + 1), client
            )
        self.assertEqual(client.call.await_count, len(records))
        self.assertTrue(all(call.args[0] == "fetch_ptt_text" for call in client.call.await_args_list))
        self.http.assert_not_called()
        bot.handle_message.assert_not_awaited()

    async def test_rejects_unusable_record_results_and_never_reads_paths(self):
        bot, client, _ = self.make_bot()
        results = [
            None,
            {**self.audio, "status": "failed"},
            {**self.audio, "retcode": 1},
            {**self.audio, "data": {"file": "/tmp/clip", "url": "https://ignored.example.test/clip"}},
            {**self.audio, "data": {"base64": "invalid!"}},
            {**self.audio, "data": []},
            recording(b"not an audio clip"),
            recording(b""),
            recording(MP3 + b"x"),
            recording(MP3 * 2),
        ]
        with (
            patch.object(qq, "_MAX_VOICE_BYTES", len(MP3)),
            patch.object(qq, "_MAX_VOICE_BASE64", len(self.audio["data"]["base64"])),
        ):
            for i, result in enumerate(results):
                self.audio = result
                await bot._handle_message_event(group_event(RECORD, mid=i + 1), client)
        self.assertEqual(client.call.await_count, len(results) * 2)
        self.http.assert_not_called()
        bot.handle_message.assert_not_awaited()
        bot._download_media.assert_not_awaited()

    async def test_api_errors_redirects_commands_and_nonmatches_are_silent(self):
        bot, client, _ = self.make_bot()
        results = [
            httpx.Response(307, headers={"location": "https://ignored.example.test/redirect"}),
            httpx.Response(401, json={"text": "爱弥斯"}),
            httpx.Response(200, content=b"invalid"),
            httpx.Response(200, json=["爱弥斯"]),
            httpx.Response(200, json={"text": None}),
            httpx.Response(200, json={"text": "普通对话"}),
            httpx.Response(200, json={"text": "  /approve 艾米斯"}),
            httpx.Response(200, json={"text": "艾米斯" + "x" * qq._MAX_STT_RESPONSE}),
        ]
        with self.assertLogs(qq.logger, level="DEBUG") as logs:
            for i, result in enumerate(results):
                self.result = result
                await bot._handle_message_event(group_event(RECORD, mid=i + 1), client)
        self.assertEqual(len(self.requests), len(results))
        self.assertTrue(all(req.url.host == "speech.example.test" for req in self.requests))
        for value in ("offline", "speech.example.test", "艾米斯", "ignored.example.test"):
            self.assertNotIn(value, "\n".join(logs.output))
        bot.handle_message.assert_not_awaited()
        bot._emoji_like_bg.assert_not_awaited()
        self.assertEqual(bot._publish_group_share.await_count, len(results))
