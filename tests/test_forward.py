"""Regression tests for direct and quoted QQ chat histories. No network or model calls."""

import asyncio
import copy
import json
import unittest
from unittest.mock import AsyncMock, patch

import qqonebot as qq
from test_adapter import group_event, make_adapter


def card(resource="history", *, encoded=True):
    data = {"app": "com.tencent.multimsg", "meta": {"detail": {"resid": resource}}}
    return {"type": "json", "data": {"data": json.dumps(data) if encoded else data}}


def forward(resource):
    return {"type": "forward", "data": {"id": resource}}


def node(name, *segments):
    return {"sender": {"nickname": name}, "message": list(segments)}


def ok(**data):
    return {"status": "ok", "retcode": 0, "data": data}


class ForwardMessages(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = make_adapter(connections=[{"name": "first", "bot_self_id": "4"}, {"bot_self_id": "1"}])
        self.client = self.bot._bot_clients["1"]
        self.client.get_msg = AsyncMock()
        self.client.get_forward_msg = AsyncMock()
        self.photo = {"type": "image", "data": {"url": "https://multimedia.nt.qq.com.cn/example"}}
        self.cache = self.enterContext(
            patch.object(qq, "cache_image_from_url", return_value="/cache/photo.jpg")
        )

    async def test_quoted_multimsg_card_reaches_gateway_with_text_photo_and_question(self):
        nodes = [node("甲", self.photo), node("乙", qq._text_segment("转发正文"))]
        self.client.get_msg.return_value = ok(group_id=3, message=[card()])
        self.client.get_forward_msg.return_value = ok(messages=nodes)
        message = [qq._reply_segment("-7"), qq._at_segment("1"), qq._text_segment("帮我看看")]
        await self.bot._handle_ws_event(group_event(message), self.client)
        await asyncio.gather(*self.bot._background_tasks)
        self.client.get_msg.assert_awaited_once_with("-7")
        self.client.get_forward_msg.assert_awaited_once_with("history")
        event = self.bot.handle_message.await_args.args[0]
        self.assertEqual(event.text, "帮我看看")
        self.assertEqual(event.reply_to_message_id, "-7")
        self.assertIn("[甲]: [图片]\n[乙]: 转发正文", event.reply_to_text)
        self.assertEqual(event.media_urls, ["/cache/photo.jpg"])
        self.assertEqual(event.media_types, ["image/jpeg"])
        self.assertEqual(event.message_type, qq.MessageType.PHOTO)

    async def test_ark_video_mislabeled_as_image_keeps_caption_and_skips_invalid_photo(self):
        ark = card(encoded=False)
        ark["data"]["data"]["meta"]["detail"]["news"] = [{"text": "甲: [视频]"}, {"text": "甲: 标题"}]
        self.client.get_msg.return_value = ok(group_id=3, message=[ark])
        self.client.get_forward_msg.return_value = ok(
            messages=[node("甲", self.photo), node("甲", qq._text_segment("完整标题"))]
        )
        message = [qq._reply_segment("7"), qq._at_segment("1"), qq._text_segment("这是什么？")]
        await self.bot._handle_message_event(group_event(message), self.client)
        event = self.bot.handle_message.await_args.args[0]
        self.assertIn("[视频]", event.reply_to_text)
        self.assertIn("完整标题", event.reply_to_text)
        self.assertNotIn("[图片]", event.reply_to_text)
        self.assertEqual(event.text, "这是什么？")
        self.cache.assert_not_awaited()

    async def test_private_cq_forward_on_the_active_connection(self):
        self.client.get_forward_msg.return_value = ok(messages=[node("甲", qq._text_segment("私聊正文"))])
        event = group_event("看下[CQ:forward,id=first]")
        event["message_type"] = "private"
        await self.bot._handle_message_event(event, self.client)
        message = self.bot.handle_message.await_args.args[0]
        self.assertIn("私聊正文", message.text)
        self.assertIn("看下", message.text)
        self.assertEqual(message.source.chat_type, "dm")
        self.client.get_forward_msg.assert_awaited_once_with("first")

    async def test_native_video_in_forward_uses_validated_cache_and_preserves_type(self):
        video = {"type": "video", "data": {"url": "https://multimedia.nt.qq.com.cn/clip"}}
        self.client.get_forward_msg.return_value = ok(messages=[node("甲", video)])
        with patch.object(qq._ForwardReader, "_cache_video", return_value="/cache/clip.mp4") as download:
            await self.bot._handle_message_event(group_event([qq._at_segment("1"), card()]), self.client)
        download.assert_awaited_once_with(video["data"]["url"])
        event = self.bot.handle_message.await_args.args[0]
        self.assertEqual(event.message_type, qq.MessageType.VIDEO)
        self.assertEqual(event.media_types, ["video/mp4"])
        self.cache.assert_not_awaited()

    async def test_invalid_video_body_is_not_attached(self):
        async def fake_download(url, ext, retries, *, cache_fn, **kwargs):
            return cache_fn(b"<html>unavailable</html>", ext)

        with patch("gateway.platforms.base._cache_media_from_url", fake_download):
            with self.assertRaises(ValueError):
                await qq._ForwardReader._cache_video("https://multimedia.nt.qq.com.cn/invalid")

    async def test_direct_forward_preserves_surrounding_text_order_and_data(self):
        self.client.get_forward_msg.side_effect = [
            ok(messages=[node("甲", qq._text_segment("第一条"), self.photo)]),
            ok(messages=[{"message": "第二条"}]),
        ]
        message = [
            qq._at_segment("1"),
            qq._text_segment("问题"),
            forward("first"),
            qq._text_segment("还有"),
            card("second", encoded=False),
        ]
        original = copy.deepcopy(message)
        await self.bot._handle_message_event(group_event(message), self.client)
        event = self.bot.handle_message.await_args.args[0]
        self.assertEqual(original, message)
        self.assertRegex(event.text.replace("\n", ""), r"问题.*第一条\[图片\].*还有.*第二条")
        self.assertIsNone(event.reply_to_text)
        self.assertEqual(event.media_urls, ["/cache/photo.jpg"])
        self.assertEqual(self.client.get_forward_msg.await_count, 2)

    async def test_inline_nodes_nested_history_and_cycle(self):
        content = [{"type": "node", "data": {"name": "甲", "content": [self.photo, forward("nested")]}}]
        inline = {"type": "forward", "data": {"id": "parent", "content": content}}
        self.client.get_forward_msg.return_value = ok(
            messages=[node("乙", qq._text_segment("内层"), card("parent"))]
        )
        text, paths, _ = await self.bot._parse_content("", [inline], "3", self.client)
        self.client.get_forward_msg.assert_awaited_once_with("nested")
        self.assertIn("[甲]: [图片]", text)
        self.assertIn("[乙]: 内层", text)
        self.assertIn("重复", text)
        self.assertEqual(paths, ["/cache/photo.jpg"])

    async def test_cq_reply_and_escaped_card(self):
        payload = card()["data"]["data"].replace(",", "&#44;")
        self.client.get_msg.return_value = ok(message=f"[CQ:json,data={payload}]")
        self.client.get_forward_msg.return_value = ok(
            messages=[{"content": "前[CQ:image,url=https://qpic.cn/x]后"}]
        )
        await self.bot._handle_message_event(group_event("[CQ:reply,id=8][CQ:at,qq=1]问题"), self.client)
        event = self.bot.handle_message.await_args.args[0]
        self.assertEqual(event.text, "问题")
        self.assertIn("前[图片]后", event.reply_to_text)
        self.cache.assert_awaited_once()

    async def test_unrelated_cards_unauthorized_users_and_wrong_group_never_fetch(self):
        for data in ("{", {}, {"app": "com.tencent.miniapp_01", "meta": {"detail": {"resid": "x"}}}):
            segment = {"type": "json", "data": {"data": data}}
            text, _, _ = await self.bot._parse_content(
                "", [segment, qq._text_segment("普通消息")], "3", self.client
            )
            self.assertEqual(text, "普通消息")
        await self.bot._handle_message_event(group_event([card()]), self.client)
        denied = group_event([qq._at_segment("1"), card()], sender=9, mid=6)
        await self.bot._handle_message_event(denied, self.client)
        self.bot.handle_message.assert_not_awaited()
        self.client.get_msg.return_value = ok(group_id=9, message=[card()])
        reply = await self.bot._parse_reply_message([qq._reply_segment("7")], "3", self.client)
        self.assertEqual(reply, ("7", None, [], []))
        self.client.get_forward_msg.assert_not_awaited()
        self.cache.assert_not_awaited()

    async def test_failed_lookup_and_failed_image_keep_remaining_text_without_resource_ids(self):
        self.client.get_forward_msg.side_effect = [
            {"status": "failed", "wording": "sensitive"},
            TimeoutError("sensitive"),
            ok(messages=[None, node("甲", self.photo, qq._text_segment("仍然可读"))]),
        ]
        self.cache.side_effect = ValueError("sensitive")
        parts = [card("sensitive1"), forward("sensitive2"), card("sensitive3")]
        with self.assertLogs(qq.logger, "WARNING") as logs:
            text, urls, types = await self.bot._parse_content("", parts, "3", self.client)
        self.assertEqual(text.count("获取失败"), 2)
        self.assertIn("附件读取失败", text)
        self.assertIn("仍然可读", text)
        self.assertNotIn("sensitive", text + str(logs.output))
        self.assertEqual((urls, types), ([], []))

    async def test_forwarded_local_paths_never_become_attachments_or_commands(self):
        parts = [
            {"type": "image", "data": {"file": "file:///private.txt"}},
            {"type": "file", "data": {"path": "/private.txt"}},
            {"type": "record", "data": {"url": "file:///private.txt"}},
            {"type": "video", "data": {"file_id": "private"}},
            qq._text_segment("/approve"),
        ]
        self.bot._download_media = AsyncMock()
        self.client.get_forward_msg.return_value = ok(messages=[node("乙", *parts)])
        await self.bot._handle_message_event(group_event([qq._at_segment("1"), card()]), self.client)
        event = self.bot.handle_message.await_args.args[0]
        self.assertTrue(event.text.startswith("[合并转发消息]"))
        self.assertIn("/approve", event.text)
        self.assertNotIn("private", event.text)
        self.assertFalse(event.media_urls)
        self.bot._download_media.assert_not_awaited()
        self.cache.assert_not_awaited()

    async def test_regular_reply_image_still_uses_adapter_downloader(self):
        self.bot._download_media = AsyncMock(return_value="/cache/regular.png")
        self.client.get_msg.return_value = ok(message=[qq._text_segment("原文"), self.photo])
        reply = await self.bot._parse_reply_message([qq._reply_segment("8")], "3", self.client)
        self.assertEqual(reply, ("8", "原文", ["/cache/regular.png"], ["image/png"]))
        self.client.get_forward_msg.assert_not_awaited()
        self.cache.assert_not_awaited()
