"""
QQ platform adapter via OneBot v11 protocol.

Uses WebSocket for both receiving events and sending API calls
(NapCatQQ, go-cqhttp, Lagrange.OneBot, LLOneBot, or any compatible implementation).

Architecture:
    QQ Client  ←→  OneBot Implementation (NapCat/go-cqhttp/etc.)
                         ↓ WebSocket (events + API)
                    QQ Adapter (WS client)

Requires:
    pip install websockets
    Optional external voice recognition: httpx>=0.27,<1
    Optional spoken name matching: pypinyin==0.55.0
    A running OneBot-compatible QQ implementation with WebSocket enabled

Configuration in config.yaml:
    platforms:
      qqonebot:
        enabled: true
        extra:
          # 正向模式（Hermes 连 LLBot）
          ws_host: "127.0.0.1"
          ws_port: 3001
          ws_path: "/"
          # 反向模式（LLBot 连 Hermes，推荐，get_file 无 30s 超时）
          reverse_mode: false
          reverse_host: "0.0.0.0"
          reverse_port: 6700
          access_token: ""
          show_qq_id: false         # 在 user_name 里附带 QQ 号，如 用户名(123456)
          user_isolation: false    # 群聊用户隔离，每个用户独立会话
          approve_deny_whitelist: ""  # /approve /deny 命令白名单 QQ 号（逗号分隔，留空=全员可用）

Environment variables:
    QQ_ACCESS_TOKEN     - OneBot access_token
    QQ_WS_URL           - Full WebSocket URL (overrides ws_host/port/path)
    QQ_REVERSE_MODE     - Set to "true" for reverse WS mode
    QQ_APPROVE_DENY_WHITELIST  - /approve /deny 命令白名单

    QQ_HOME_CHANNEL     - Default chat_id for sending (user_id or group_id)
"""

import asyncio
import base64
import json
import logging
import mimetypes
import os
import random
import re
import time
import subprocess
import tempfile
import unicodedata
import urllib.request
import urllib.error
import urllib.parse
from collections import OrderedDict
from dataclasses import dataclass
from importlib.util import find_spec
from itertools import accumulate
from typing import Any, Optional

import websockets
from websockets.asyncio.client import ClientConnection

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_image_from_bytes,
    cache_image_from_url,
)
from gateway.platforms.helpers import MessageDeduplicator

logger = logging.getLogger(__name__)

# Module-level WS clients for external access (e.g. send_message tool).
# Multi-connection: key = bot_self_id (or connection name as fallback).
_global_ws_clients: dict[str, "_OneBotWSClient"] = {}

def get_ws_client(bot_id: Optional[str] = None) -> Optional["_OneBotWSClient"]:
    """Get a OneBot WS client instance.

    Args:
        bot_id: Bot QQ ID. If given, return the client for that bot.
                If None, return the first available client (backward compat).
    """
    if not _global_ws_clients:
        return None
    if bot_id and bot_id in _global_ws_clients:
        return _global_ws_clients[bot_id]
    # Fallback: return the first available client
    return next(iter(_global_ws_clients.values()), None)


def check_qq_requirements() -> bool:
    """Check if OneBot QQ runtime dependencies are available."""
    return find_spec("websockets") is not None

# 全局常量
MAX_MESSAGE_LENGTH = 4500
LIKE_EMOJI_IDS = [76]  # ✨
_MAX_VOICE_BYTES = 4 * 1024 * 1024
_MAX_VOICE_BASE64 = 4 * ((_MAX_VOICE_BYTES + 2) // 3)
_MAX_STT_RESPONSE = 64 * 1024

# ── 简单的 LRU 缓存（用于防内存泄漏） ────────────────────────────────────────

class _SimpleLRU:
    """A lightweight LRU cache for managing temporary routing/delivery state."""
    def __init__(self, max_size: int = 1000):
        self.cache: OrderedDict[str, Any] = OrderedDict()
        self.max_size = max_size

    def get(self, key: str, default: Any = None) -> Any:
        if key in self.cache:
            self.cache.move_to_end(key) # 移动到末尾 (最近使用)
            return self.cache[key]
        return default

    def set(self, key: str, value: Any) -> None:
        if key in self.cache:
            self.cache.move_to_end(key)
        self.cache[key] = value
        if len(self.cache) > self.max_size:
            # 弹出最早插入的项 (last=False 即 FIFO 的第一个)
            self.cache.popitem(last=False)

    def pop(self, key: str, default: Any = None) -> Any:
        return self.cache.pop(key, default)

    def __contains__(self, key: str) -> bool:
        """支持直接使用 'key in cache' 的优雅语法"""
        return key in self.cache


# ── OneBot v11 message segment types ────────────────────────────────────────

def _text_segment(text: str) -> dict:
    return {"type": "text", "data": {"text": text}}

def _image_segment(uri: str) -> dict:
    if uri.startswith(("http://", "https://")):
        return {"type": "image", "data": {"file": uri}}
    if uri.startswith("file://"):
        path = uri[7:].lstrip("/")
        return {"type": "image", "data": {"file": f"file:///{path}"}}
    path = uri.lstrip("/")
    return {"type": "image", "data": {"file": f"file:///{path}"}}

def _reply_segment(message_id: str) -> dict:
    return {"type": "reply", "data": {"id": message_id}}

def _at_segment(qq_id: str) -> dict:
    return {"type": "at", "data": {"qq": qq_id}}

def _record_segment(uri: str) -> dict:
    if uri.startswith(("http://", "https://")):
        return {"type": "record", "data": {"file": uri}}
    if uri.startswith("file://"):
        path = uri[7:].lstrip("/")
        return {"type": "record", "data": {"file": f"file:///{path}"}}
    path = uri.lstrip("/")
    return {"type": "record", "data": {"file": f"file:///{path}"}}

def _file_segment(uri: str) -> dict:
    return {"type": "file", "data": {"file": uri}}

def _build_onebot_message(
    text: str,
    reply_to: Optional[str] = None,
    media_files: Optional[list[dict]] = None,
) -> list[dict]:
    """Build a OneBot v11 message array (outgoing)."""
    segments: list[dict] = []
    if reply_to:
        segments.append(_reply_segment(reply_to))
    if text.strip():
        segments.append(_text_segment(text))
    for mf in (media_files or []):
        path = mf.get("path", "")
        if not path:
            continue
        ext = path.rsplit(".", 1)[-1].lower() if "." in path else ""
        if ext in ("png", "jpg", "jpeg", "gif", "webp"):
            segments.append(_image_segment(path))
        elif ext in ("ogg", "mp3", "wav", "amr", "silk"):
            segments.append(_record_segment(path))
        else:
            segments.append(_file_segment(path))
    return segments


# ── Incoming message parsing ────────────────────────────────────────────────

_CQ_SEGMENT = re.compile(r"\[CQ:(\w+)(?:,([^\]]*))?\]")


def _message_segments(message, *, forwarded: bool = False) -> list[dict]:
    """Normalize OneBot arrays and CQ strings without trusting CQ file paths."""
    if isinstance(message, list):
        return [s for s in message if isinstance(s, dict) and isinstance(s.get("data"), dict)]
    if not isinstance(message, str):
        return []

    def unescape(value):
        return value.replace("&#91;", "[").replace("&#93;", "]").replace("&amp;", "&")

    segments = []
    start = 0
    for match in _CQ_SEGMENT.finditer(message):
        if match.start() > start:
            segments.append(_text_segment(unescape(message[start : match.start()])))
        start = match.end()
        kind, params = match.groups()
        if not forwarded and kind not in ("reply", "forward", "json"):
            continue
        fields = {}
        for field in (params or "").split(","):
            key, _, value = field.partition("=")
            fields[key] = unescape(value.replace("&#44;", ","))
        segments.append({"type": kind, "data": fields})
    if start < len(message):
        segments.append(_text_segment(unescape(message[start:])))
    return segments


def _forward_payload(segment: dict) -> tuple[str, list, list] | None:
    """NapCat can return the same chat history as a native forward or a QQ Ark card."""
    kind = segment.get("type")
    data = segment["data"]
    if kind == "node":
        return "", [segment], []
    if kind == "forward":
        resource = data.get("id")
        nodes = data.get("content") or data.get("messages")
        previews = []
    elif kind == "json":
        card = data.get("data", data)
        if isinstance(card, str):
            try:
                card = json.loads(card)
            except (ValueError, RecursionError):
                return None
        if not isinstance(card, dict) or card.get("app") != "com.tencent.multimsg":
            return None
        meta = card.get("meta")
        detail = meta.get("detail") if isinstance(meta, dict) else None
        if not isinstance(detail, dict):
            return "", [], []
        resource = detail.get("resid") or detail.get("resId")
        nodes = []
        previews = detail.get("news")
    else:
        return None
    resource_id = str(resource).strip() if isinstance(resource, (str, int)) else ""
    return (
        resource_id,
        nodes if isinstance(nodes, list) else [],
        previews if isinstance(previews, list) else [],
    )


_VOICE_PAUSES = re.compile(r"[，。！？、,.!?;；:：·\r\n]+")


def _voice_key(text: str) -> str:
    """Ignore ASR word breaks and punctuation only when matching spoken names."""
    normalized = unicodedata.normalize("NFKC", text).casefold()
    return "".join(_VOICE_PAUSES.sub("", normalized).split())


def _voice_aliases(value: object) -> tuple[str, ...]:
    items = [value] if isinstance(value, str) else value
    if not isinstance(items, list):
        return ()
    return tuple(
        dict.fromkeys(
            key
            for item in items
            if isinstance(item, str)
            for part in re.split(r"[、,，;；|\r\n]+", item)
            if (key := _voice_key(part))
        )
    )


class _SpokenNames:
    """Compare entire syllables at the start of a phrase, with an optional greeting."""

    def __init__(self, aliases: tuple[str, ...], *, fuzzy: bool = False):
        try:
            from pypinyin import lazy_pinyin
        except ImportError:
            logger.warning("[qq] 拼音唤醒需要安装 pypinyin，当前仅按语音别名原字匹配")
            self._encode = tuple
            self.pinyin_enabled = False
        else:
            self._encode = lazy_pinyin
            self.pinyin_enabled = True

        self.fuzzy_enabled = self.pinyin_enabled and fuzzy
        self._names: dict[int, set[tuple[str, ...]]] = {}
        self._fuzzy_names: dict[int, set[tuple[str, ...]]] = {}
        for alias in aliases:
            syllables = tuple(self._encode(alias))
            self._names.setdefault(len(alias), set()).add(syllables)
            if self.fuzzy_enabled:
                self._fuzzy_names.setdefault(len(alias), set()).add(self._fold_si_shi(syllables))

    @staticmethod
    def _fold_si_shi(syllables: tuple[str, ...]) -> tuple[str, ...]:
        return tuple("si" if syllable == "shi" else syllable for syllable in syllables)

    def matches(self, text: str) -> bool:
        # Keep phrase starts but tolerate ASR punctuation within a name, e.g. 艾，米 斯.
        phrases = [key for part in _VOICE_PAUSES.split(text) if (key := _voice_key(part))]
        spoken = "".join(phrases)
        phrase_ends = set(accumulate(map(len, phrases))) if self.fuzzy_enabled else set()
        offset = 0
        for phrase in phrases:
            for greeting in ("", "你好", "喂", "嗨", "嘿"):
                if not phrase.startswith(greeting):
                    continue
                start = offset + len(greeting)
                for length, names in self._names.items():
                    end = start + length
                    if end > len(spoken):
                        continue
                    candidate = spoken[start:end]
                    syllables = tuple(self._encode(candidate))
                    if syllables in names:
                        return True
                    # In “艾米是我的朋友”, 是 starts the predicate, not the end of a name.
                    if not self.fuzzy_enabled or (candidate.endswith("是") and end not in phrase_ends):
                        continue
                    if self._fold_si_shi(syllables) in self._fuzzy_names[length]:
                        return True
            offset += len(phrase)
        return False


def _voice_timeout(value: object, default: float) -> float:
    if isinstance(value, bool):
        return default
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return seconds if 0 < seconds < 60 else default


def _voice_record(segments: list, raw: str) -> dict | None:
    if not segments and isinstance(raw, str) and "[CQ:record" in raw:
        segments = _message_segments(raw, forwarded=True)
    return next((seg["data"] for seg in segments if seg.get("type") == "record"), None)


def _voice_result(result: object) -> dict:
    if not isinstance(result, dict) or result.get("status") != "ok" or result.get("retcode") != 0:
        return {}
    data = result.get("data")
    return data if isinstance(data, dict) else {}


async def _voice_audio(client, record: dict) -> bytes:
    # NapCat 4.18.6 indexes incoming voice clips by file name on this connection.
    # Never dereference a path, URL or inline audio supplied by the sender.
    file = record.get("file") or record.get("file_id")
    if not isinstance(file, str) or len(file) > 255:
        return b""
    if not re.fullmatch(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*", file):
        return b""
    size = str(record.get("file_size") or "")
    if size and (len(size) > 10 or not size.isdecimal() or int(size) > _MAX_VOICE_BYTES):
        return b""
    result = await client.call("get_record", {"file": file, "out_format": "mp3"})
    # file_size describes the original recording. Bound the converted MP3 separately.
    encoded = _voice_result(result).get("base64")
    if not isinstance(encoded, str) or not encoded or len(encoded) > _MAX_VOICE_BASE64:
        return b""
    audio = base64.b64decode(encoded, validate=True)
    if not 10 <= len(audio) <= _MAX_VOICE_BYTES:
        return b""
    if not (audio.startswith(b"ID3") or (audio[0] == 0xFF and audio[1] & 0xE0 == 0xE0)):
        return b""
    return audio


@dataclass(frozen=True)
class _ExternalVoiceSTT:
    url: str
    model: str
    api_key_env: str
    timeout: float

    @classmethod
    def from_config(cls, stt: object) -> Optional["_ExternalVoiceSTT"]:
        config = stt.get("external") if isinstance(stt, dict) else None
        if not isinstance(config, dict) or config.get("enabled") is not True:
            return None

        def setting(name: str) -> str:
            value = config.get(name)
            return value.strip() if isinstance(value, str) else ""

        base = setting("base_url").rstrip("/")
        model = setting("model")
        env = setting("api_key_env")
        try:
            url = urllib.parse.urlsplit(base)
            if (
                config.get("provider", "openai_compatible") == "openai_compatible"
                and url.scheme == "https"
                and url.hostname
                and url.port != 0
                and url.username is None
                and not re.search(r"[\s\\?#]", base)
                and model
                and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", env)
            ):
                return cls(
                    f"{base}/audio/transcriptions", model, env, _voice_timeout(config.get("timeout"), 15)
                )
        except ValueError:
            pass
        logger.warning("[qq] Invalid voice_stt.external configuration, external recognition disabled")
        return None

    async def transcribe(self, client, record: dict) -> str:
        import httpx

        key = os.getenv(self.api_key_env, "").strip()
        if not key:
            logger.debug("[qq] External voice API key unavailable")
            return ""
        # One deadline covers both conversion over OneBot and the HTTP exchange.
        async with asyncio.timeout(self.timeout):
            audio = await _voice_audio(client, record)
            if not audio:
                return ""
            async with (
                httpx.AsyncClient(timeout=self.timeout, follow_redirects=False, trust_env=False) as http,
                http.stream(
                    "POST",
                    self.url,
                    headers={"Authorization": f"Bearer {key}", "Accept-Encoding": "identity"},
                    data={"model": self.model, "response_format": "json"},
                    files={"file": ("voice.mp3", audio, "audio/mpeg")},
                ) as response,
            ):
                response.raise_for_status()
                if response.headers.get("content-encoding", "identity").lower() != "identity":
                    return ""
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(body) + len(chunk) > _MAX_STT_RESPONSE:
                        return ""
                    body.extend(chunk)
            result = json.loads(body)
            text = result.get("text") if isinstance(result, dict) else None
            return text.strip() if isinstance(text, str) else ""


def _extract_text_from_segments(segments: list[dict]) -> str:
    parts = []
    for seg in segments:
        if seg.get("type") == "text" and isinstance(seg.get("data", {}).get("text"), str):
            parts.append(seg["data"]["text"])
    return "".join(parts)

def _build_onebot_text(raw_message: str, segments: list[dict]) -> str:
    text = _extract_text_from_segments(segments)
    if text.strip():
        return text.strip()
    if raw_message:
        cleaned = re.sub(r"\[CQ:[^\]]+\]", "", raw_message).strip()
        if cleaned:
            return cleaned
    # 识别媒体/文件类型，给个有意义的标签而不是 [非文本消息]
    for seg in segments:
        seg_type = seg.get("type", "")
        if seg_type == "image":
            return "[图片]"
        if seg_type == "file":
            fname = seg.get("data", {}).get("file", "")
            return f"[文件: {fname}]" if fname else "[文件]"
        if seg_type == "record":
            return "[语音]"
        if seg_type == "video":
            return "[视频]"
        if seg_type in ("forward", "node"):
            return "[合并转发消息]"
    return "[非文本消息]"

def _extract_at_qq(segments: list[dict], bot_self_id: str) -> Optional[str]:
    for seg in segments:
        if seg.get("type") == "at":
            qq = seg.get("data", {}).get("qq", "")
            if str(qq) == bot_self_id:
                return str(qq)
    return None


# ── Helper class ────────────────────────────────────────────────────────────

class _OneBotWSClient:
    """Send OneBot API calls over the same WebSocket connection."""

    def __init__(self, http_api_url: str = "", access_token: str = "", *, max_size: int = 2**20):
        self.max_size = max_size
        self._ws: Optional[ClientConnection] = None
        self._pending: dict[str, asyncio.Future] = {}
        self._echo_counter: int = 0
        self._reverse_mode: bool = False
        self._http_api_url: str = http_api_url
        self._access_token: str = access_token
    
    def set_ws(self, ws: Optional[ClientConnection]):
        self._ws = ws
        if ws is None:
            # 当连接断开时，快速失败掉所有挂起的 API 请求，防止协程一直挂起到超时
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("WebSocket disconnected"))
            self._pending.clear()
    
    async def call(self, action: str, params: dict) -> dict:
        if not self._ws:
            return {"status": "failed", "msg": "WebSocket not connected"}
        
        self._echo_counter += 1
        echo = f"hermes_{self._echo_counter}_{int(time.time() * 1000)}"
        
        payload = json.dumps({
            "action": action,
            "params": params,
            "echo": echo,
        })
        
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[echo] = future
        
        try:
            await self._ws.send(payload)
            async with asyncio.timeout(60.0):
                return await future
        except TimeoutError:
            # In reverse WS mode, don't close the connection — let LLBot manage it.
            # Only close in forward WS mode to trigger reconnection.
            if self._ws and not self._reverse_mode:
                try:
                    await self._ws.close()
                except Exception:
                    pass
            return {"status": "failed", "msg": "API call timeout"}
        except websockets.exceptions.ConnectionClosed as e:
            # 捕获 websockets 专属的断连异常，防止向外抛出导致崩溃
            return {"status": "failed", "msg": f"WS connection closed: {e}"}
        except ConnectionError as e:
            return {"status": "failed", "msg": str(e)}
        finally:
            self._pending.pop(echo, None)
    
    def handle_response(self, data: dict):
        """Called when a response frame is received from WebSocket."""
        echo = data.get("echo")
        if echo and echo in self._pending:
            future = self._pending.pop(echo)
            if not future.done():
                future.set_result(data)

    async def send_private_msg(self, user_id: str, message: list) -> dict:
        return await self.call("send_private_msg", {"user_id": int(user_id), "message": message})

    async def send_group_msg(self, group_id: str, message: list) -> dict:
        return await self.call("send_group_msg", {"group_id": int(group_id), "message": message})

    async def send_msg(self, message_type: str, target_id: str, message: list) -> dict:
        return await self.call("send_msg", {"message_type": message_type, "target_id": int(target_id), "message": message})

    async def get_group_info(self, group_id: str) -> dict:
        return await self.call("get_group_info", {"group_id": int(group_id)})

    async def get_file(self, file_id: str) -> dict:
        return await self.call("get_file", {"file_id": file_id})

    async def get_group_file_url(self, group_id: str, file_id: str) -> dict:
        return await self.call("get_group_file_url", {"group_id": int(group_id), "file_id": file_id})

    async def get_private_file_url(self, file_id: str) -> dict:
        return await self.call("get_private_file_url", {"file_id": file_id})

    async def get_msg(self, message_id: str) -> dict:
        return await self.call("get_msg", {"message_id": int(message_id)})

    async def upload_group_file(self, group_id: str, file_path: str, file_name: str = "") -> dict:
        return await self.call("upload_group_file", {
            "group_id": int(group_id),
            "file": file_path,
            "name": file_name or os.path.basename(file_path),
        })

    async def upload_private_file(self, user_id: str, file_path: str, file_name: str = "") -> dict:
        return await self.call("upload_private_file", {
            "user_id": int(user_id),
            "file": file_path,
            "name": file_name or os.path.basename(file_path),
        })

    async def send_forward_msg(self, messages: list) -> dict:
        """Send a merged/forward message (合并转发)."""
        return await self.call("send_forward_msg", {"messages": messages})

    async def send_group_forward_msg(self, group_id: str, messages: list) -> dict:
        return await self.call("send_group_forward_msg", {"group_id": int(group_id), "messages": messages})

    async def send_private_forward_msg(self, user_id: str, messages: list) -> dict:
        return await self.call("send_private_forward_msg", {"user_id": int(user_id), "messages": messages})

    async def get_forward_msg(self, message_id: str) -> dict:
        """Get the content of a merged/forward message (合并转发消息).
        
        Returns a dict with the forward message content, or empty dict on error.
        """
        return await self.call("get_forward_msg", {"message_id": message_id})

    async def set_msg_emoji_like(self, message_id: str, emoji_id: int = 12) -> dict:
        """Send emoji reaction to a message. emoji_id 12 = 👍."""
        return await self.call("set_msg_emoji_like", {"message_id": int(message_id), "emoji_id": emoji_id, "set": True})

    async def friend_poke(self, user_id: str) -> dict:
        """Poke a friend (私聊搓一搓)."""
        return await self.call("friend_poke", {"user_id": int(user_id)})

    async def http_call(self, action: str, params: dict) -> dict:
        """Call OneBot API via HTTP — independent of WS, won't block anything."""
        if not self._http_api_url:
            return {"status": "failed", "msg": "HTTP API URL not configured for this client"}
        url = f"{self._http_api_url}/{action}"
        payload = json.dumps(params).encode()
        headers = {"Content-Type": "application/json"}
        if self._access_token:
            headers["Authorization"] = f"Bearer {self._access_token}"
        req = urllib.request.Request(url, data=payload, headers=headers)
        try:
            resp = await asyncio.to_thread(urllib.request.urlopen, req, timeout=30)
            return json.loads(resp.read().decode())
        except Exception as e:
            return {"status": "failed", "msg": str(e)}


class _OneBotWSServer:
    """WebSocket server for reverse WS mode — LLBot connects to us."""

    def __init__(self, ws_client: _OneBotWSClient, event_handler):
        self._ws_client = ws_client
        self._event_handler = event_handler
        self._server = None
        self._client_ws: Optional[ClientConnection] = None
        self._task: Optional[asyncio.Task] = None

    async def start(self, host: str, port: int, access_token: str = ""):
        self._access_token = access_token

        async def _handler(ws):
            # Auth check
            if self._access_token:
                request = getattr(ws, "request", ws)
                headers = getattr(request, "headers", None) or getattr(ws, "request_headers", {})
                token = headers.get("Authorization", "").removeprefix("Bearer ")
                if not token:
                    try:
                        from urllib.parse import parse_qs, urlparse
                        qs = parse_qs(urlparse(request.path).query)
                        token = (qs.get("access_token", [""])[0])
                    except Exception as e:
                        logger.debug("[qq] Reverse WS: Failed to parse token from query string: %s", e)
                if token != self._access_token:
                    await ws.close(1008, "auth failed")
                    return

            logger.info("[qq] Reverse WS client connected: %s", ws.remote_address)
            self._client_ws = ws
            self._ws_client.set_ws(ws)
            global _global_ws_clients
            # Register under connection name as fallback; bot_self_id is set when events arrive
            _global_ws_clients[str(id(self._ws_client))] = self._ws_client

            try:
                async for message in ws:
                    try:
                        data = json.loads(message)
                        post_type = data.get("post_type", "")
                        meta_type = data.get("meta_event_type", "")
                        logger.debug("[qq] Reverse WS recv: post_type=%s meta_type=%s action=%s",
                                     post_type, meta_type, data.get("action", ""))
                        if "echo" in data:
                            self._ws_client.handle_response(data)
                        elif post_type == "meta":
                            pass  # lifecycle/heartbeat — ignore
                        else:
                            await self._event_handler(data, self._ws_client)
                    except json.JSONDecodeError:
                        logger.debug("[qq] Reverse WS: non-JSON message: %s", message[:200])
                    except Exception as e:
                        logger.error("[qq] Reverse WS event error: %s", e, exc_info=True)
            except websockets.ConnectionClosed as e:
                logger.warning("[qq] Reverse WS connection closed: code=%s reason=%s", e.code, e.reason)
            except Exception as e:
                logger.error("[qq] Reverse WS handler error: %s", e, exc_info=True)
            finally:
                logger.info("[qq] Reverse WS client disconnected")
                # 只在当前连接是自己的时候才清空，防止旧连接断开时把新连接覆盖掉
                if self._client_ws is ws:
                    self._client_ws = None
                    self._ws_client.set_ws(None)

        self._server = await websockets.serve(_handler, host, port, max_size=self._ws_client.max_size)
        logger.info("[qq] Reverse WS server listening on ws://%s:%s", host, port)

    async def stop(self):
        if self._client_ws:
            try:
                await self._client_ws.close()
            except Exception:
                pass
        if self._server:
            self._server.close()
            await self._server.wait_closed()


class _ForwardReader:
    """Read one message's forwards, keeping their contents out of chat/command routing."""

    # Combined limits for all recursively expanded records in this message.
    MAX_DEPTH = 4
    MAX_RESOURCES = 16
    MAX_MEDIA = 8

    def __init__(self, client: _OneBotWSClient | None):
        self.client = client
        self.seen: set[str] = set()
        self.media: dict[str, str] = {}
        self.remaining_nodes = 300

    async def render(self, resource: str, nodes: list, previews: list, depth: int = 0) -> str:
        if depth >= self.MAX_DEPTH or not self.remaining_nodes:
            return "[合并转发消息（已截断）]"
        if resource:
            if resource in self.seen:
                return "[重复的合并转发消息]"
            if len(self.seen) >= self.MAX_RESOURCES:
                return "[合并转发消息（已截断）]"
            self.seen.add(resource)
        if not nodes:
            if not resource or not self.client:
                return "[合并转发消息（无法获取）]"
            try:
                result = await self.client.get_forward_msg(resource)
            except Exception as exc:
                logger.warning("[qq] get_forward_msg failed: %s", type(exc).__name__)
                return "[合并转发消息（获取失败）]"
            if not isinstance(result, dict) or result.get("status") != "ok" and result.get("retcode") != 0:
                logger.warning("[qq] get_forward_msg returned an error")
                return "[合并转发消息（获取失败）]"
            data = result.get("data")
            nodes = data.get("messages") if isinstance(data, dict) else data
        if not isinstance(nodes, list) or not nodes:
            return "[合并转发消息（空内容）]"

        lines = ["[合并转发消息]"]
        for position, node in enumerate(nodes):
            if not self.remaining_nodes:
                lines.append("[后续消息已截断]")
                break
            self.remaining_nodes -= 1
            if not isinstance(node, dict):
                continue
            if node.get("type") == "node":
                node = node.get("data")
                if not isinstance(node, dict):
                    continue
            sender = node.get("sender")
            nickname = sender.get("nickname") if isinstance(sender, dict) else None
            name = nickname or node.get("name") or node.get("nickname") or "未知用户"
            body = node.get("message") or node.get("content") or node.get("raw_message")
            if not body and "type" in node:
                body = [node]
            preview = previews[position] if position < len(previews) else None
            content = await self._node_text(_message_segments(body, forwarded=True), depth, preview)
            lines.append(f"[{name}]: {content}")
        return "\n".join(lines)

    async def _node_text(self, segments: list[dict], depth: int, preview) -> str:
        # NapCat's fallback for Ark histories can report a video or voice clip as
        # one image with an invalid photo URL. QQ's own preview retains its type.
        if len(segments) == 1 and segments[0].get("type") == "image" and isinstance(preview, dict):
            label = re.search(r"(?:^|[:：]\s*)\[(视频|语音)\]\s*$", str(preview.get("text", "")))
            if label:
                return f"[{label[1]}]（OneBot 未提供有效的{label[1]}地址）"
        parts = []
        labels = {"record": "[语音]", "file": "[文件]", "face": "[表情]", "at": "[@]"}
        for segment in segments:
            kind, data = segment.get("type"), segment["data"]
            nested = _forward_payload(segment)
            if nested is not None:
                parts.append(await self.render(*nested, depth=depth + 1))
            elif kind == "text" and isinstance(data.get("text"), str):
                parts.append(data["text"])
            elif kind in ("image", "video"):
                parts.append(self._media_label(kind, data))
            elif isinstance(kind, str) and kind in labels:
                parts.append(labels[kind])
        return "".join(parts).strip() or "[非文本消息]"

    def _media_label(self, kind: str, data: dict) -> str:
        # Never hand a forwarded local path or file ID to the adapter's direct file reader.
        label = "视频" if kind == "video" else "图片"
        url = data.get("url") or data.get("file")
        if not isinstance(url, str) or not url.startswith(("https://", "http://")):
            return f"[{label}]"
        if url in self.media:
            return f"[{label}]"
        if len(self.media) >= self.MAX_MEDIA:
            return f"[{label}（已省略）]"
        size = str(data.get("file_size", ""))
        limit = (100 if kind == "video" else 10) * 1024 * 1024
        if size.isdecimal() and (len(size) > 10 or int(size) > limit):
            return f"[{label}（过大）]"
        if kind == "video":
            self.media[url] = ".mp4"
        else:
            ext = os.path.splitext(str(data.get("file") or url).partition("?")[0])[1].lower()
            self.media[url] = ext if ext in (".png", ".jpg", ".jpeg", ".gif", ".webp") else ".jpg"
        return f"[{label}]"

    @staticmethod
    async def _cache_video(url: str) -> str:
        from gateway.platforms.base import _cache_media_from_url, cache_video_from_bytes

        def save_mp4(content, ext):
            if len(content) > 100 * 1024 * 1024 or content[4:8] != b"ftyp":
                raise ValueError("Invalid or oversized forwarded video")
            return cache_video_from_bytes(content, ext=ext)

        return await _cache_media_from_url(
            url, ".mp4", 0, media_type="video", accept="video/*", cache_fn=save_mp4, log_label="QQ video"
        )

    async def download_media(self) -> list[str]:
        async def download(url, ext):
            try:
                # The gateway checks the URL, each redirect and the inbound body limit.
                async with asyncio.timeout(60 if ext == ".mp4" else 15):
                    if ext == ".mp4":
                        return await self._cache_video(url)
                    return await cache_image_from_url(url, ext=ext, retries=0)
            except Exception as exc:
                logger.warning("[qq] Forward media unavailable: %s", type(exc).__name__)
                return None

        paths = await asyncio.gather(*(download(url, ext) for url, ext in self.media.items()))
        return [path for path in paths if path]


# ── Main adapter ────────────────────────────────────────────────────────────


class QQAdapter(BasePlatformAdapter):
    """QQ platform adapter via OneBot v11 protocol."""

    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform("qqonebot"))
        extra = config.extra or {}
        self._voice_wake_enabled = extra.get("voice_wake_enabled") is True
        self._voice_aliases = _voice_aliases(extra.get("voice_wake_aliases"))
        self._spoken_names = (
            _SpokenNames(self._voice_aliases, fuzzy=extra.get("voice_wake_fuzzy") is True)
            if self._voice_wake_enabled and self._voice_aliases and extra.get("voice_wake_pinyin") is True
            else None
        )
        self._voice_timeout = _voice_timeout(extra.get("voice_wake_timeout"), 10.0)
        self._external_stt = (
            _ExternalVoiceSTT.from_config(extra.get("voice_stt")) if self._voice_wake_enabled else None
        )

        # Parse connections: new multi-connection format or fallback to flat config
        raw_connections = extra.get("connections")
        if raw_connections and isinstance(raw_connections, list):
            self._connections: list[dict] = []
            for conn in raw_connections:
                if not isinstance(conn, dict):
                    continue
                name = conn.get("name") or f"conn-{len(self._connections)}"
                self._connections.append({**conn, "name": name})
        else:
            # Backward compat: build single connection from flat config
            conn = {
                "name": "default",
                "ws_host": extra.get("ws_host", "127.0.0.1"),
                "ws_port": int(extra.get("ws_port", 3001)),
                "ws_path": extra.get("ws_path", "/"),
                "access_token": extra.get("access_token", "") or os.getenv("QQ_ACCESS_TOKEN", ""),
                "http_api_url": extra.get("http_api_url", "") or os.getenv("QQ_HTTP_API_URL", ""),
                "reverse_mode": extra.get("reverse_mode", False) or os.getenv("QQ_REVERSE_MODE", "").lower() == "true",
                "reverse_host": extra.get("reverse_host", "0.0.0.0"),
                "reverse_port": int(extra.get("reverse_port", 6700)),
                "bot_self_id": extra.get("bot_self_id", "") or os.getenv("QQ_BOT_SELF_ID", ""),
            }
            # Apply env overrides
            ws_url_override = os.getenv("QQ_WS_URL", "")
            if ws_url_override:
                conn["ws_url_override"] = ws_url_override
            self._connections = [conn]

        # Create per-connection _OneBotWSClient instances
        # key = connection name, value = _OneBotWSClient
        self._ws_clients: dict[str, _OneBotWSClient] = {}
        # key = bot_self_id (populated when events arrive), value = _OneBotWSClient
        self._bot_clients: dict[str, _OneBotWSClient] = {}
        # WS servers for reverse mode (list of _OneBotWSServer)
        self._ws_servers: list[_OneBotWSServer] = []
        # WS tasks for forward mode (list of asyncio.Task)
        self._ws_tasks: list[asyncio.Task] = []

        for conn_cfg in self._connections:
            conn_name = conn_cfg["name"]
            http_url = conn_cfg.get("http_api_url", "")
            token = conn_cfg.get("access_token", "")
            # A converted recording plus its JSON envelope can exceed the 1 MiB WS default.
            max_size = _MAX_VOICE_BASE64 + 64 * 1024 if self._external_stt else 2**20
            client = _OneBotWSClient(http_api_url=http_url, access_token=token, max_size=max_size)
            client._reverse_mode = conn_cfg.get("reverse_mode", False)
            self._ws_clients[conn_name] = client
            # Pre-register bot_self_id if configured
            bot_sid = str(conn_cfg.get("bot_self_id") or "")
            if bot_sid:
                self._bot_clients[bot_sid] = client

        # Backward compat: self._ws_client points to first client (for any legacy code paths)
        self._ws_client = next(iter(self._ws_clients.values()), None) if self._ws_clients else None

        # Legacy attrs for backward compat with any code referencing self._http_api_url etc.
        # In multi-connection mode these come from the first connection.
        first_conn = self._connections[0] if self._connections else {}
        self._http_api_url: str = first_conn.get("http_api_url", "") or os.getenv("QQ_HTTP_API_URL", "")
        self._access_token: str = first_conn.get("access_token", "") or os.getenv("QQ_ACCESS_TOKEN", "")
        # bot_self_id is per-event in multi-connection mode; this is a legacy fallback
        self._bot_self_id = str(first_conn.get("bot_self_id") or os.getenv("QQ_BOT_SELF_ID", ""))

        # Internal state
        self._ws: Optional[ClientConnection] = None
        self._dedup = MessageDeduplicator(max_size=2000)
        self._delivery_info = _SimpleLRU(max_size=2000)
        self._background_tasks: set[asyncio.Task] = set()
        self._reconnect_delay: float = 1.0
        self._max_reconnect_delay: float = 60.0

        # Caches
        self._group_name_cache = _SimpleLRU(max_size=500)
        self._nickname_cache = _SimpleLRU(max_size=5000)

        # Show QQ ID in user_name
        self._show_qq_id: bool = extra.get("show_qq_id", False)

        # Keyword trigger patterns for group chats (like Telegram mention_patterns)
        self._mention_patterns: list[re.Pattern] = self._compile_mention_patterns(extra)

        # User allowlist — if set, only these QQ IDs trigger reactions & processing
        raw_allow = extra.get("allowed_qq_ids", "") or os.getenv("QQ_ONEBOT_ALLOWED_USERS", "")
        self._allow_from: frozenset[str] = frozenset(
            p.strip() for p in str(raw_allow).split(",") if p.strip()
        )

        # User blacklist — read from file, hot-reload without restart
        raw_bl = extra.get("blacklist_file", "") or os.getenv("QQ_ONEBOT_BLACKLIST_FILE", "")
        self._blacklist_file: str = os.path.expanduser(raw_bl) if raw_bl else ""

        # User isolation — each user gets their own session in group chats (default off)
        self._user_isolation: bool = extra.get("user_isolation", False)

        # /approve /deny command whitelist — comma-separated QQ IDs (empty = allow all)
        raw_cmd_allow = extra.get("approve_deny_whitelist", "") or os.getenv("QQ_APPROVE_DENY_WHITELIST", "")
        self._approve_deny_whitelist: frozenset[str] = frozenset(
            p.strip() for p in str(raw_cmd_allow).split(",") if p.strip()
        )

        if self._voice_wake_enabled:
            logger.info(
                "[qq] 群语音唤醒已启用，拼音匹配=%s，模糊音匹配=%s，外部转写=%s，已配置白名单=%s",
                self._spoken_names is not None and self._spoken_names.pinyin_enabled,
                self._spoken_names is not None and self._spoken_names.fuzzy_enabled,
                self._external_stt is not None,
                bool(self._allow_from),
            )

    def _compile_mention_patterns(self, extra: dict) -> list[re.Pattern]:
        """Compile regex wake-word patterns for group triggers."""
        patterns = extra.get("mention_patterns")
        if patterns is None:
            raw = os.getenv("QQ_MENTION_PATTERNS", "").strip()
            if raw:
                patterns = [p.strip() for p in raw.split(",") if p.strip()]
            else:
                return []
        if isinstance(patterns, str):
            patterns = [patterns]
        if not isinstance(patterns, list):
            logger.warning("[qq] mention_patterns must be a list or string; got %s", type(patterns).__name__)
            return []
        compiled = []
        for p in patterns:
            if not isinstance(p, str) or not p:
                continue
            try:
                compiled.append(re.compile(p, re.IGNORECASE))
            except re.error as e:
                logger.warning("[qq] Invalid mention_pattern %r: %s", p, e)
        return compiled

    def _text_matches_keywords(self, text: str) -> bool:
        """Check if text matches any configured keyword pattern."""
        if not self._mention_patterns or not text:
            return False
        for pattern in self._mention_patterns:
            if pattern.search(text):
                return True
        return False

    def _voice_matches(self, text: str) -> bool:
        if not text or text.lstrip().startswith("/"):
            return False
        if self._text_matches_keywords(text):
            return True
        spoken = _voice_key(text)
        if spoken and self._text_matches_keywords(spoken):
            return True
        if self._spoken_names:
            return self._spoken_names.matches(text)
        return any(alias in spoken for alias in self._voice_aliases)

    async def _native_voice_text(self, client, message_id: str) -> str:
        async with asyncio.timeout(self._voice_timeout):
            result = await client.call("fetch_ptt_text", {"message_id": message_id})
        text = _voice_result(result).get("text")
        return text.strip() if isinstance(text, str) else ""

    async def _voice_wake_text(self, client, message_id: str, record: dict) -> str:
        """Race enabled recognizers. Only the message handler can dispatch the winning text."""
        tasks = [asyncio.create_task(self._native_voice_text(client, message_id))]
        if self._external_stt:
            tasks.append(asyncio.create_task(self._external_stt.transcribe(client, record)))
        try:
            for finished in asyncio.as_completed(tasks):
                try:
                    text = await finished
                except Exception as exc:
                    logger.debug("[qq] Voice recognition failed (%s)", type(exc).__name__)
                    continue
                if self._voice_matches(text):
                    return text
            return ""
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _is_user_allowed(self, user_id: str) -> bool:
        """Check whether a QQ user is in the allowlist. Empty list = allow all."""
        if not self._allow_from:
            return True
        return user_id in self._allow_from

    def _load_blacklist(self) -> set[str]:
        """Load blacklist from file. Returns empty set if file doesn't exist."""
        if not self._blacklist_file:
            return set()
        try:
            with open(self._blacklist_file, encoding="utf-8") as f:
                blocked = {line.split("#", 1)[0].strip() for line in f if line.strip() and not line.strip().startswith("#")}
                return blocked
        except FileNotFoundError:
            logger.warning("[qq] Blacklist file not found: %s", self._blacklist_file)
            return set()
        except Exception as e:
            logger.error("[qq] Error reading blacklist: %s", e)
            return set()

    def _is_user_blocked(self, user_id: str) -> bool:
        """Check whether a QQ user is in the blacklist file."""
        blocked = self._load_blacklist()
        is_blocked = user_id in blocked
        if is_blocked:
            logger.info("[qq] User %s is BLOCKED by blacklist", user_id)
        return is_blocked

    # ── Connection lifecycle ────────────────────────────────────────────

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if hasattr(self, "_wire_plugin_handlers"):
            self._wire_plugin_handlers(self._ws_clients)
        for conn_cfg in self._connections:
            conn_name = conn_cfg["name"]
            client = self._ws_clients[conn_name]
            access_token = conn_cfg.get("access_token", "")
            reverse_mode = conn_cfg.get("reverse_mode", False)

            if reverse_mode:
                # 反向 WS 模式：起 server 等 LLBot 连上来
                rev_host = conn_cfg.get("reverse_host", "0.0.0.0")
                rev_port = int(conn_cfg.get("reverse_port", 6700))
                ws_server = _OneBotWSServer(client, self._handle_ws_event)
                await ws_server.start(rev_host, rev_port, access_token)
                self._ws_servers.append(ws_server)
                logger.info("[qq] Connection '%s': Reverse WS mode on port %s", conn_name, rev_port)
            else:
                # 正向 WS 模式：连 LLBot
                ws_task = asyncio.create_task(self._ws_loop(conn_cfg, client))
                self._ws_tasks.append(ws_task)
                ws_url = conn_cfg.get("ws_url_override", "")
                if not ws_url:
                    ws_host = conn_cfg.get("ws_host", "127.0.0.1")
                    ws_port = int(conn_cfg.get("ws_port", 3001))
                    ws_path = conn_cfg.get("ws_path", "/")
                    ws_url = f"ws://{ws_host}:{ws_port}{ws_path}"
                logger.info("[qq] Connection '%s': Connecting to %s", conn_name, ws_url)

        self._mark_connected()
        return True

    async def _http_call(self, action: str, params: dict) -> dict:
        """Call OneBot API via HTTP — deprecated, use ws_client.http_call() instead."""
        if self._ws_client:
            return await self._ws_client.http_call(action, params)
        return {"status": "failed", "msg": "No WS client available"}

    async def disconnect(self):
        # Stop all reverse WS servers
        for ws_server in self._ws_servers:
            await ws_server.stop()
        self._ws_servers.clear()
        # Cancel all forward WS tasks
        for ws_task in self._ws_tasks:
            ws_task.cancel()
            try:
                await ws_task
            except asyncio.CancelledError:
                pass
        self._ws_tasks.clear()
        # Clear all WS clients
        for client in self._ws_clients.values():
            client.set_ws(None)
        global _global_ws_clients
        _global_ws_clients.clear()
        self._ws = None
        
        # 优雅地取消所有后台任务并等待其妥善清理
        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)
        self._background_tasks.clear()

    # ── WebSocket loop ──────────────────────────────────────────────────

    async def _ws_loop(self, conn_cfg: dict, client: "_OneBotWSClient"):
        """Main WebSocket connection loop with auto-reconnect for a single connection."""
        conn_name = conn_cfg.get("name", "default")
        access_token = conn_cfg.get("access_token", "")
        ws_url = conn_cfg.get("ws_url_override", "")
        if not ws_url:
            ws_host = conn_cfg.get("ws_host", "127.0.0.1")
            ws_port = int(conn_cfg.get("ws_port", 3001))
            ws_path = conn_cfg.get("ws_path", "/")
            ws_url = f"ws://{ws_host}:{ws_port}{ws_path}"

        while True:
            try:
                headers = {}
                if access_token:
                    headers["Authorization"] = f"Bearer {access_token}"

                async with websockets.connect(
                    ws_url,
                    additional_headers=headers,
                    ping_interval=30,
                    ping_timeout=10,
                    max_size=client.max_size,
                ) as ws:
                    self._ws = ws
                    client.set_ws(ws)
                    global _global_ws_clients
                    # Register under connection name (bot_self_id is added when events arrive)
                    _global_ws_clients[conn_name] = client
                    # If bot_self_id is pre-configured, register under it too
                    bot_sid = str(conn_cfg.get("bot_self_id") or "")
                    if bot_sid:
                        _global_ws_clients[bot_sid] = client
                        self._bot_clients[bot_sid] = client
                    self._reconnect_delay = 1.0
                    logger.info("[qq] Connection '%s': WebSocket connected to %s", conn_name, ws_url)

                    async for message in ws:
                        try:
                            data = json.loads(message)
                            # Check if it's a response frame (has echo)
                            if "echo" in data:
                                client.handle_response(data)
                            else:
                                # Register bot_self_id from event data
                                event_self_id = str(data.get("self_id", ""))
                                if event_self_id and event_self_id not in self._bot_clients:
                                    self._bot_clients[event_self_id] = client
                                    _global_ws_clients[event_self_id] = client
                                    logger.info("[qq] Connection '%s': registered bot_self_id=%s", conn_name, event_self_id)
                                await self._handle_ws_event(data, client)
                        except json.JSONDecodeError:
                            logger.debug("[qq] Invalid JSON from WebSocket")
                        except Exception as e:
                            logger.error("[qq] Error handling WS event: %s", e)

            except asyncio.CancelledError:
                logger.info("[qq] Connection '%s': WebSocket loop cancelled", conn_name)
                break
            except websockets.exceptions.ConnectionClosed as e:
                logger.warning("[qq] Connection '%s': WebSocket closed: %s", conn_name, e)
            except ConnectionRefusedError:
                logger.warning("[qq] Connection '%s': WebSocket connection refused at %s", conn_name, ws_url)
            except Exception as e:
                logger.error("[qq] Connection '%s': WebSocket error: %s", conn_name, e)

            client.set_ws(None)

            # Reconnect with exponential backoff
            logger.info("[qq] Connection '%s': Reconnecting in %.1fs...", conn_name, self._reconnect_delay)
            try:
                await asyncio.sleep(self._reconnect_delay)
            except asyncio.CancelledError:
                break
            self._reconnect_delay = min(self._reconnect_delay * 2, self._max_reconnect_delay)

    # ── Event handling ──────────────────────────────────────────────────

    async def _handle_ws_event(self, data: dict, client: Optional["_OneBotWSClient"] = None):
        """Handle incoming WebSocket event from OneBot."""
        post_type = data.get("post_type", "")

        # Update bot self_id if present
        bot_self_id = str(data.get("self_id", ""))
        if bot_self_id:
            self._bot_self_id = bot_self_id
            if client and bot_self_id not in self._bot_clients:
                self._bot_clients[bot_self_id] = client

        if post_type == "message":
            # 后台处理，不阻塞 WS 接收循环
            task = asyncio.create_task(self._handle_message_event(data, client))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
        elif post_type == "notice":
            task = asyncio.create_task(self._handle_notice_event(data, client))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

    async def _handle_notice_event(self, data: dict, client: Optional["_OneBotWSClient"] = None):
        """Handle OneBot notice events.

        NapCat sends QQ poke as post_type=notice, notice_type=notify,
        sub_type=poke.  Treat poking the bot as approving the oldest pending
        dangerous-command approval for the same QQ session, guarded by the
        same approve/deny whitelist.
        """
        notice_type = str(data.get("notice_type", ""))
        sub_type = str(data.get("sub_type", ""))
        if notice_type != "notify" or sub_type != "poke":
            return

        user_id = str(data.get("user_id", ""))
        target_id = str(data.get("target_id", ""))
        group_id = str(data.get("group_id", ""))
        if not user_id:
            return

        # Use per-event self_id for poke target check (supports multi-bot)
        event_self_id = str(data.get("self_id", ""))

        # Only a poke aimed at the bot counts as approval.
        # Use per-event self_id if available (multi-bot), fall back to legacy self._bot_self_id
        check_self_id = event_self_id or self._bot_self_id
        if check_self_id and target_id and target_id != check_self_id:
            logger.debug("[qq] poke ignored: target=%s bot=%s user=%s group=%s", target_id, check_self_id, user_id, group_id)
            return

        if self._is_user_blocked(user_id):
            return
        if not self._is_user_allowed(user_id):
            return
        if self._approve_deny_whitelist and user_id not in self._approve_deny_whitelist:
            logger.info("[qq] User %s poke-approval denied (not in approve_deny_whitelist)", user_id)
            return

        try:
            from tools.approval import has_blocking_approval, resolve_gateway_approval
            from tools import approval as _approval_mod
        except Exception as e:
            logger.warning("[qq] poke-approval unavailable: %s", e)
            return

        candidate_keys: list[str] = []
        if group_id:
            if self._user_isolation:
                candidate_keys.append(f"agent:main:qqonebot:group:qq_group_{group_id}_{user_id}:{group_id}")
            candidate_keys.append(f"agent:main:qqonebot:group:qq_group_{group_id}:{group_id}")
            candidate_keys.append(f"agent:main:qqonebot:group:qq_group_{group_id}_{user_id}")
            candidate_keys.append(f"agent:main:qqonebot:group:qq_group_{group_id}")
        candidate_keys.append(f"agent:main:qqonebot:dm:qq_{user_id}")

        gateway_queues = getattr(_approval_mod, "_gateway_queues", {})
        pending_lengths = {key: len(value) for key, value in gateway_queues.items()}
        candidate_keys = list(dict.fromkeys(candidate_keys))

        for session_key in candidate_keys:
            queue_len = pending_lengths.get(session_key, 0)
            if queue_len:
                count = resolve_gateway_approval(session_key, "once", resolve_all=False)
                if count:
                    logger.info("[qq] poke-approved %d dangerous command(s): user=%s group=%s session=%s", count, user_id, group_id, session_key)
                    task = asyncio.create_task(self._send_poke_feedback_bg(user_id, group_id, success=True, count=count, client=client))
                    self._background_tasks.add(task)
                    task.add_done_callback(self._background_tasks.discard)
                    return
                logger.warning("[qq] poke-approval queue existed but resolve returned 0: session=%s queue_len=%s", session_key, queue_len)

        # Fallback to the public predicate for compatibility with future approval internals.
        for session_key in candidate_keys:
            if has_blocking_approval(session_key):
                count = resolve_gateway_approval(session_key, "once", resolve_all=False)
                if count:
                    logger.info("[qq] poke-approved %d dangerous command(s): user=%s group=%s session=%s", count, user_id, group_id, session_key)
                    task = asyncio.create_task(self._send_poke_feedback_bg(user_id, group_id, success=True, count=count, client=client))
                    self._background_tasks.add(task)
                    task.add_done_callback(self._background_tasks.discard)
                    return

        logger.info("[qq] poke received but no pending approval matched: user=%s group=%s pending_lengths=%s candidates=%s", user_id, group_id, pending_lengths, candidate_keys)
        task = asyncio.create_task(self._send_poke_feedback_bg(user_id, group_id, success=False, count=0, client=client))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _group_chat_id(self, group_id: str, user_id: str) -> str:
        if self._user_isolation:
            return f"qq_group_{group_id}_{user_id}"
        return f"qq_group_{group_id}"

    # hermes-video registers its local URL extractor when the plugin is active.
    group_video_links = None

    async def _publish_group_share(self, message, group_id: str, user_id: str, message_id: str, client):
        """Publish passive shares through Hermes authorization, outside the chat session."""
        handler = getattr(self, "_platform_event_handler", None)
        if handler is None or not group_id.isdecimal() or not user_id.isdecimal():
            return
        if isinstance(message, list):
            message = [s for s in message if s.get("type") in ("text", "json", "xml", "share", "markdown", "music")]
            if not any(s["type"] != "text" or "://" in s["data"].get("text", "") for s in message):
                return
        elif "://" not in message and not re.search(r"\[CQ:(?:json|xml|share|markdown|music),", message):
            return

        # Outside the chat allowlist, publish only supported video URLs, never the raw text or card.
        if not self._is_user_allowed(user_id):
            if self.group_video_links is None:
                return
            urls = self.group_video_links(group_id, message)
            if not urls:
                return
            message = "\n".join(urls)

        # Do not guess another bot when several connections can see the same group.
        if client is None and len(self._ws_clients) == 1:
            client = self._ws_client
        connection = next((name for name, ws in self._ws_clients.items() if ws is client), None)
        if connection is None:
            return
        source = self.build_source(
            chat_id=self._group_chat_id(group_id, user_id), chat_type="group", thread_id=group_id,
            user_id=user_id, message_id=message_id or None,
        )
        if source.is_bot:
            return
        await handler({
            "platform": "qqonebot", "event_type": "group_share",
            "payload": {"group_id": group_id, "message_id": message_id, "message": message,
                        "connection": connection},
        }, source)

    async def _handle_message_event(self, data: dict, client: Optional["_OneBotWSClient"] = None):
        message_type = data.get("message_type", "")
        user_id = str(data.get("user_id", ""))
        raw_message = data.get("raw_message") or ""
        message_id = str(data["message_id"]) if data.get("message_id") is not None else ""
        group_id = str(data.get("group_id", "")) if message_type == "group" else ""
        sender = data.get("sender") or {}
        nickname = sender.get("nickname", "") or user_id

        # Per-event bot self_id (supports multi-bot)
        event_self_id = str(data.get("self_id", ""))
        incoming_client = client or self._bot_clients.get(event_self_id)
        if not client:
            # Fallback: try to find client by event self_id or use first available
            if event_self_id and event_self_id in self._bot_clients:
                client = self._bot_clients[event_self_id]
            elif self._bot_clients:
                client = next(iter(self._bot_clients.values()))
            else:
                client = self._ws_client

        # OneBot v11 supports both array messages and CQ strings.
        message = data.get("message")
        message_segments = []
        if isinstance(message, list):
            message_segments = _message_segments(message)
        elif isinstance(message, str) and not raw_message:
            raw_message = message

        # Deduplication
        chat = f"group:{group_id}" if message_type == "group" else f"private:{user_id}"
        identity = message_id or f"{user_id}:{hash(raw_message or str(message_segments))}"
        dedup_key = f"qq:{event_self_id}:{chat}:{identity}"
        if self._dedup.is_duplicate(dedup_key):
            return

        # Self-messages filter — use per-event self_id for multi-bot support
        check_self_id = event_self_id or self._bot_self_id
        if check_self_id and user_id == check_self_id:
            return

        # User blacklist filter (hot-reload from file)
        if self._is_user_blocked(user_id):
            return

        voice_text = ""
        # @Mention detection in groups (early filter)
        if message_type == "group":
            has_at = _extract_at_qq(message_segments, check_self_id)
            if not message_segments and check_self_id:
                has_at = re.search(
                    rf"\[CQ:at,(?:[^,\]]+,)*qq={re.escape(str(check_self_id))}(?=,|\])", raw_message
                )
            text_before_at = _build_onebot_text(raw_message, message_segments)
            has_keyword = self._text_matches_keywords(text_before_at)
            if not has_at and not has_keyword:
                if (
                    self._voice_wake_enabled
                    and (self._mention_patterns or self._voice_aliases)
                    and self._allow_from
                    and self._is_user_allowed(user_id)
                    and event_self_id.isdecimal()
                    and group_id.isdecimal()
                    and re.fullmatch(r"-?[0-9]+", message_id)
                    and incoming_client in self._ws_clients.values()
                    and self._bot_clients.get(event_self_id, incoming_client) is incoming_client
                ):
                    record = _voice_record(
                        message_segments, message if isinstance(message, str) and message else raw_message
                    )
                    if record is not None:
                        voice_text = await self._voice_wake_text(incoming_client, message_id, record)
                if not voice_text:
                    await self._publish_group_share(
                        message_segments or raw_message, group_id, user_id, message_id, incoming_client
                    )
                    return

        # Chats, commands and private messages still require the QQ allowlist.
        if not self._is_user_allowed(user_id):
            return

        # /approve /deny command whitelist — restrict to specified users only
        cmd_text = _build_onebot_text(raw_message, message_segments).strip()
        if cmd_text.startswith(("/approve", "/deny")):
            if self._approve_deny_whitelist and user_id not in self._approve_deny_whitelist:
                logger.info("[qq] User %s denied %s (not in approve_deny_whitelist)", user_id, cmd_text.split()[0])
                return


        if nickname:
            self._nickname_cache.set(user_id, nickname)

        # Optionally append QQ ID to nickname for LLM visibility
        display_name = f"{nickname}({user_id})" if self._show_qq_id and nickname != user_id else nickname

        # Resolve Chat Info
        if message_type == "group":
            chat_id = self._group_chat_id(group_id, user_id)
            if self._user_isolation:
                chat_name = f"{self._group_name_cache.get(group_id, f'QQ群{group_id}')}·{display_name}"
            else:
                chat_name = self._group_name_cache.get(group_id, f"QQ群{group_id}")
            if group_id not in self._group_name_cache:
                task = asyncio.create_task(self._resolve_group_name(group_id, client=client))
                self._background_tasks.add(task)
                task.add_done_callback(self._background_tasks.discard)
        else:
            chat_id = f"qq_{user_id}"
            chat_name = nickname or f"QQ用户{user_id}"

        source = self.build_source(
            chat_id=chat_id, chat_name=chat_name, user_id=user_id, user_name=display_name,
            chat_type="group" if message_type == "group" else "dm",
            thread_id=group_id if message_type == "group" else None,
        )

        # Resolve chat history only after the original sender, trigger and command checks.
        if not message_segments and "[CQ:" in raw_message:
            message_segments = _message_segments(raw_message)
        if voice_text:
            text, media_urls, media_types = voice_text, [], []
        else:
            text, media_urls, media_types = await self._parse_content(
                raw_message, message_segments, group_id, client
            )
        reply_to_id, reply_to_text, rep_urls, rep_types = await self._parse_reply_message(
            message_segments, group_id, client
        )
        if reply_to_id:
            media_urls.extend(rep_urls)
            media_types.extend(rep_types)

        # 4. 如果包含纯文本文件附件，将其内容注入到文本中
        text = self._inject_file_content(text, media_urls, media_types)

        # 5. 生成兜底文本
        if not text.strip() and media_urls:
            if any(t.startswith("image/") for t in media_types): text = "[图片]"
            elif any(t.startswith("audio/") for t in media_types): text = "[语音]"
            else: text = "[文件]"

        if not text.strip():
            return

        # 6. 推断消息类型
        msg_type = MessageType.TEXT
        if media_types:
            if any(t.startswith(("application/", "text/")) for t in media_types): msg_type = MessageType.DOCUMENT
            elif any(t.startswith("audio/") for t in media_types): msg_type = MessageType.AUDIO
            elif any(t.startswith("image/") for t in media_types): msg_type = MessageType.PHOTO
            elif any(t.startswith("video/") for t in media_types): msg_type = MessageType.VIDEO

        # 7. 记录发送上下文并分发事件
        self._delivery_info.set(chat_id, {
            "message_type": message_type,
            "target_id": group_id if message_type == "group" else user_id,
            "reply_to": message_id,
            "group_id": group_id,
            "user_id": user_id,
            "bot_self_id": str(data.get("self_id", "")),
        })

        event = MessageEvent(
            message_type=msg_type, text=text, source=source, raw_message=data,
            message_id=message_id or None, media_urls=media_urls, media_types=media_types,
            reply_to_message_id=reply_to_id, reply_to_text=reply_to_text,
        )
        if voice_text and hasattr(event, "allow_gateway_control"):
            event.allow_gateway_control = False

        if message_id:
            try:
                if message_type == "group":
                    # 群聊：表情回应
                    emoji_id = random.choice(LIKE_EMOJI_IDS)
                    task = asyncio.create_task(self._emoji_like_bg(message_id, emoji_id, client=client))
                else:
                    # 私聊：搓一搓
                    task = asyncio.create_task(self._friend_poke_bg(user_id, client=client))
                self._background_tasks.add(task)
                task.add_done_callback(self._background_tasks.discard)
            except Exception as e:
                logger.debug("[qq] Failed to trigger background reaction task: %s", e)

        await self.handle_message(event)

    async def _parse_media_segments(self, message_segments: list[dict], group_id: str = "", client: Optional["_OneBotWSClient"] = None) -> tuple[list[str], list[str]]:
        """提取消息段中的所有媒体附件，并下载到本地"""
        media_urls = []
        media_types = []
        
        for seg in message_segments:
            seg_type = seg.get("type")
            data_block = seg.get("data", {})
            url = data_block.get("url", "") or data_block.get("file", "")

            local_path = None
            default_mime = "application/octet-stream"

            if seg_type == "image" and url:
                local_path = await self._download_media(url, "image")
                default_mime = "image/jpeg"
            elif seg_type == "record" and url:
                local_path = await self._download_media(url, "audio")
                default_mime = "audio/ogg"
            elif seg_type == "video":
                if url and url.startswith("file://"):
                    local_path = urllib.parse.urlparse(url).path
                elif url and url.startswith(("http://", "https://")):
                    local_path = await self._download_media(url, "video")
                else:
                    # 兜底：用 file_id 或 file 字段调 get_file
                    local_path = None
                    ws_client = client or self._ws_client
                    for candidate in [data_block.get("file_id", ""), data_block.get("file", "")]:
                        if not candidate:
                            continue
                        try:
                            if ws_client and ws_client._http_api_url:
                                file_info = await ws_client.http_call("get_file", {"file_id": candidate})
                            elif ws_client:
                                file_info = await ws_client.get_file(candidate)
                            else:
                                continue
                            if file_info.get("status") == "ok":
                                fp = file_info.get("data", {}).get("file", "")
                                if fp and os.path.isfile(fp):
                                    local_path = fp
                                    break
                        except Exception as e:
                            logger.debug("[qq] get_file failed candidate=%s: %s", candidate, e)
                if local_path and (not os.path.isabs(local_path) or not os.path.isfile(local_path)):
                    local_path = None
                default_mime = "video/mp4"
            elif seg_type == "file":
                local_path = data_block.get("path", "")
                if local_path and os.path.isfile(local_path):
                    pass  # 直接用
                elif url and url.startswith("file://"):
                    local_path = urllib.parse.urlparse(url).path
                elif url and url.startswith(("http://", "https://")):
                    local_path = await self._download_media(url, "file")
                else:
                    # NapCat 4.17 的 file 段 url/path 均为空，只给 file_id。
                    # 主动调 get_group_file_url / get_private_file_url 取 ftn 直链再下载。
                    # （get_file 在 NapCat 4.17 上不响应，故不再依赖它）
                    local_path = None
                    fid = data_block.get("file_id", "")
                    dl_url = ""
                    if fid:
                        try:
                            ws_client = client or self._ws_client
                            if ws_client:
                                if group_id:
                                    info = await ws_client.get_group_file_url(group_id, fid)
                                else:
                                    info = await ws_client.get_private_file_url(fid)
                                if info.get("status") == "ok":
                                    dl_url = info.get("data", {}).get("url", "")
                            else:
                                logger.debug("[qq] No WS client available for file URL fetch")
                        except Exception as e:
                            logger.warning("[qq] File URL lookup failed: %s", type(e).__name__)
                    if dl_url:
                        local_path = await self._download_media(dl_url, "file", filename=data_block.get("file", ""))
                    if not local_path:
                        # 最后兜底：get_file（NapCat 4.17 多半不响应，但保留兼容旧版/HTTP）
                        for candidate in [data_block.get("file_id", ""), data_block.get("file", "")]:
                            if not candidate:
                                continue
                            try:
                                ws_client = client or self._ws_client
                                if ws_client and ws_client._http_api_url:
                                    file_info = await ws_client.http_call("get_file", {"file_id": candidate})
                                elif ws_client:
                                    file_info = await ws_client.get_file(candidate)
                                else:
                                    continue
                                if file_info.get("status") == "ok":
                                    fp = file_info.get("data", {}).get("file", "")
                                    if fp and os.path.isfile(fp):
                                        local_path = fp
                                        break
                            except Exception as e:
                                logger.debug("[qq] get_file failed candidate=%s: %s", candidate, e)
                if local_path and (not os.path.isabs(local_path) or not os.path.isfile(local_path)):
                    local_path = None

            if local_path:
                media_urls.append(local_path)
                mime = mimetypes.guess_type(local_path)[0] or default_mime
                media_types.append(mime)
                # 视频自动抽帧 → LLM可直接"看见"内容
                if seg_type == "video":
                    try:
                        frames = await self._extract_video_frames(local_path)
                        for f in frames:
                            media_urls.append(f)
                            media_types.append("image/jpeg")
                        if frames:
                            logger.info("[qq] Video frames extracted: %d for %s", len(frames), local_path)
                    except Exception as e:
                        logger.warning("[qq] Frame extraction skipped: %s", e)
                
        return media_urls, media_types

    async def _parse_content(
        self, raw: str, segments: list[dict], group_id: str, client: _OneBotWSClient | None
    ) -> tuple[str, list[str], list[str]]:
        """Parse direct and quoted messages identically without changing the original event."""
        reader = _ForwardReader(client or self._ws_client)
        expanded = []
        for segment in segments:
            payload = _forward_payload(segment)
            if payload is None:
                expanded.append(segment)
            else:
                history = await reader.render(*payload)
                expanded.append(_text_segment(f"\n{history}\n"))

        text = _build_onebot_text(raw, expanded)
        urls, types = await self._parse_media_segments(segments, group_id=group_id, client=client)
        if reader.media:
            paths = await reader.download_media()
            if len(paths) < len(reader.media):
                text += f"\n[转发中有 {len(reader.media) - len(paths)} 个媒体附件读取失败]"
            for path in paths:
                urls.append(path)
                types.append(mimetypes.guess_type(path)[0] or "image/jpeg")
        return text, urls, types

    async def _parse_reply_message(
        self, message_segments: list[dict], group_id: str = "", client: _OneBotWSClient | None = None
    ) -> tuple[str | None, str | None, list[str], list[str]]:
        """Resolve the original message on the connection that received the reply."""
        reply = next((s for s in message_segments if s.get("type") == "reply"), None)
        if not reply:
            return None, None, [], []
        message_id = str(reply["data"].get("id", ""))
        if not re.fullmatch(r"-?\d+", message_id):
            return None, None, [], []
        unavailable = (message_id, None, [], [])
        ws_client = client or self._ws_client
        if not ws_client:
            return unavailable
        try:
            result = await ws_client.get_msg(message_id)
            original = result.get("data")
            if result.get("status") != "ok" or not isinstance(original, dict):
                return unavailable
            origin_group = original.get("group_id")
            if group_id and original.get("message_type") == "private":
                return unavailable
            if origin_group and str(origin_group) != group_id:
                return unavailable
            raw = original.get("raw_message") or ""
            segments = _message_segments(original.get("message") or raw)
            text, urls, types = await self._parse_content(raw, segments, group_id, ws_client)
            return message_id, text, urls, types
        except Exception as exc:
            logger.warning("[qq] Reply lookup failed: %s", type(exc).__name__)
            return unavailable

    def _inject_file_content(self, text: str, media_urls: list[str], media_types: list[str]) -> str:
        """读取文本类附件内容并拼接到正文中"""
        _TEXT_EXTS = {".txt", ".md", ".csv", ".json", ".xml", ".yaml", ".yml",
                      ".log", ".py", ".js", ".ts", ".html", ".css", ".ini", ".cfg"}
        _MAX_TEXT_INJECT = 100 * 1024
        
        injected_text = text
        for i, (murl, mt) in enumerate(zip(media_urls, media_types)):
            ext = os.path.splitext(murl)[1].lower()
            if ext in _TEXT_EXTS or mt.startswith("text/"):
                try:
                    fsize = os.path.getsize(murl)
                    if fsize > _MAX_TEXT_INJECT:
                        logger.debug("[qq] Skipping text injection for %s (%d bytes > %d)", murl, fsize, _MAX_TEXT_INJECT)
                        continue
                    with open(murl, encoding="utf-8", errors="replace") as _f:
                        file_content = _f.read()
                    display_name = os.path.basename(murl)
                    injection = f"[Content of {display_name}]:\n{file_content}"
                    injected_text = f"{injection}\n\n{injected_text}" if injected_text.strip() else injection
                    logger.debug("[qq] Injected text content from: %s", murl)
                except Exception as e:
                    logger.debug("[qq] Failed to read document text %s: %s", murl, e)
        return injected_text

    async def _emoji_like_bg(self, message_id: str, emoji_id: int, client: Optional["_OneBotWSClient"] = None):
        """Send emoji reaction in background without blocking WS event loop."""
        try:
            ws_client = client or self._ws_client
            if not ws_client:
                return
            logger.info("[qq] emoji_like: calling set_msg_emoji_like(msg=%s, emoji_id=%s)", message_id, emoji_id)
            result = await ws_client.set_msg_emoji_like(message_id, emoji_id=emoji_id)
            logger.info("[qq] emoji_like result for msg %s: %s", message_id, result)
            if result.get("status") != "ok":
                logger.warning("[qq] emoji_like failed for msg %s: %s", message_id, result)
        except Exception as e:
            logger.warning("[qq] emoji_like exception for msg %s: %s", message_id, e)

    async def _friend_poke_bg(self, user_id: str, client: Optional["_OneBotWSClient"] = None):
        """Poke a friend in background via WS."""
        try:
            ws_client = client or self._ws_client
            if not ws_client:
                return
            result = await ws_client.friend_poke(user_id)
            if result.get("status") != "ok":
                logger.warning("[qq] friend_poke failed for user %s: %s", user_id, result)
        except Exception as e:
            logger.warning("[qq] friend_poke exception for user %s: %s", user_id, e)

    async def _send_poke_feedback_bg(self, user_id: str, group_id: str, success: bool, count: int = 0, client: Optional["_OneBotWSClient"] = None):
        """Send a short textual feedback after poke approval handling."""
        try:
            ws_client = client or self._ws_client
            if not ws_client:
                return
            if success:
                text = f"已通过戳一戳批准 {count} 个危险命令"
            else:
                text = "收到了戳一戳，但当前没有可批准的危险命令"
            segments = [{"type": "text", "data": {"text": text}}]
            if group_id:
                result = await ws_client.send_group_msg(group_id, segments)
            else:
                result = await ws_client.send_private_msg(user_id, segments)
            if result.get("status") != "ok":
                logger.warning("[qq] poke feedback send failed: user=%s group=%s result=%s", user_id, group_id, result)
        except Exception as e:
            logger.warning("[qq] poke feedback send exception: user=%s group=%s err=%s", user_id, group_id, e)

    async def _download_media(self, url: str, media_type: str = "image", filename: str = "") -> Optional[str]:
        """Download media from URL safely, without blocking event loop.

        filename: 真实文件名（如 config.json）。ftn 直链没有扩展名，
        优先用真实文件名的后缀命名，否则文本注入(_inject_file_content)无法识别文件类型。
        """

        # 优先用真实文件名的扩展名（ftn 直链路径无后缀，否则一律存成 .bin）
        ext = ""
        if filename:
            name_ext = os.path.splitext(filename)[1].lower()
            if name_ext:
                ext = name_ext

        # Determine extension from URL using urlparse to avoid query parameter issues
        if not ext:
            ext = ".jpg"
            url_path = urllib.parse.urlparse(url).path.lower()
            if url_path.endswith(".png"): ext = ".png"
            elif url_path.endswith(".gif"): ext = ".gif"
            elif url_path.endswith(".webp"): ext = ".webp"
            elif url_path.endswith(".ogg"): ext = ".ogg"
            elif url_path.endswith(".mp3"): ext = ".mp3"
            elif url_path.endswith(".wav"): ext = ".wav"
            elif url_path.endswith(".mp4"): ext = ".mp4"
            elif url_path.endswith(".mov"): ext = ".mov"
            elif media_type == "audio": ext = ".ogg"
            elif media_type == "file": ext = ".bin"
            elif media_type == "video": ext = ".mp4"

        MAX_BYTES = 10 * 1024 * 1024 if media_type == "image" else (100 * 1024 * 1024 if media_type == "video" else 50 * 1024 * 1024)

        # 根据媒体类型动态分配超时时间
        timeout_seconds = 15 if media_type == "image" else (120 if media_type == "video" else 60)

        def _sync_download_and_save() -> Optional[str]:
            """Synchronous block for network and file I/O."""
            try:
                req = urllib.request.Request(url)
                with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                    data = resp.read(MAX_BYTES + 1)
                    if len(data) > MAX_BYTES:
                        logger.warning("[qq] Media exceeds limit, aborting download.")
                        return None
                        
                # 磁盘写入操作也放在这里统一同步完成，防止主线程阻塞
                if media_type == "image":
                    return cache_image_from_bytes(data, ext=ext)
                else:
                    fd, path = tempfile.mkstemp(suffix=ext)
                    with os.fdopen(fd, "wb") as f:
                        f.write(data)
                    return path
            except Exception as e:
                logger.warning("[qq] I/O Error during download/save: %s", type(e).__name__)
                return None

        # Python 3.9+ 引入的 asyncio.to_thread 更简洁地代替了 run_in_executor
        try:
            return await asyncio.to_thread(_sync_download_and_save)
        except Exception as e:
            logger.warning("[qq] Failed to download %s: %s", media_type, type(e).__name__)
            return None

    # ── Video frame extraction ──────────────────────────────────────────

    @staticmethod
    async def _extract_video_frames(video_path: str, max_frames: int = 3) -> list[str]:
        """Extract keyframes from video so LLM vision can "see" it."""

        def _sync_extract() -> list[str]:
            frames = []
            try:
                # Get duration via ffprobe
                dur = None
                try:
                    result = subprocess.run(
                        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
                         "-of", "csv=p=0", video_path],
                        capture_output=True, text=True, timeout=10, check=False,
                    )
                    dur = float(result.stdout.strip()) if result.stdout.strip() else None
                except Exception:
                    pass

                if not dur or dur <= 0:
                    # Fallback: just grab first frame
                    fd, path = tempfile.mkstemp(suffix=".jpg")
                    os.close(fd)
                    subprocess.run(
                        ["ffmpeg", "-y", "-i", video_path, "-vframes", "1", "-q:v", "3", path],
                        capture_output=True, timeout=30, check=False,
                    )
                    if os.path.isfile(path) and os.path.getsize(path) > 0:
                        frames.append(path)
                    return frames

                # Calculate seek positions
                if dur < 5:
                    positions = [dur * 0.5]
                else:
                    positions = [dur * 0.1, dur * 0.5, dur * 0.9]

                for pos in positions[:max_frames]:
                    fd, path = tempfile.mkstemp(suffix=".jpg")
                    os.close(fd)
                    result = subprocess.run(
                        ["ffmpeg", "-y", "-ss", str(pos), "-i", video_path,
                         "-vframes", "1", "-q:v", "3", "-update", "1", path],
                        capture_output=True, timeout=30, check=False,
                    )
                    if os.path.isfile(path) and os.path.getsize(path) > 0:
                        frames.append(path)

            except Exception as e:
                logger.warning("[qq] Frame extraction failed: %s", e)

            return frames

        try:
            return await asyncio.to_thread(_sync_extract)
        except Exception:
            return []

    # ── Delivery Helper ─────────────────────────────────────────────────
    
    def _get_delivery_target(self, chat_id: str) -> tuple[str, str, Optional["_OneBotWSClient"]]:
        """解析并返回通用的 (message_type, target_id, ws_client) 用于发送。

        Returns the _OneBotWSClient that should be used to send to this chat_id.
        Routes by bot_self_id recorded in delivery_info, falling back to first available.
        """
        delivery = self._delivery_info.get(chat_id, {})
        msg_type = delivery.get("message_type", "")
        target_id = delivery.get("target_id", "")
        bot_sid = delivery.get("bot_self_id", "")

        if not target_id:
            if chat_id.startswith("qq_group_"):
                raw_id = chat_id.removeprefix("qq_group_")
                if self._user_isolation and "_" in raw_id:
                    target_id = raw_id.rsplit("_", 1)[0]  # strip user_id suffix
                else:
                    target_id = raw_id
                msg_type = "group"
            elif chat_id.startswith("qq_"):
                target_id = chat_id.removeprefix("qq_")
                msg_type = "private"
            elif chat_id.lstrip("-").isdigit():
                # Bare numeric chat_id — check delivery_info with common prefixes
                target_id = chat_id
                for prefix in (f"qq_group_{chat_id}", f"qq_{chat_id}"):
                    info = self._delivery_info.get(prefix, {})
                    if info.get("target_id"):
                        msg_type = info["message_type"]
                        target_id = info["target_id"]
                        bot_sid = bot_sid or info.get("bot_self_id", "")
                        break
                if not msg_type:
                    # Default to private for bare numeric IDs (direct tool calls)
                    msg_type = "private"

        # Resolve the correct WS client by bot_self_id
        ws_client: Optional[_OneBotWSClient] = None
        if bot_sid and bot_sid in self._bot_clients:
            ws_client = self._bot_clients[bot_sid]
        if not ws_client and self._bot_clients:
            ws_client = next(iter(self._bot_clients.values()))
        if not ws_client:
            ws_client = self._ws_client  # backward compat fallback

        return msg_type or "private", str(target_id), ws_client

    # ── Forward message helpers ─────────────────────────────────────────

    @staticmethod
    def _split_text(text: str, max_len: int = 1500) -> list[str]:
        """Split long text into chunks at paragraph/sentence boundaries."""
        if len(text) <= max_len:
            return [text]
        
        chunks: list[str] = []
        remaining = text
        
        while len(remaining) > max_len:
            # Try to split at paragraph boundary first
            split_pos = remaining.rfind("\n\n", 0, max_len)
            
            # Then try single newline
            if split_pos < max_len * 0.3:
                split_pos = remaining.rfind("\n", 0, max_len)
            
            # Then try CJK sentence boundary
            if split_pos < max_len * 0.3:
                for pattern in ("。", "！", "？", "；", ".", "!", "?"):
                    pos = remaining.rfind(pattern, 0, max_len)
                    if pos > 0:
                        split_pos = pos + 1
                        break
            
            # Hard cut at space or any position
            if split_pos < max_len * 0.3:
                split_pos = remaining.rfind(" ", 0, max_len)
                if split_pos < max_len * 0.3:
                    split_pos = max_len
            
            chunks.append(remaining[:split_pos].strip())
            remaining = remaining[split_pos:].strip()
        
        if remaining:
            chunks.append(remaining)
        
        return [c for c in chunks if c]

    async def _send_forward(self, chat_id: str, content: str, reply_to: Optional[str] = None) -> Optional[SendResult]:
        """Send long content as a merged forward message. Returns None if forward API fails."""
        message_type, target_id, ws_client = self._get_delivery_target(chat_id)
        if not ws_client:
            return None

        # Forward message: single node with full content (already collapsed, no need to split)
        nodes = []
        if reply_to:
            nodes.append({"type": "node", "data": {"id": int(reply_to)}})
        
        bot_id = next(
            (sid for sid, connection in self._bot_clients.items() if connection is ws_client),
            self._bot_self_id or "0",
        )
        nodes.append({
            "type": "node",
            "data": {
                "uin": int(bot_id),
                "name": "芙芙",
                "content": [{"type": "text", "data": {"text": content}}],
            },
        })
        
        try:
            if message_type == "group":
                result = await ws_client.send_group_forward_msg(target_id, nodes)
            else:
                result = await ws_client.send_private_forward_msg(target_id, nodes)
            
            if result.get("status") == "ok" or result.get("retcode", -1) == 0:
                return SendResult(success=True, message_id=str(result.get("data", {}).get("message_id", "")))
            # Forward API failed, fall through to return None
            logger.debug("[qq] Forward send failed (retcode=%s), falling back to split send", result.get("retcode"))
            return None
        except Exception as e:
            logger.debug("[qq] Forward send exception: %s, falling back to split send", e)
            return None

    # ── Send methods ────────────────────────────────────────────────────

    async def send(self, chat_id: str, content: str = "", **kwargs) -> SendResult:
        if not self._ws_client:
            return SendResult(success=False, error="OneBot HTTP client not initialized")

        reply_to = kwargs.get("reply_to")

        # For long content: try forward message first (group), then fall back to split
        if len(content) > MAX_MESSAGE_LENGTH:
            delivery = self._delivery_info.get(chat_id, {})
            message_type = delivery.get("message_type", "")
            if not message_type:
                message_type, _, ws_client = self._get_delivery_target(chat_id)

            # Try forward message for group chats
            if message_type == "group":
                forward_result = await self._send_forward(chat_id, content, reply_to)
                if forward_result:
                    return forward_result

            # Fall back: send as split messages
            chunks = self._split_text(content)
            last_result = None
            for chunk in chunks:
                segments = _build_onebot_message(chunk, reply_to=reply_to)
                if not segments:
                    continue
                try:
                    msg_type, target_id, ws_client = self._get_delivery_target(chat_id)
                    if msg_type == "group":
                        last_result = await ws_client.send_group_msg(target_id, segments)
                    elif msg_type == "private":
                        last_result = await ws_client.send_private_msg(target_id, segments)
                    else:
                        last_result = await ws_client.send_msg("private", target_id, segments)
                except Exception as e:
                    logger.error("[qq] Split send failed: %s", e)
                    return SendResult(success=False, error=str(e))
                # Only the first chunk carries reply_to
                reply_to = None

            if last_result and last_result.get("retcode", 0) == 0:
                return SendResult(success=True, message_id=str(last_result.get("data", {}).get("message_id", "")))
            error_msg = (last_result or {}).get("wording", (last_result or {}).get("msg", "unknown error"))
            return SendResult(success=False, error=f"OneBot API error: {error_msg}")

        # Normal path: message within limits
        segments = _build_onebot_message(content, reply_to=reply_to)

        # 避免给 QQ 发送完全为空的消息数组
        if not segments:
            return SendResult(success=False, error="Message is empty after parsing")

        try:
            message_type, target_id, ws_client = self._get_delivery_target(chat_id)

            if message_type == "group":
                result = await ws_client.send_group_msg(target_id, segments)
            elif message_type == "private":
                result = await ws_client.send_private_msg(target_id, segments)
            else:
                result = await ws_client.send_msg("private", target_id, segments)

            if result.get("status") == "failed" or result.get("retcode", 0) != 0:
                error_msg = result.get("wording") or result.get("message") or result.get("msg") or "unknown error"
                return SendResult(success=False, error=f"OneBot API error: {error_msg}")

            return SendResult(success=True, message_id=str(result.get("data", {}).get("message_id", "")))

        except Exception as e:
            logger.error("[qq] Send failed: %s", e)
            return SendResult(success=False, error=str(e))

    async def send_image(self, chat_id: str, image_url: str, caption: str = "") -> SendResult:
        if not self._ws_client:
            return SendResult(success=False, error="OneBot HTTP client not initialized")
        
        segments = []
        if caption and caption.strip():
            segments.append(_text_segment(caption))
        segments.append(_image_segment(image_url))

        try:
            message_type, target_id, ws_client = self._get_delivery_target(chat_id)

            if message_type == "group":
                result = await ws_client.send_group_msg(target_id, segments)
            else:
                result = await ws_client.send_private_msg(target_id, segments)
            return SendResult(success=result.get("retcode", 0) == 0)
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def send_image_file(self, chat_id: str, image_path: str, caption: str = "", **kwargs) -> SendResult:
        """Send a local image file natively via QQ.

        Uses HTTP API when available (LLBot reverse WS never returns echo
        for image messages, causing 60s timeouts).  Falls back to WS otherwise.
        """
        # Send caption text first if present
        if caption and caption.strip():
            try:
                await self.send(chat_id, caption)
            except Exception:
                pass

        segments = [_image_segment(image_path)]
        message_type, target_id, ws_client = self._get_delivery_target(chat_id)

        # Prefer HTTP API for images — reverse WS never returns echo for them
        if ws_client._http_api_url:
            try:
                params = {
                    "group_id" if message_type == "group" else "user_id": int(target_id),
                    "message": segments,
                }
                result = await ws_client.http_call("send_group_msg" if message_type == "group" else "send_private_msg", params)
                retcode = result.get("retcode", -1)
                # retcode 0 = success; retcode 200 = invoke timeout but image was actually sent
                if retcode in (0, 200):
                    if retcode == 200:
                        logger.info("[QQ] Image send got retcode=200 (invoke timeout) — image was likely delivered")
                    return SendResult(success=True)
                error_msg = result.get("message", "") or result.get("wording", "") or result.get("msg", "") or f"retcode={retcode}"
                return SendResult(success=False, error=error_msg)
            except Exception as e:
                logger.warning("[QQ] HTTP image send failed, falling back to WS: %s", e)

        # Fallback: WS path (may timeout for images, but try anyway)
        if not self._ws_client:
            return SendResult(success=False, error="OneBot client not initialized")

        try:
            if message_type == "group":
                result = await ws_client.send_group_msg(target_id, segments)
            else:
                result = await ws_client.send_private_msg(target_id, segments)
            # Check for API-level failure (no retcode in timeout/error responses)
            if result.get("status") == "failed":
                msg = result.get("msg", "unknown error")
                # WS image sends often timeout even though the image was delivered
                if "timeout" in msg.lower():
                    logger.info("[QQ] WS image send timed out — image was likely delivered anyway")
                    return SendResult(success=True)
                return SendResult(success=False, error=msg)
            retcode = result.get("retcode", 0)
            if retcode == 0:
                return SendResult(success=True)
            error_msg = result.get("msg", "") or result.get("wording", "") or f"retcode={retcode}"
            return SendResult(success=False, error=error_msg)
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def send_typing(self, chat_id: str, **kwargs):
        pass

    async def get_chat_info(self, chat_id: str) -> dict:
        if chat_id.startswith("qq_group_"):
            raw_id = chat_id.removeprefix("qq_group_")
            # Handle user isolation format: qq_group_{group_id}_{user_id}
            if self._user_isolation and "_" in raw_id:
                group_id = raw_id.rsplit("_", 1)[0]
            else:
                group_id = raw_id
            name = self._group_name_cache.get(group_id, f"QQ群{group_id}")
            return {"name": name, "type": "group", "chat_id": chat_id}
        elif chat_id.startswith("qq_"):
            uid = chat_id.removeprefix("qq_")
            name = self._nickname_cache.get(uid, f"QQ用户{uid}")
            return {"name": name, "type": "private", "chat_id": chat_id}
        return {"name": chat_id, "type": "unknown", "chat_id": chat_id}

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, **kwargs) -> SendResult:
        if not self._ws_client:
            return SendResult(success=False, error="client not ready")
        
        segments = [_record_segment(audio_path)]
        try:
            message_type, target_id, ws_client = self._get_delivery_target(chat_id)
            
            if message_type == "group":
                await ws_client.send_group_msg(target_id, segments)
            else:
                await ws_client.send_private_msg(target_id, segments)
            return SendResult(success=True)
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def send_document(self, chat_id: str, file_path: str = "", caption: str = "", **kwargs) -> SendResult:
        path = file_path or kwargs.get("path", "")
        if not self._ws_client:
            return SendResult(success=False, error="client not ready")
        
        try:
            message_type, target_id, ws_client = self._get_delivery_target(chat_id)

            if caption and caption.strip():
                if message_type == "group":
                    await ws_client.send_group_msg(target_id, [_text_segment(caption)])
                else:
                    await ws_client.send_private_msg(target_id, [_text_segment(caption)])
                    
            if message_type == "group":
                result = await ws_client.upload_group_file(target_id, path)
            else:
                result = await ws_client.upload_private_file(target_id, path)
                
            if result.get("status") == "failed":
                return SendResult(success=False, error=result.get("wording", "upload failed"))
            return SendResult(success=True)
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def _resolve_group_name(self, group_id: str, client: Optional["_OneBotWSClient"] = None):
        ws_client = client or self._ws_client
        if not ws_client or group_id in self._group_name_cache:
            return
        try:
            result = await ws_client.get_group_info(group_id)
            data = result.get("data", {})
            name = data.get("group_name", "")
            if name:
                self._group_name_cache.set(group_id, name)
                logger.debug("[qq] Resolved group %s → %s", group_id, name)
        except Exception as e:
            logger.debug("[qq] Failed to resolve group %s: %s", group_id, e)
