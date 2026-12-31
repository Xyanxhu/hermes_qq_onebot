"""
QQ OneBot Platform Plugin for Hermes Agent.

Registers the QQ OneBot adapter with the plugin system.
The actual adapter implementation lives in qqonebot.py (same directory).
"""

import logging
from importlib.util import find_spec

logger = logging.getLogger(__name__)


def check_requirements() -> bool:
    """Check if QQ OneBot dependencies are available."""
    return find_spec("websockets") is not None


def validate_config(config) -> bool:
    """Check if QQ OneBot is properly configured."""
    return config.enabled


def is_connected(config) -> bool:
    """Check if QQ OneBot is connected/enabled."""
    return config.enabled


async def qqonebot_standalone_sender(pconfig, chat_id, message, thread_id=None, media_files=None, force_document=False):
    """Standalone sender for qqonebot to deliver messages including native media attachments."""
    if __package__:
        from .qqonebot import get_ws_client, _build_onebot_message
    else:
        from qqonebot import get_ws_client, _build_onebot_message

    client = get_ws_client()
    if not client:
        return {"error": "QQ OneBot client is not connected / active."}

    # Map media_files from list of tuples [(path, is_voice)] or dicts to [{'path': path}]
    mf_dicts = []
    if media_files:
        for item in media_files:
            if isinstance(item, tuple):
                mf_dicts.append({"path": item[0]})
            elif isinstance(item, dict):
                mf_dicts.append(item)
            else:
                mf_dicts.append({"path": str(item)})

    segments = _build_onebot_message(message or "", media_files=mf_dicts)
    if not segments:
        return {"error": "Message is empty after parsing segments."}

    # Determine message type and target ID
    msg_type = "private"
    target_id = chat_id

    if chat_id.startswith("qq_group_"):
        msg_type = "group"
        raw_id = chat_id.removeprefix("qq_group_")
        if "_" in raw_id:
            target_id = raw_id.rsplit("_", 1)[0]
        else:
            target_id = raw_id
    elif chat_id.startswith("qq_"):
        msg_type = "private"
        target_id = chat_id.removeprefix("qq_")
    elif thread_id:
        msg_type = "group"
        target_id = thread_id

    try:
        if msg_type == "group":
            result = await client.send_group_msg(target_id, segments)
        else:
            result = await client.send_private_msg(target_id, segments)

        if result and (result.get("status") == "ok" or result.get("retcode", -1) == 0):
            msg_id = str(result.get("data", {}).get("message_id", ""))
            return {"success": True, "platform": "qqonebot", "chat_id": chat_id, "message_id": msg_id}

        error_msg = result.get("wording") or result.get("message") or result.get("msg") or "unknown error"
        return {"error": f"OneBot API error: {error_msg}"}
    except Exception as e:
        return {"error": f"Failed to send OneBot message: {e}"}


def _qq_explicit(target_ref):
    """Recognize qq_<user> and qq_group_<group>[_<user>][:<thread>]."""
    if not target_ref or not target_ref.startswith("qq_"):
        return None
    chat_id, _, thread_id = target_ref.partition(":")
    return chat_id, thread_id or None


def register(ctx):
    """Plugin entry point — called by the Hermes plugin system."""
    from gateway.platform_registry import PlatformEntry

    # Keep adapter and sender in the package Hermes replaces on reload.
    if __package__:
        from .qqonebot import QQAdapter, check_qq_requirements
    else:
        from qqonebot import QQAdapter, check_qq_requirements

    options = {}
    if hasattr(PlatformEntry, "parse_target_ref_fn"):
        options["parse_target_ref_fn"] = _qq_explicit
    # Hermes added the media routing policy after native target parsing.
    if hasattr(PlatformEntry, "standalone_send"):
        from gateway.platforms.send_targets import StandaloneSendPolicy

        options["standalone_send"] = StandaloneSendPolicy(media=True, forward_force_document=True)

    ctx.register_platform(
        name="qqonebot",
        label="QQ (OneBot)",
        adapter_factory=lambda cfg: QQAdapter(cfg),
        check_fn=check_qq_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["QQ_ONEBOT_WS_URL"],
        install_hint="pip install websockets",
        # Auth env vars
        allowed_users_env="QQ_ONEBOT_ALLOWED_USERS",
        allow_all_env="QQ_ONEBOT_ALLOW_ALL_USERS",
        # QQ OneBot doesn't have strict message length limits
        max_message_length=0,
        # Display
        emoji="🐧",
        # QQ has user IDs that should be redacted
        pii_safe=False,
        allow_update_command=True,
        # Register the new media standalone sender
        standalone_sender_fn=qqonebot_standalone_sender,
        # LLM guidance
        platform_hint=(
            "You are chatting via QQ (OneBot protocol). "
            "Messages support text, images, voice, and file attachments. "
            "Keep responses concise and conversational."
        ),
        **options,
    )
