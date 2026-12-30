"""
QQ OneBot Platform Plugin for Hermes Agent.

Registers the QQ OneBot adapter with the plugin system.
The actual adapter implementation lives in qqonebot.py (same directory).
"""

import logging
from typing import Any, List, Optional

logger = logging.getLogger(__name__)


def check_requirements() -> bool:
    """Check if QQ OneBot dependencies are available."""
    try:
        import websockets
        return True
    except ImportError:
        return False


def validate_config(config) -> bool:
    """Check if QQ OneBot is properly configured."""
    return config.enabled


def is_connected(config) -> bool:
    """Check if QQ OneBot is connected/enabled."""
    return config.enabled


async def qqonebot_standalone_sender(pconfig, chat_id, message, thread_id=None, media_files=None, force_document=False):
    """Standalone sender for qqonebot to deliver messages including native media attachments."""
    try:
        from hermes_qq_onebot.qqonebot import get_ws_client, _build_onebot_message
    except ImportError:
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


def register(ctx):
    """Plugin entry point — called by the Hermes plugin system."""
    # Monkeypatch send_message_tool to recognize qqonebot explicit IDs.
    # Hermes v0.22 replaced _parse_target_ref(platform, ref) -> (chat_id, thread_id, ok)
    # with _resolve_tool_target(target) -> (platform, chat_id, thread_id, error);
    # patch whichever this Hermes has.
    def _qq_explicit(target_ref):
        if target_ref and target_ref.startswith(("qq_group_", "qq_")):
            if ":" in target_ref:
                c_id, t_id = target_ref.split(":", 1)
                return c_id, t_id
            return target_ref, None
        return None

    try:
        import tools.send_message_tool as smt

        if hasattr(smt, "_resolve_tool_target"):
            orig_resolve = smt._resolve_tool_target

            def patched_resolve_tool_target(target, *args, **kwargs):
                platform_name, _, target_ref = str(target).partition(":")
                if platform_name.strip().lower() == "qqonebot":
                    hit = _qq_explicit(target_ref.strip())
                    if hit:
                        return "qqonebot", hit[0], hit[1], None
                return orig_resolve(target, *args, **kwargs)

            smt._resolve_tool_target = patched_resolve_tool_target
            logger.info("Successfully monkeypatched send_message_tool._resolve_tool_target for qqonebot")
        else:
            orig_parse = smt._parse_target_ref

            def patched_parse_target_ref(platform_name: str, target_ref: str):
                if platform_name == "qqonebot":
                    hit = _qq_explicit(target_ref)
                    if hit:
                        return hit[0], hit[1], True
                return orig_parse(platform_name, target_ref)

            smt._parse_target_ref = patched_parse_target_ref
            logger.info("Successfully monkeypatched send_message_tool._parse_target_ref for qqonebot")
    except Exception as e:
        logger.warning(f"Failed to monkeypatch send_message_tool target parsing for qqonebot: {e}")

    # Monkeypatch send_to_platform in send_message_tool to bypass official media delivery blocks
    try:
        import tools.send_message_tool as smt
        orig_send_to_platform = smt._send_to_platform

        async def patched_send_to_platform(platform, pconfig, chat_id, message, thread_id=None,
                                           media_files=None, force_document=False, *args, **kwargs):
            platform_name = platform.value if hasattr(platform, "value") else str(platform)
            if platform_name == "qqonebot" and media_files:
                from gateway.platform_registry import platform_registry
                entry = platform_registry.get("qqonebot")
                if entry is not None and entry.standalone_sender_fn is not None:
                    return await entry.standalone_sender_fn(
                        pconfig,
                        chat_id,
                        message,
                        thread_id=thread_id,
                        media_files=media_files,
                        force_document=force_document,
                    )
            return await orig_send_to_platform(platform, pconfig, chat_id, message, thread_id,
                                               media_files, force_document, *args, **kwargs)

        smt._send_to_platform = patched_send_to_platform
        logger.info("Successfully monkeypatched send_message_tool._send_to_platform for qqonebot")
    except Exception as e:
        logger.warning(f"Failed to monkeypatch send_message_tool._send_to_platform for qqonebot: {e}")

    from qqonebot import QQAdapter, check_qq_requirements
    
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
    )
