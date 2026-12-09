"""Turn parsed Twitch IRC messages into chat events.

The output follows the "Chat event" contract in the README (section "Data contracts").
Fields that don't apply to an event type are None, which becomes null in JSON.
"""

from irc_parser import IrcMessage

# Contract field order (same order as chatEvent in Schemas.scala)
FIELDS = (
    "type", "channel", "ts_ms", "msg_id", "user_id", "username",
    "text", "badges", "emotes", "bits", "is_first_msg", "notice",
)


def _new_event(event_type: str, channel: str, ts_ms: int | None) -> dict:
    event = dict.fromkeys(FIELDS)          # every field starts as None
    event.update(type=event_type, channel=channel, ts_ms=ts_ms)
    return event


def _channel(msg: IrcMessage) -> str | None:
    if not msg.params:
        return None
    return msg.params[0].lstrip("#").lower()


def _int_tag(msg: IrcMessage, key: str) -> int | None:
    try:
        return int(msg.tags[key])
    except (KeyError, ValueError):
        return None


def _strip_action(text: str) -> str:
    """'/me waves' arrives as '\\x01ACTION waves\\x01'; keep only 'waves'."""
    if text.startswith("\x01ACTION ") and text.endswith("\x01"):
        return text[len("\x01ACTION "):-1]
    return text


def to_chat_event(msg: IrcMessage) -> dict | None:
    """Return the chat event for this message, or None if it is not one we publish."""
    channel = _channel(msg)
    if channel is None:
        return None
    ts_ms = _int_tag(msg, "tmi-sent-ts")
    tags = msg.tags

    if msg.command == "PRIVMSG":
        event = _new_event("message", channel, ts_ms)
        event.update(
            msg_id=tags.get("id"),
            user_id=tags.get("user-id"),
            username=tags.get("display-name") or msg.nick,
            text=_strip_action(msg.trailing or ""),
            badges=tags.get("badges", ""),
            emotes=tags.get("emotes", ""),
            bits=_int_tag(msg, "bits") or 0,
            is_first_msg=tags.get("first-msg") == "1",
        )
        return event

    if msg.command == "CLEARMSG":
        event = _new_event("msg_deleted", channel, ts_ms)
        event.update(
            msg_id=tags.get("target-msg-id"),
            username=tags.get("login"),
            text=msg.trailing,
        )
        return event

    if msg.command == "CLEARCHAT":
        if not msg.trailing:
            return None                     # whole chat cleared (/clear): skipped, only counted
        event = _new_event("timeout_ban", channel, ts_ms)
        event.update(
            user_id=tags.get("target-user-id"),
            username=msg.trailing,
        )
        return event

    if msg.command == "USERNOTICE":
        event = _new_event("usernotice", channel, ts_ms)
        event.update(
            msg_id=tags.get("id"),
            user_id=tags.get("user-id"),
            username=tags.get("display-name") or tags.get("login"),
            text=msg.trailing,              # the user's attached message, or None
            badges=tags.get("badges", ""),
            emotes=tags.get("emotes", ""),
            notice=tags.get("msg-id"),      # raid, sub, resub, subgift, ...
        )
        return event

    return None
