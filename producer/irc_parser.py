"""Parse one raw Twitch IRC line into its parts.

Line format (IRCv3 with tags); tags and prefix are optional:

    @tag1=value1;tag2=value2 :prefix COMMAND param1 param2 :trailing text

This module only splits the line. It knows nothing about Kafka or our JSON format.
"""

from dataclasses import dataclass, field

# IRCv3 escapes inside tag values: "\s" is a space, "\:" is a semicolon, and so on.
_TAG_ESCAPES = {":": ";", "s": " ", "\\": "\\", "r": "\r", "n": "\n"}


@dataclass
class IrcMessage:
    tags: dict[str, str] = field(default_factory=dict)
    prefix: str | None = None
    command: str = ""
    params: list[str] = field(default_factory=list)
    trailing: str | None = None

    @property
    def nick(self) -> str | None:
        """Login name from a prefix like 'name!name@name.tmi.twitch.tv'."""
        if self.prefix and "!" in self.prefix:
            return self.prefix.split("!", 1)[0]
        return None


def unescape_tag_value(value: str) -> str:
    """Undo IRCv3 tag escaping, e.g. 'hello\\sworld' -> 'hello world'."""
    out = []
    i = 0
    while i < len(value):
        ch = value[i]
        if ch == "\\":
            if i + 1 < len(value):
                nxt = value[i + 1]
                # Unknown escapes keep the character without the backslash
                out.append(_TAG_ESCAPES.get(nxt, nxt))
                i += 2
            else:
                # A backslash at the very end is dropped
                i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def parse_line(line: str) -> IrcMessage | None:
    """Parse one IRC line (without or with its CRLF). Returns None for empty lines."""
    rest = line.rstrip("\r\n")
    if not rest:
        return None

    msg = IrcMessage()

    # 1. Tags: "@key=value;key2=value2 "
    if rest.startswith("@"):
        raw_tags, _, rest = rest[1:].partition(" ")
        for item in raw_tags.split(";"):
            if item:
                key, _, value = item.partition("=")
                msg.tags[key] = unescape_tag_value(value)
        rest = rest.lstrip(" ")

    # 2. Prefix: ":nick!user@host "
    if rest.startswith(":"):
        msg.prefix, _, rest = rest[1:].partition(" ")
        rest = rest.lstrip(" ")

    # 3. Trailing text starts at the first " :" (normal params never start with ":")
    if rest.startswith(":"):
        head, trailing, has_trailing = "", rest[1:], True
    else:
        head, sep, trailing = rest.partition(" :")
        has_trailing = bool(sep)
    if has_trailing:
        msg.trailing = trailing

    # 4. Command and middle params
    parts = head.split()
    if not parts:
        return None
    msg.command = parts[0]
    msg.params = parts[1:]
    return msg
