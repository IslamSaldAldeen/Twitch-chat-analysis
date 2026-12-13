"""Add fake bot activity to a recording, to test the bot and spam detection.

Run from the producer/ folder:
    python inject_bots.py --session <session> --out <new session>
    python inject_bots.py --path ../data/sample --out <new session>

Writes a new session to data/recordings/ and never changes the original:
    chat_messages.jsonl   the recorded chat plus spam messages from fake accounts
    viewer_counts.jsonl   the recorded viewer counts, multiplied in one window
    ground_truth.json     what was injected, where and when
Only files are read and written; Kafka is not used. Publish the result with replay.py.
"""

import argparse
import json
import math
import random
import re
import shutil
import string
import uuid
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import NamedTuple

from chat_events import FIELDS
from recorder import CHAT_FILE, RECORDINGS_DIR, VIEWER_FILE, session_name
from replay import (CHAT_TOPIC, VIEWER_TOPIC, Item, find_files, log, merge_items, read_file,
                    recording_folder)

TRUTH_FILE = "ground_truth.json"

# Default windows, as shares of the recording. They do not overlap: spam raises the number of
# chatters per viewer and view bots lower it, so together they could hide each other.
SPAM_START_SHARE = 0.25
VIEW_START_SHARE = 0.6
DURATION_SHARE = 0.2
MAX_DEFAULT_DURATION_MS = 10 * 60 * 1000

# Real Twitch ids are much shorter, and Twitch names cannot contain "-"
FIRST_BOT_ID = 900_000_000_000_001
BOT_NAME = "injected-bot-{:03}"

SPAM_TEMPLATE = "Free Golden Llama skins for everyone today, type !llama to claim yours"
# Third-party emotes only: Twitch's own emotes would also need ranges in the "emotes" field
EMOTE_WORDS = ("OMEGALUL", "KEKW", "catJAM", "PogU")
PUNCTUATION = ("!", "!!!", "...", " ?!")

IDENTICAL_SHARE = 0.5
JITTER_SHARE = 0.1                         # random delay, as a share of the send interval


class Window(NamedTuple):
    """A time window. The start is inside the window, the end is not."""
    start_ms: int
    end_ms: int

    def contains(self, ts_ms: int | None) -> bool:
        return ts_ms is not None and self.start_ms <= ts_ms < self.end_ms


class Bot(NamedTuple):
    user_id: str
    username: str


class Spam(NamedTuple):
    """The injected chat events in time order, and how many of them copy the template exactly."""
    events: list[dict]
    identical: int


def make_bots(count: int) -> list[Bot]:
    return [Bot(str(FIRST_BOT_ID + n), BOT_NAME.format(n + 1)) for n in range(count)]


def change_one_letter(text: str, rng: random.Random) -> str:
    """Replace one random letter with a different one."""
    position = rng.choice([i for i, char in enumerate(text) if char in string.ascii_letters])
    others = [char for char in string.ascii_lowercase if char != text[position].lower()]
    return text[:position] + rng.choice(others) + text[position + 1:]


def make_variant(template: str, rng: random.Random) -> str:
    """Return a near-identical version of the template, never the template itself."""
    kind = rng.choice(("emote", "letter", "punctuation", "case"))
    if kind == "emote":
        return f"{template} {rng.choice(EMOTE_WORDS)}"
    if kind == "letter":
        return change_one_letter(template, rng)
    if kind == "punctuation":
        return template + rng.choice(PUNCTUATION)
    return rng.choice((template.upper(), template.lower()))


def send_times(window: Window, interval_ms: int, rng: random.Random) -> list[int]:
    """Times at which one bot posts: one message per interval, slightly irregular."""
    # Every bot gets its own offset, so the bots don't all post at the same moment.
    # Offset plus jitter stay below one interval, so the times always increase.
    offset = rng.uniform(0, (1 - JITTER_SHARE) * interval_ms)
    times = []
    for tick in range(window.start_ms, window.end_ms, interval_ms):
        ts_ms = int(tick + offset + rng.uniform(0, JITTER_SHARE * interval_ms))
        if window.contains(ts_ms):
            times.append(ts_ms)
    return times


def make_message(channel: str, bot: Bot, ts_ms: int, text: str, is_first: bool,
                 rng: random.Random) -> dict:
    """Return a chat event like the ones chat_events.py makes for a normal message."""
    event = dict.fromkeys(FIELDS)          # contract field order, every field starts as None
    event.update(
        type="message",
        channel=channel,
        ts_ms=ts_ms,
        # Not uuid4(): it ignores the seed
        msg_id=str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        user_id=bot.user_id,
        username=bot.username,
        text=text,
        badges="",
        emotes="",
        bits=0,
        is_first_msg=is_first,
    )
    return event


def make_spam(channel: str, bots: list[Bot], window: Window, interval_ms: int,
              rng: random.Random) -> Spam:
    """Return all messages that the bots post in the window."""
    events = []
    identical = 0
    for bot in bots:
        for n, ts_ms in enumerate(send_times(window, interval_ms, rng)):
            text = SPAM_TEMPLATE
            if rng.random() < IDENTICAL_SHARE:
                identical += 1
            else:
                text = make_variant(SPAM_TEMPLATE, rng)
            events.append(make_message(channel, bot, ts_ms, text, n == 0, rng))
    events.sort(key=lambda event: event["ts_ms"])
    return Spam(events, identical)


def change_viewers(event: dict, channel: str, window: Window, factor: float) -> dict:
    """Return the viewer event with more viewers if it is in this channel and window."""
    if event["channel"] != channel or not window.contains(event["ts_ms"]):
        return event
    # A changed copy, in the same field order; Spark reads viewer_count as an integer
    return {**event, "viewer_count": round(event["viewer_count"] * factor)}


class Recording(NamedTuple):
    """What has to be known about a recording before the injection: all times, but no texts."""
    start_ms: int
    end_ms: int
    chat: dict[str, list[int]]             # channel -> times of its chat messages
    viewers: dict[str, list[int]]          # channel -> times of its viewer events


class Plan(NamedTuple):
    """Where and when to inject."""
    spam_channel: str
    spam_window: Window
    view_channel: str
    view_window: Window


def duration_ms(value: str) -> int:
    """'90s', '30m' or '1h30m' in milliseconds; used as an argparse type."""
    match = re.fullmatch(r"(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?", value)
    if not value or not match:
        raise argparse.ArgumentTypeError("write the time like 90s, 30m or 1h30m")
    hours, minutes, seconds = (int(part or 0) for part in match.groups())
    return (hours * 3600 + minutes * 60 + seconds) * 1000


def positive_duration_ms(value: str) -> int:
    result = duration_ms(value)
    if result == 0:
        raise argparse.ArgumentTypeError("must be longer than 0s")
    return result


def bot_count(value: str) -> int:
    count = int(value)                     # argparse reports the ValueError
    if count < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return count


def view_factor(value: str) -> float:
    factor = float(value)                  # argparse reports the ValueError
    if not math.isfinite(factor) or factor <= 1:
        raise argparse.ArgumentTypeError("must be greater than 1")
    return factor


def channel_name(value: str) -> str:
    return value.strip().lstrip("#").lower()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Add fake bot activity to a copy of a recording.")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--session", type=session_name, help="folder name in data/recordings/")
    source.add_argument("--path", type=Path, help="any folder with recorded files, e.g. ../data/sample")
    parser.add_argument("--out", type=session_name, required=True,
                        help="name of the new session in data/recordings/, must not exist yet")
    parser.add_argument("--seed", type=int, default=1,
                        help="the same seed gives the same result (default: 1)")

    spam = parser.add_argument_group("chat spam bots")
    spam.add_argument("--spam-channel", type=channel_name, metavar="CHANNEL",
                      help="default: the busiest chat that is live in both windows")
    spam.add_argument("--spam-start", type=duration_ms, metavar="TIME",
                      help="time after the recording start, e.g. 30m (default: at 25%% of the recording)")
    spam.add_argument("--spam-duration", type=positive_duration_ms, metavar="TIME",
                      help="e.g. 5m (default: 20%% of the recording, at most 10m)")
    spam.add_argument("--bots", type=bot_count, default=50, help="number of fake accounts (default: 50)")
    spam.add_argument("--interval", type=positive_duration_ms, default=20_000, metavar="TIME",
                      help="every bot posts once per interval (default: 20s)")

    views = parser.add_argument_group("view bots")
    views.add_argument("--view-channel", type=channel_name, metavar="CHANNEL",
                       help="default: the busiest chat that is live in both windows")
    views.add_argument("--view-start", type=duration_ms, metavar="TIME",
                       help="time after the recording start (default: at 60%% of the recording)")
    views.add_argument("--view-duration", type=positive_duration_ms, metavar="TIME",
                       help="default: 20%% of the recording, at most 10m")
    views.add_argument("--factor", type=view_factor, default=3.0,
                       help="viewer counts are multiplied by this (default: 3)")
    return parser.parse_args(argv)


def time_text(ms: int) -> str:
    """4530000 -> '1h15m30s', the same format as the options."""
    minutes, seconds = divmod(ms // 1000, 60)
    hours, minutes = divmod(minutes, 60)
    parts = ((hours, "h"), (minutes, "m"), (seconds, "s"))
    return "".join(f"{number}{unit}" for number, unit in parts if number) or "0s"


def scan(chat_path: Path, viewer_path: Path) -> Recording:
    """First pass: read the times of all events."""
    chat, viewers, all_times = {}, {}, []
    for path, topic, times in ((chat_path, CHAT_TOPIC, chat), (viewer_path, VIEWER_TOPIC, viewers)):
        for item in read_file(path, topic, Counter()):
            ts_ms = item.event.get("ts_ms")
            if ts_ms is None:
                continue
            all_times.append(ts_ms)
            # Bans, subscriptions etc. are not chat messages
            if topic == VIEWER_TOPIC or item.event.get("type") == "message":
                times.setdefault(item.event["channel"], []).append(ts_ms)
    if not all_times:
        raise SystemExit("The recording contains no events with a time.")
    return Recording(min(all_times), max(all_times), chat, viewers)


def make_window(name: str, recording: Recording, start_share: float,
                start: int | None, duration: int | None) -> Window:
    """Build a window from the options, or from the recording length where they are not given."""
    length = recording.end_ms - recording.start_ms
    if start is None:
        start = int(length * start_share) // 1000 * 1000
    if duration is None:
        duration = min(int(length * DURATION_SHARE), MAX_DEFAULT_DURATION_MS) // 1000 * 1000
    if start + duration > length:
        raise SystemExit(f"The {name} window ({time_text(start)} to {time_text(start + duration)}) lies outside "
                         f"the recording, which is {time_text(length)} long. "
                         f"Change --{name}-start or --{name}-duration.")
    return Window(recording.start_ms + start, recording.start_ms + start + duration)


def count_in(window: Window, times: dict[str, list[int]], channel: str) -> int:
    return sum(window.contains(ts_ms) for ts_ms in times.get(channel, ()))


def busiest_channel(recording: Recording, spam_window: Window, view_window: Window) -> str:
    """Return the channel with the most chat messages among those that are live in both windows."""
    channels = [channel for channel in sorted(recording.chat)
                if count_in(spam_window, recording.chat, channel)
                and count_in(spam_window, recording.viewers, channel)
                and count_in(view_window, recording.viewers, channel)]
    if not channels:
        raise SystemExit("No channel has chat in the spam window and viewer events in both windows. "
                         "Use longer windows, or set --spam-channel and --view-channel.")
    return max(channels, key=lambda channel: len(recording.chat[channel]))


def make_plan(recording: Recording, args: argparse.Namespace) -> Plan:
    """Choose the windows and channels. Exits with a clear message if something does not fit."""
    spam_window = make_window("spam", recording, SPAM_START_SHARE, args.spam_start, args.spam_duration)
    view_window = make_window("view", recording, VIEW_START_SHARE, args.view_start, args.view_duration)
    # With a shorter window, some bots would not post at all
    if spam_window.end_ms - spam_window.start_ms < args.interval:
        raise SystemExit("The spam window is shorter than --interval. Use a longer --spam-duration.")

    spam_channel, view_channel = args.spam_channel, args.view_channel
    if spam_channel is None or view_channel is None:
        busiest = busiest_channel(recording, spam_window, view_window)
        spam_channel = spam_channel or busiest
        view_channel = view_channel or busiest
    if not count_in(spam_window, recording.chat, spam_channel):
        raise SystemExit(f"Channel {spam_channel} has no chat messages in the spam window.")
    if not count_in(view_window, recording.viewers, view_channel):
        raise SystemExit(f"Channel {view_channel} has no viewer events in the view window.")
    return Plan(spam_channel, spam_window, view_channel, view_window)


def to_line(event: dict) -> bytes:
    """Encode an event like the producer and the poller do."""
    return json.dumps(event, ensure_ascii=False).encode("utf-8")


def merge_spam(real: Iterable[Item], spam: Spam) -> Iterator[bytes]:
    """Add the spam to the real chat by time. Real lines keep their order and their exact bytes."""
    fake = [Item(event["ts_ms"], CHAT_TOPIC, event, to_line(event)) for event in spam.events]
    for item in merge_items(real, fake):
        yield item.value


def add_viewers(real: Iterable[Item], plan: Plan, factor: float, counts: Counter) -> Iterator[bytes]:
    """Multiply the viewer counts in the view window. Other lines keep their exact bytes."""
    for item in real:
        event = change_viewers(item.event, plan.view_channel, plan.view_window, factor)
        if event == item.event:
            yield item.value
        else:
            counts["changed"] += 1
            yield to_line(event)


def write_lines(path: Path, lines: Iterable[bytes]) -> int:
    """Write the lines one by one and return how many there were."""
    count = 0
    with open(path, "wb") as file:
        for line in lines:
            file.write(line + b"\n")
            count += 1
    return count


def inject(chat_path: Path, viewer_path: Path, folder: Path, recording: Recording, plan: Plan,
           args: argparse.Namespace) -> dict:
    """Second pass: write the three files into the folder. Returns the ground truth."""
    bots = make_bots(args.bots)
    spam = make_spam(plan.spam_channel, bots, plan.spam_window, args.interval, random.Random(args.seed))
    skipped, counts = Counter(), Counter()
    chat_lines = write_lines(
        folder / CHAT_FILE, merge_spam(read_file(chat_path, CHAT_TOPIC, skipped), spam))
    viewer_lines = write_lines(
        folder / VIEWER_FILE,
        add_viewers(read_file(viewer_path, VIEWER_TOPIC, skipped), plan, args.factor, counts))

    truth = {
        "source": args.session or args.path.as_posix(),
        "seed": args.seed,
        "recording_start_ts_ms": recording.start_ms,
        "recording_end_ts_ms": recording.end_ms,
        "parameters": {
            "spam_channel": plan.spam_channel,
            "spam_start_s": (plan.spam_window.start_ms - recording.start_ms) // 1000,
            "spam_duration_s": (plan.spam_window.end_ms - plan.spam_window.start_ms) // 1000,
            "bots": args.bots,
            "interval_s": args.interval // 1000,
            "spam_template": SPAM_TEMPLATE,
            "view_channel": plan.view_channel,
            "view_start_s": (plan.view_window.start_ms - recording.start_ms) // 1000,
            "view_duration_s": (plan.view_window.end_ms - plan.view_window.start_ms) // 1000,
            "factor": args.factor,
        },
        "lines": {
            CHAT_FILE: chat_lines,
            VIEWER_FILE: viewer_lines,
            "invalid_chat_lines_skipped": skipped[CHAT_TOPIC],
            "invalid_viewer_lines_skipped": skipped[VIEWER_TOPIC],
        },
        "injections": [
            {
                "kind": "chat_spam",
                "channel": plan.spam_channel,
                "start_ts_ms": plan.spam_window.start_ms,
                "end_ts_ms": plan.spam_window.end_ms,
                "messages": len(spam.events),
                "identical_messages": spam.identical,
                "near_identical_messages": len(spam.events) - spam.identical,
                "bot_user_ids": [bot.user_id for bot in bots],
            },
            {
                "kind": "view_bots",
                "channel": plan.view_channel,
                "start_ts_ms": plan.view_window.start_ms,
                "end_ts_ms": plan.view_window.end_ms,
                "factor": args.factor,
                "changed_events": counts["changed"],
            },
        ],
    }
    (folder / TRUTH_FILE).write_text(json.dumps(truth, indent=2, ensure_ascii=False) + "\n",
                                     encoding="utf-8")
    return truth


def print_summary(truth: dict) -> None:
    chosen, lines = truth["parameters"], truth["lines"]
    spam, views = truth["injections"]
    for name, text in (
        ("spam", f"{chosen['bots']} bots, one message per {chosen['interval_s']}s each -> "
                 f"{spam['messages']} messages ({spam['identical_messages']} identical, "
                 f"{spam['near_identical_messages']} near-identical)"),
        ("view", f"viewer counts x {chosen['factor']:g} -> {views['changed_events']} events changed"),
    ):
        start, duration = chosen[f"{name}_start_s"], chosen[f"{name}_duration_s"]
        log(f"[{name}] channel {chosen[f'{name}_channel']}, {time_text(start * 1000)} to "
            f"{time_text((start + duration) * 1000)} after the start: {text}")
    if chosen["spam_channel"] == chosen["view_channel"] and (
            spam["start_ts_ms"] < views["end_ts_ms"] and views["start_ts_ms"] < spam["end_ts_ms"]):
        log("[inject] warning: both windows overlap in one channel, so the two effects can hide each other")
    log(f"[inject] seed {truth['seed']} | {CHAT_FILE}: {lines[CHAT_FILE]} lines "
        f"({lines['invalid_chat_lines_skipped']} invalid skipped) | {VIEWER_FILE}: {lines[VIEWER_FILE]} lines "
        f"({lines['invalid_viewer_lines_skipped']} invalid skipped)")


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    out = RECORDINGS_DIR / args.out
    if out.exists():
        raise SystemExit(f"{out} already exists. Choose another name for --out.")
    folder = recording_folder(args)
    files = {topic: path for path, topic in find_files(folder)}
    if len(files) < 2:
        raise SystemExit(f"{folder} must contain a chat file and a viewer count file.")
    chat_path, viewer_path = files[CHAT_TOPIC], files[VIEWER_TOPIC]
    recording = scan(chat_path, viewer_path)
    plan = make_plan(recording, args)

    # Renamed at the end, so a crash never leaves a half-written session behind.
    # A session name cannot contain ".", so this is never a real session.
    unfinished = RECORDINGS_DIR / f"{args.out}.tmp"
    try:
        unfinished.mkdir(parents=True)
    except FileExistsError:
        raise SystemExit(f"{unfinished} is left over from an interrupted run. Delete it first.") from None
    try:
        truth = inject(chat_path, viewer_path, unfinished, recording, plan, args)
        unfinished.rename(out)
    except BaseException:                  # also Ctrl+C
        shutil.rmtree(unfinished, ignore_errors=True)
        raise
    print_summary(truth)
    log(f"[inject] written to {out}")


if __name__ == "__main__":
    main()
