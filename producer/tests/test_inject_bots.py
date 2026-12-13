"""Tests for inject_bots, with fixed random seeds and temporary folders.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import argparse
import contextlib
import io
import json
import random
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import mock

import chat_events
import inject_bots
import viewer_events
from chat_events import to_chat_event
from inject_bots import (EMOTE_WORDS, JITTER_SHARE, PUNCTUATION, SPAM_TEMPLATE, Window,
                         change_one_letter, change_viewers, duration_ms, main, make_bots,
                         make_message, make_spam, make_variant, parse_args, send_times, time_text)
from irc_parser import parse_line
from recorder import CHAT_FILE, VIEWER_FILE
from replay import find_files

START = 1_796_858_000_000
INTERVAL = 20_000
WINDOW = Window(START, START + 120_000)
SEEDS = range(50)


class WindowTest(unittest.TestCase):

    def test_start_is_inside_and_end_is_not(self):
        self.assertFalse(WINDOW.contains(WINDOW.start_ms - 1))
        self.assertTrue(WINDOW.contains(WINDOW.start_ms))
        self.assertTrue(WINDOW.contains(WINDOW.end_ms - 1))
        self.assertFalse(WINDOW.contains(WINDOW.end_ms))

    def test_missing_time_is_outside(self):
        self.assertFalse(WINDOW.contains(None))


class BotsTest(unittest.TestCase):

    def test_accounts_are_distinct(self):
        bots = make_bots(1500)
        self.assertEqual(len({bot.user_id for bot in bots}), 1500)
        self.assertEqual(len({bot.username for bot in bots}), 1500)

    def test_accounts_cannot_be_real(self):
        for bot in make_bots(3):
            self.assertRegex(bot.user_id, r"^\d{15}$")    # real ids have about 10 digits or fewer
            self.assertIn("-", bot.username)              # not allowed in a Twitch name


class VariantTest(unittest.TestCase):

    def test_change_one_letter(self):
        for seed in SEEDS:
            text = change_one_letter(SPAM_TEMPLATE, random.Random(seed))
            self.assertEqual(len(text), len(SPAM_TEMPLATE))
            different = [(old, new) for old, new in zip(SPAM_TEMPLATE, text) if old != new]
            self.assertEqual(len(different), 1)
            old, new = different[0]
            self.assertNotEqual(old.lower(), new.lower())  # more than a change of case

    def test_variant_is_one_of_the_four_kinds(self):
        kinds = set()
        for seed in SEEDS:
            text = make_variant(SPAM_TEMPLATE, random.Random(seed))
            self.assertNotEqual(text, SPAM_TEMPLATE)
            if text in [f"{SPAM_TEMPLATE} {word}" for word in EMOTE_WORDS]:
                kinds.add("emote")
            elif text in [SPAM_TEMPLATE + end for end in PUNCTUATION]:
                kinds.add("punctuation")
            elif text in (SPAM_TEMPLATE.upper(), SPAM_TEMPLATE.lower()):
                kinds.add("case")
            else:
                self.assertEqual(sum(a != b for a, b in zip(SPAM_TEMPLATE, text)), 1, text)
                self.assertEqual(len(text), len(SPAM_TEMPLATE))
                kinds.add("letter")
        self.assertEqual(kinds, {"emote", "letter", "punctuation", "case"})


class SendTimesTest(unittest.TestCase):

    def test_times_are_inside_the_window_and_increasing(self):
        for seed in SEEDS:
            times = send_times(WINDOW, INTERVAL, random.Random(seed))
            self.assertTrue(all(WINDOW.contains(ts_ms) for ts_ms in times))
            self.assertEqual(times, sorted(set(times)))

    def test_one_message_per_interval(self):
        for seed in SEEDS:
            self.assertEqual(len(send_times(WINDOW, INTERVAL, random.Random(seed))), 6)

    def test_rate_is_steady_but_not_exact(self):
        times = send_times(WINDOW, INTERVAL, random.Random(1))
        gaps = [later - earlier for earlier, later in zip(times, times[1:])]
        for gap in gaps:
            self.assertAlmostEqual(gap, INTERVAL, delta=JITTER_SHARE * INTERVAL + 1)
        self.assertGreater(len(set(gaps)), 1)

    def test_bots_do_not_post_at_the_same_moment(self):
        rng = random.Random(1)
        self.assertGreater(len({send_times(WINDOW, INTERVAL, rng)[0] for _ in range(20)}), 15)

    def test_a_cut_last_interval_never_passes_the_end(self):
        window = Window(START, START + 50_000)            # two and a half intervals
        counts = set()
        for seed in SEEDS:
            times = send_times(window, INTERVAL, random.Random(seed))
            self.assertLess(times[-1], window.end_ms)
            counts.add(len(times))
        self.assertEqual(counts, {2, 3})


class MessageTest(unittest.TestCase):

    def test_same_shape_as_a_real_message(self):
        """A message without badges and emotes, as the producer writes it."""
        real = to_chat_event(parse_line(
            "@badges=;display-name=Bar;emotes=;first-msg=0;id=m-1;tmi-sent-ts=1000;user-id=42 "
            ":bar!bar@bar.tmi.twitch.tv PRIVMSG #chan :hello"
        ))
        bot, = make_bots(1)
        fake = make_message("chan", bot, 1000, "hello", False, random.Random(1))
        self.assertEqual(list(fake), list(real))          # same fields in the same order
        self.assertEqual(tuple(fake), chat_events.FIELDS)
        own = {"msg_id", "user_id", "username"}
        self.assertEqual({key: value for key, value in fake.items() if key not in own},
                         {key: value for key, value in real.items() if key not in own})

    def test_ids(self):
        bot, = make_bots(1)
        event = make_message("chan", bot, 1000, "hello", True, random.Random(1))
        self.assertEqual((event["user_id"], event["username"]), bot)
        self.assertEqual(uuid.UUID(event["msg_id"]).version, 4)
        self.assertIs(event["is_first_msg"], True)


class SpamTest(unittest.TestCase):

    def setUp(self):
        self.bots = make_bots(50)
        self.spam = self.make(seed=1)

    def make(self, seed: int):
        return make_spam("chan", self.bots, WINDOW, INTERVAL, random.Random(seed))

    def test_every_bot_posts(self):
        self.assertEqual(len(self.spam.events), 50 * 6)
        self.assertEqual({event["user_id"] for event in self.spam.events},
                         {bot.user_id for bot in self.bots})

    def test_events_are_in_time_order(self):
        times = [event["ts_ms"] for event in self.spam.events]
        self.assertEqual(times, sorted(times))

    def test_about_half_are_identical(self):
        copies = sum(event["text"] == SPAM_TEMPLATE for event in self.spam.events)
        self.assertEqual(copies, self.spam.identical)     # variants are never counted as copies
        self.assertAlmostEqual(copies / len(self.spam.events), 0.5, delta=0.1)

    def test_only_the_first_message_of_each_bot_is_marked(self):
        seen = set()
        for event in self.spam.events:
            self.assertIs(event["is_first_msg"], event["user_id"] not in seen)
            seen.add(event["user_id"])

    def test_message_ids_are_unique(self):
        self.assertEqual(len({event["msg_id"] for event in self.spam.events}), len(self.spam.events))

    def test_same_seed_gives_the_same_messages(self):
        self.assertEqual(self.make(seed=1), self.spam)
        self.assertNotEqual(self.make(seed=2), self.spam)


class ChangeViewersTest(unittest.TestCase):

    def event(self, **changes) -> dict:
        return {"channel": "chan", "viewer_count": 101, "category": None, "ts_ms": WINDOW.start_ms,
                "stream_id": "1", "started_at": "2026-12-09T14:57:30Z", **changes}

    def test_only_the_count_changes(self):
        event = self.event()
        changed = change_viewers(event, "chan", WINDOW, 3)
        self.assertEqual(changed, {**event, "viewer_count": 303})
        self.assertEqual(tuple(changed), viewer_events.FIELDS)
        self.assertEqual(event["viewer_count"], 101)      # the original is not changed

    def test_count_stays_an_integer(self):
        count = change_viewers(self.event(), "chan", WINDOW, 1.5)["viewer_count"]
        self.assertIs(type(count), int)

    def test_other_events_stay_the_same(self):
        for event in (self.event(channel="other"), self.event(ts_ms=WINDOW.start_ms - 1),
                      self.event(ts_ms=WINDOW.end_ms), self.event(ts_ms=None)):
            self.assertIs(change_viewers(event, "chan", WINDOW, 3), event)


class OptionsTest(unittest.TestCase):

    def test_durations(self):
        for value, expected in (("90s", 90_000), ("30m", 1_800_000), ("1h30m", 5_400_000),
                                ("1h15m30s", 4_530_000), ("0s", 0)):
            self.assertEqual(duration_ms(value), expected)

    def test_invalid_durations(self):
        for value in ("", "30", "m", "-5m", "1.5h", "5m1h", "5 m"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=repr(value)):
                duration_ms(value)

    def test_time_text_is_the_reverse(self):
        for value in ("0s", "45s", "30m", "1h15m30s"):
            self.assertEqual(time_text(duration_ms(value)), value)

    def test_channels_are_written_like_in_the_events(self):
        args = parse_args(["--session", "a", "--out", "b", "--spam-channel", "#TheBurntPeanut"])
        self.assertEqual(args.spam_channel, "theburntpeanut")

    def test_invalid_options(self):
        valid = ["--session", "a", "--out", "b"]
        for argv in (["--session", "a"], ["--out", "b"], [*valid, "--path", "c"],
                     ["--session", "a", "--out", "../b"], [*valid, "--bots", "0"],
                     [*valid, "--interval", "0s"], [*valid, "--spam-duration", "0s"],
                     [*valid, "--factor", "1"], [*valid, "--factor", "nan"], [*valid, "--factor", "inf"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    parse_args(argv)


def as_line(event: dict) -> bytes:
    return json.dumps(event, ensure_ascii=False).encode("utf-8") + b"\n"


def chat_line(channel: str, seconds: int, event_type: str = "message") -> bytes:
    event = dict.fromkeys(chat_events.FIELDS)
    event.update(type=event_type, channel=channel, ts_ms=START + seconds * 1000, user_id="42",
                 msg_id=f"{channel}-{seconds}", username="Pokémon", text="hi 😀")
    return as_line(event)


def viewer_line(channel: str, seconds: int) -> bytes:
    return as_line({"channel": channel, "viewer_count": 100, "category": None,
                    "ts_ms": START + seconds * 1000, "stream_id": "1",
                    "started_at": "2026-12-09T14:57:30Z"})


class ScriptTest(unittest.TestCase):
    """Runs the whole script on a recording of 10 minutes:

    big      chat every 2 s, live all the time
    offline  chat every second, no viewer events
    small    chat every 10 s, live all the time
    """

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.recordings = Path(temporary.name) / "recordings"
        self.source = Path(temporary.name) / "source"
        self.source.mkdir()
        self.chat = [chat_line(channel, seconds) for seconds in range(601)
                     for channel, step in (("big", 2), ("offline", 1), ("small", 10))
                     if seconds % step == 0]
        self.viewers = [viewer_line(channel, seconds) for seconds in range(5, 600, 60)
                        for channel in ("big", "small")]
        self.save()

        self.logs = []
        for name, value in (("RECORDINGS_DIR", self.recordings), ("log", self.logs.append)):
            patch = mock.patch.object(inject_bots, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def save(self, chat_name: str = CHAT_FILE, viewer_name: str = VIEWER_FILE) -> None:
        (self.source / chat_name).write_bytes(b"".join(self.chat))
        (self.source / viewer_name).write_bytes(b"".join(self.viewers))

    def run_script(self, *options: str, out: str = "bots") -> Path:
        main(["--path", str(self.source), "--out", out, *options])
        return self.recordings / out

    def assert_fails(self, message: str, *options: str) -> None:
        with self.assertRaisesRegex(SystemExit, message):
            self.run_script(*options)
        # Nothing is left behind
        self.assertEqual(list(self.recordings.glob("*")), [])

    def truth(self, folder: Path) -> dict:
        return json.loads((folder / "ground_truth.json").read_text(encoding="utf-8"))

    def lines(self, path: Path) -> list[bytes]:
        return path.read_bytes().splitlines(keepends=True)

    def split_chat(self, folder: Path) -> tuple[list[bytes], list[dict]]:
        """Return the real lines and the injected events of the new chat file."""
        real, fake = [], []
        for line in self.lines(folder / CHAT_FILE):
            if b'"injected-bot-' in line:
                fake.append(json.loads(line))
            else:
                real.append(line)
        return real, fake

    def test_new_session_has_the_three_files(self):
        folder = self.run_script()
        self.assertEqual({path.name for path in folder.iterdir()},
                         {CHAT_FILE, VIEWER_FILE, "ground_truth.json"})
        self.assertEqual({path.name for path, _ in find_files(folder)}, {CHAT_FILE, VIEWER_FILE})
        self.assertEqual([path.name for path in self.recordings.iterdir()], ["bots"])

    def test_source_is_not_changed(self):
        self.run_script()
        self.assertEqual(self.lines(self.source / CHAT_FILE), self.chat)
        self.assertEqual(self.lines(self.source / VIEWER_FILE), self.viewers)
        self.assertEqual(len(list(self.source.iterdir())), 2)

    def test_defaults(self):
        """The busiest live channel, and windows at 25% and 60% of the recording, 20% long."""
        spam, views = self.truth(self.run_script())["injections"]
        for injection, channel, start_s in ((spam, "big", 150), (views, "big", 360)):
            self.assertEqual(injection["channel"], channel)
            self.assertEqual(injection["start_ts_ms"], START + start_s * 1000)
            self.assertEqual(injection["end_ts_ms"], START + (start_s + 120) * 1000)

    def test_real_chat_keeps_its_order_and_bytes(self):
        # Not the producer's format, and out of order: both must survive
        odd = b'{"ts_ms":%d,  "channel":"big", "text":"\\u2028 \\u00e9"}\n' % (START + 190_000)
        self.chat.insert(self.chat.index(chat_line("big", 200)), odd)
        self.save()
        real, fake = self.split_chat(self.run_script())
        self.assertEqual(real, self.chat)
        self.assertEqual(len(fake), 50 * 6)

    def test_spam_is_merged_by_time(self):
        folder = self.run_script()
        times = [json.loads(line)["ts_ms"] for line in self.lines(folder / CHAT_FILE)]
        self.assertEqual(times, sorted(times))

    def test_ground_truth_matches_the_chat(self):
        folder = self.run_script("--spam-channel", "small", "--bots", "3")
        truth = self.truth(folder)
        spam = truth["injections"][0]
        _, fake = self.split_chat(folder)
        self.assertEqual(spam["kind"], "chat_spam")
        self.assertEqual({event["channel"] for event in fake}, {"small"})
        self.assertEqual({event["user_id"] for event in fake}, set(spam["bot_user_ids"]))
        self.assertEqual(len(spam["bot_user_ids"]), 3)
        self.assertTrue(all(spam["start_ts_ms"] <= event["ts_ms"] < spam["end_ts_ms"] for event in fake))
        self.assertEqual(spam["messages"], len(fake))
        copies = sum(event["text"] == SPAM_TEMPLATE for event in fake)
        self.assertEqual(spam["identical_messages"], copies)
        self.assertEqual(spam["near_identical_messages"], len(fake) - copies)
        self.assertEqual(truth["lines"][CHAT_FILE], len(self.chat) + len(fake))

    def test_ground_truth_matches_the_viewer_counts(self):
        folder = self.run_script("--view-channel", "small", "--factor", "2.5")
        truth = self.truth(folder)
        views = truth["injections"][1]
        new = self.lines(folder / VIEWER_FILE)
        self.assertEqual(len(new), len(self.viewers))     # no event is added
        self.assertEqual(truth["lines"][VIEWER_FILE], len(new))
        changed = 0
        for old_line, new_line in zip(self.viewers, new):
            event = json.loads(old_line)
            if event["channel"] == "small" and views["start_ts_ms"] <= event["ts_ms"] < views["end_ts_ms"]:
                changed += 1
                self.assertEqual(new_line, as_line({**event, "viewer_count": 250}))
            else:
                self.assertEqual(new_line, old_line)
        self.assertEqual(changed, 2)
        self.assertEqual((views["kind"], views["factor"], views["changed_events"]), ("view_bots", 2.5, 2))

    def test_windows_from_the_options(self):
        truth = self.truth(self.run_script("--spam-start", "1m", "--spam-duration", "90s",
                                           "--view-start", "0s", "--view-duration", "10m"))
        spam, views = truth["injections"]
        self.assertEqual((spam["start_ts_ms"], spam["end_ts_ms"]), (START + 60_000, START + 150_000))
        self.assertEqual((views["start_ts_ms"], views["end_ts_ms"]), (START, START + 600_000))

    def test_everything_chosen_is_saved(self):
        truth = self.truth(self.run_script("--seed", "7"))
        self.assertEqual(truth["source"], self.source.as_posix())
        self.assertEqual(truth["seed"], 7)
        self.assertEqual((truth["recording_start_ts_ms"], truth["recording_end_ts_ms"]),
                         (START, START + 600_000))
        self.assertEqual(truth["parameters"], {
            "spam_channel": "big", "spam_start_s": 150, "spam_duration_s": 120, "bots": 50,
            "interval_s": 20, "spam_template": SPAM_TEMPLATE, "view_channel": "big",
            "view_start_s": 360, "view_duration_s": 120, "factor": 3.0,
        })

    def test_same_command_gives_the_same_files(self):
        first, second, other = (self.run_script("--seed", seed, out=out)
                                for seed, out in (("1", "a"), ("1", "b"), ("2", "c")))
        for name in (CHAT_FILE, VIEWER_FILE, "ground_truth.json"):
            self.assertEqual((first / name).read_bytes(), (second / name).read_bytes())
        self.assertNotEqual((first / CHAT_FILE).read_bytes(), (other / CHAT_FILE).read_bytes())

    def test_sample_file_names(self):
        for name in (CHAT_FILE, VIEWER_FILE):
            (self.source / name).unlink()
        self.save("chat_sample.jsonl", "viewer_counts_sample.jsonl")
        real, _ = self.split_chat(self.run_script())      # written with the recording names
        self.assertEqual(real, self.chat)

    def test_invalid_lines_are_skipped_and_counted(self):
        self.chat.insert(5, b'{"channel": "big", "ts\n')
        self.save()
        truth = self.truth(self.run_script())
        self.assertEqual(truth["lines"]["invalid_chat_lines_skipped"], 1)
        self.assertEqual(truth["lines"][CHAT_FILE], len(self.chat) - 1 + 300)

    def test_spam_in_a_channel_without_viewer_events(self):
        folder = self.run_script("--spam-channel", "offline")
        _, fake = self.split_chat(folder)
        self.assertEqual({event["channel"] for event in fake}, {"offline"})

    def test_overlapping_windows_give_a_warning(self):
        overlap = ["--spam-start", "1m", "--view-start", "1m"]
        for options, warned in (([], False), (overlap, True),
                                ([*overlap, "--view-channel", "small"], False)):
            with self.subTest(options=options):
                self.logs.clear()
                self.run_script(*options, out=f"bots{len(list(self.recordings.glob('*')))}")
                self.assertEqual(any("warning" in line for line in self.logs), warned)

    def test_existing_session_is_refused(self):
        existing = self.recordings / "bots"
        existing.mkdir(parents=True)
        (existing / "keep.txt").write_text("mine")
        with self.assertRaisesRegex(SystemExit, "already exists"):
            self.run_script()
        self.assertEqual([path.name for path in existing.iterdir()], ["keep.txt"])

    def test_window_outside_the_recording(self):
        self.assert_fails("spam window .* outside", "--spam-start", "30m")
        self.assert_fails("view window .* outside", "--view-start", "9m", "--view-duration", "2m")

    def test_channel_without_events_in_the_window(self):
        self.assert_fails("nobody has no chat messages", "--spam-channel", "nobody")
        self.assert_fails("offline has no viewer events", "--view-channel", "offline")
        # Live, but the polls are at 5 s, 65 s, ...
        self.assert_fails("big has no viewer events", "--view-channel", "big", "--spam-channel", "big",
                          "--view-start", "10s", "--view-duration", "30s")

    def test_other_chat_events_do_not_count_as_chat(self):
        self.chat.append(chat_line("banned", 200, "timeout_ban"))
        self.save()
        self.assert_fails("banned has no chat messages", "--spam-channel", "banned")

    def test_no_channel_fits_the_defaults(self):
        self.viewers = [viewer_line("big", 5)]
        self.save()
        self.assert_fails("No channel has chat")

    def test_spam_window_shorter_than_the_interval(self):
        self.assert_fails("shorter than --interval", "--spam-duration", "10s")

    def test_both_files_are_required(self):
        (self.source / VIEWER_FILE).unlink()
        self.assert_fails("must contain a chat file and a viewer count file")

    def test_empty_recording(self):
        self.chat = self.viewers = []
        self.save()
        self.assert_fails("no events")

    def test_interrupted_run_leaves_nothing_behind(self):
        with mock.patch.object(inject_bots, "add_viewers", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.run_script()
        self.assertEqual(list(self.recordings.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
