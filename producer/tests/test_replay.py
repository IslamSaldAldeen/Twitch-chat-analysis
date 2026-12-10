"""Tests for replay, without Kafka and with a simulated clock.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import contextlib
import io
import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

import replay
from recorder import RECORDINGS_DIR
from replay import (Replay, find_files, merge_items, parse_args, read_items, recording_folder,
                    send_time, shift_event, shift_iso, shift_offset_ms)

CHAT, VIEWERS = "chat-messages", "viewer-counts"


def line(n: int, ts_ms: int | None, **more) -> bytes:
    """One recorded line; n identifies the event in the checks."""
    return json.dumps({"channel": "chan", "ts_ms": ts_ms, "n": n, **more}).encode("utf-8") + b"\n"


def items(lines: list[bytes], topic: str = CHAT) -> list:
    return list(read_items(lines, topic, Counter()))


def ids(merged) -> list[int]:
    return [item.event["n"] for item in merged]


class ReadItemsTest(unittest.TestCase):

    def test_value_is_the_recorded_line_unchanged(self):
        value = json.dumps({"channel": "c", "ts_ms": 5, "text": "Pokémon   😀"},
                           ensure_ascii=False).encode("utf-8")
        for end in (b"\n", b"\r\n", b""):
            item, = read_items(io.BytesIO(value + end), CHAT, Counter())
            self.assertEqual(item.value, value)
            self.assertEqual(item.position_ms, 5)

    def test_invalid_lines_are_skipped_and_counted(self):
        skipped = Counter()
        bad = [b'{"channel": "c", "ts\n', b"\xff\xfe\n", b"[1]\n", b'{"ts_ms": 1}\n',
               b'{"channel": "c", "ts_ms": "1"}\n']
        result = list(read_items([line(1, 10), *bad, b"\n", line(2, 20)], CHAT, skipped))
        self.assertEqual(ids(result), [1, 2])
        self.assertEqual(skipped[CHAT], len(bad))     # the empty line is not counted

    def test_null_ts_takes_the_previous_position(self):
        result = items([line(1, None), line(2, 100), line(3, None), line(4, 200)])
        self.assertEqual([item.position_ms for item in result], [0, 100, 100, 200])


class SourceTest(unittest.TestCase):

    def test_session_is_a_folder_in_recordings(self):
        args = parse_args(["--session", "evening1"])
        self.assertEqual(recording_folder(args), RECORDINGS_DIR / "evening1")

    def test_path_is_used_as_it_is(self):
        args = parse_args(["--path", "../data/sample"])
        self.assertEqual(recording_folder(args), Path("../data/sample"))

    def test_exactly_one_source_is_required(self):
        for argv in ([], ["--session", "evening1", "--path", "../data/sample"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    parse_args(argv)


class FindFilesTest(unittest.TestCase):

    def find(self, *names: str) -> dict[str, str]:
        """Create these files in a temporary folder and return {file name: topic} found there."""
        with tempfile.TemporaryDirectory() as folder:
            for name in names:
                (Path(folder) / name).touch()
            return {path.name: topic for path, topic in find_files(Path(folder))}

    def test_recording_names(self):
        self.assertEqual(self.find("chat_messages.jsonl", "viewer_counts.jsonl"),
                         {"chat_messages.jsonl": CHAT, "viewer_counts.jsonl": VIEWERS})

    def test_sample_names(self):
        self.assertEqual(self.find("chat_sample.jsonl", "viewer_counts_sample.jsonl"),
                         {"chat_sample.jsonl": CHAT, "viewer_counts_sample.jsonl": VIEWERS})

    def test_recording_names_win_and_are_not_mixed_with_sample_names(self):
        self.assertEqual(self.find("chat_messages.jsonl", "chat_sample.jsonl", "viewer_counts_sample.jsonl"),
                         {"chat_messages.jsonl": CHAT})

    def test_one_file_is_enough(self):
        self.assertEqual(self.find("viewer_counts.jsonl"), {"viewer_counts.jsonl": VIEWERS})
        self.assertEqual(self.find("chat_sample.jsonl"), {"chat_sample.jsonl": CHAT})

    def test_no_files(self):
        self.assertEqual(self.find("other.jsonl"), {})
        self.assertEqual(find_files(Path("no/such/folder")), [])


class MergeTest(unittest.TestCase):

    def test_two_files_are_merged_by_time(self):
        chat = items([line(1, 100), line(3, 300), line(5, 500)])
        viewers = items([line(2, 200), line(4, 400)], VIEWERS)
        merged = list(merge_items(viewers, chat))
        self.assertEqual(ids(merged), [1, 2, 3, 4, 5])
        self.assertEqual([item.topic for item in merged], [CHAT, VIEWERS, CHAT, VIEWERS, CHAT])

    def test_order_inside_a_file_never_changes(self):
        chat = items([line(1, 100), line(2, 300), line(3, 250), line(4, None), line(5, 400)])
        viewers = items([line(6, 350)], VIEWERS)
        self.assertEqual(ids(merge_items(viewers, chat)), [1, 2, 3, 4, 6, 5])

    def test_files_are_not_loaded_into_memory(self):
        read = []

        def endless():
            n = 0
            while True:
                n += 1
                read.append(n)
                yield line(n, n)

        merged = merge_items(read_items(endless(), CHAT, Counter()))
        for _ in range(3):
            next(merged)
        self.assertLessEqual(len(read), 4)


class SendTimeTest(unittest.TestCase):

    def test_speed_compresses_the_sending_time(self):
        for speed, expected in ((1, 160.0), (10, 106.0), (50, 101.2)):
            self.assertAlmostEqual(send_time(100.0, 5000, 65000, speed), expected)

    def test_first_event_is_sent_at_the_start(self):
        self.assertEqual(send_time(100.0, 5000, 5000, 10), 100.0)

    def test_earlier_event_is_already_due(self):
        self.assertLess(send_time(100.0, 5000, 4000, 1), 100.0)


class ShiftTest(unittest.TestCase):

    def test_offset_is_in_whole_seconds(self):
        self.assertEqual(shift_offset_ms(1_000_700, 100), 1_001_000)

    def test_started_at_keeps_its_format(self):
        self.assertEqual(shift_iso("2026-11-24T23:59:30Z", 60_000), "2026-11-25T00:00:30Z")

    def test_viewer_event(self):
        event = {"channel": "c", "viewer_count": 5, "category": None, "ts_ms": 1000,
                 "stream_id": "1", "started_at": "2026-11-24T01:26:01Z"}
        shifted = shift_event(event, 2000)
        self.assertEqual(shifted, {**event, "ts_ms": 3000, "started_at": "2026-11-24T01:26:03Z"})
        self.assertEqual(list(shifted), list(event))  # same field order
        self.assertEqual(event["ts_ms"], 1000)        # the original is not changed

    def test_null_ts_stays_null(self):
        self.assertIsNone(shift_event({"channel": "c", "ts_ms": None}, 2000)["ts_ms"])


class FakeClock:
    """Replaces the time module: sleeping only moves the clock forward."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def time(self) -> float:
        return 5_000_000.0 + self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeProducer:
    def __init__(self, clock: FakeClock):
        self.clock = clock
        self.sent = []                     # (seconds since the start, topic, key, value)

    def send(self, topic, key, value):
        self.sent.append((round(self.clock.now - 1000, 3), topic, key, value))
        return mock.Mock()

    def flush(self, timeout=None):
        pass


class ReplayTest(unittest.TestCase):

    def run_replay(self, lines: list[bytes], speed: int = 1, shift: bool = False):
        clock = FakeClock()
        producer = FakeProducer(clock)
        self.logs = []
        with mock.patch.object(replay, "time", clock), mock.patch.object(replay, "log", self.logs.append):
            runner = Replay(producer, speed, shift)
            runner.run(items(lines))
        return runner, producer.sent

    def test_events_are_sent_on_schedule_and_late_ones_at_once(self):
        lines = [line(1, 100_000), line(2, 120_000), line(3, 110_000), line(4, None), line(5, 130_000)]
        _, sent = self.run_replay(lines, speed=10)
        self.assertEqual([when for when, *_ in sent], [0, 2, 2, 2, 3])

    def test_null_ts_at_the_start_does_not_set_the_start_time(self):
        runner, sent = self.run_replay([line(1, None), line(2, 100_000), line(3, 105_000)])
        self.assertEqual([when for when, *_ in sent], [0, 0, 5])
        self.assertEqual(runner.null_ts, 1)

    def test_key_and_value_without_shift(self):
        recorded = line(1, 100_000)
        _, sent = self.run_replay([recorded])
        self.assertEqual(sent, [(0, CHAT, b"chan", recorded.rstrip())])

    def test_shift_to_now_keeps_the_gaps(self):
        _, sent = self.run_replay([line(1, 100_000), line(2, 160_000)], speed=10, shift=True)
        times = [json.loads(value)["ts_ms"] for *_, value in sent]
        self.assertEqual(times, [5_001_000_000, 5_001_060_000])

    def test_progress_is_printed_during_a_long_gap(self):
        self.run_replay([line(1, 0), line(2, 35_000)])
        self.assertEqual(len(self.logs), 3)
        self.assertIn("next event in 25s", self.logs[0])


if __name__ == "__main__":
    unittest.main()
