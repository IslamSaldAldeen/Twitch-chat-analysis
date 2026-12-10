"""Publish a recorded session to Kafka again, with the original timing or faster.

Run from the producer/ folder:
    python replay.py --session <session> --speed <1|10|50> [--shift-to-now]
    python replay.py --path ../data/sample --speed <1|10|50> [--shift-to-now]

Record a session with the --record option of chat_producer.py and viewer_poller.py.
Settings come from the .env file in the project root:
    KAFKA_BOOTSTRAP_SERVERS  e.g. localhost:9092
"""

import argparse
import heapq
import json
import os
import threading
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import NamedTuple

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

from chat_producer import TOPIC as CHAT_TOPIC, log
from recorder import CHAT_FILE, RECORDINGS_DIR, VIEWER_FILE, session_name
from viewer_poller import KAFKA_TIMEOUT_S, TOPIC as VIEWER_TOPIC

FILES = ((VIEWER_FILE, VIEWER_TOPIC), (CHAT_FILE, CHAT_TOPIC))
# Names in data/sample/, used for a folder without the files above
SAMPLE_FILES = (("viewer_counts_sample.jsonl", VIEWER_TOPIC), ("chat_sample.jsonl", CHAT_TOPIC))
PROGRESS_INTERVAL_S = 10
# Longest single sleep, so progress lines and Ctrl+C also work in a long gap
MAX_SLEEP_S = 0.5


class Item(NamedTuple):
    """One recorded event."""
    position_ms: int                       # its ts_ms, or the previous one if ts_ms is null
    topic: str
    event: dict
    value: bytes                           # the recorded line, exactly as it was sent to Kafka


def read_items(lines: Iterable[bytes], topic: str, skipped: Counter) -> Iterator[Item]:
    """Turn the lines of one file into items, in file order. Invalid lines are only counted."""
    position_ms = 0
    for line in lines:
        value = line.rstrip(b"\r\n")
        if not value:
            continue
        try:
            event = json.loads(value)
        except ValueError:                 # e.g. a line cut off when the recording was killed
            event = None
        if (not isinstance(event, dict) or not isinstance(event.get("channel"), str)
                or type(event.get("ts_ms")) not in (int, type(None))):
            skipped[topic] += 1
            continue
        if event.get("ts_ms") is not None:
            position_ms = event["ts_ms"]
        yield Item(position_ms, topic, event, value)


def read_file(path: Path, topic: str, skipped: Counter) -> Iterator[Item]:
    with open(path, "rb") as file:         # a binary file is split on \n only
        yield from read_items(file, topic, skipped)


def find_files(folder: Path) -> list[tuple[Path, str]]:
    """Return the (file, topic) pairs to replay. Recording and sample names are never mixed."""
    for names in (FILES, SAMPLE_FILES):
        files = [(folder / name, topic) for name, topic in names if (folder / name).is_file()]
        if files:
            return files
    return []


def merge_items(*streams: Iterable[Item]) -> Iterator[Item]:
    """Merge the streams by time. The order inside each stream never changes."""
    return heapq.merge(*streams, key=lambda item: item.position_ms)


def send_time(start: float, first_ms: int, position_ms: int, speed: int) -> float:
    """Clock time (seconds) at which an event is due, when the replay started at 'start'."""
    return start + (position_ms - first_ms) / 1000 / speed


def shift_offset_ms(now_ms: int, first_ms: int) -> int:
    """Offset that moves the first event to now, in whole seconds because started_at has no ms."""
    return round((now_ms - first_ms) / 1000) * 1000


def shift_iso(value: str, offset_ms: int) -> str:
    """Shift '2026-11-24T01:26:01Z' and keep the format."""
    # Python 3.10 cannot read the "Z"
    moment = datetime.fromisoformat(value.replace("Z", "+00:00")) + timedelta(milliseconds=offset_ms)
    return moment.isoformat().replace("+00:00", "Z")


def shift_event(event: dict, offset_ms: int) -> dict:
    """Return a copy of the event with ts_ms and (viewer events) started_at shifted."""
    shifted = dict(event)
    if shifted.get("ts_ms") is not None:
        shifted["ts_ms"] += offset_ms
    if shifted.get("started_at") is not None:
        shifted["started_at"] = shift_iso(shifted["started_at"], offset_ms)
    return shifted


class Replay:
    """Sends the items to Kafka on schedule and counts the results."""

    def __init__(self, producer: KafkaProducer, speed: int, shift_to_now: bool):
        self.sent = Counter()              # per topic, handed to Kafka
        self.null_ts = 0
        self.confirmed = 0
        self.failed = 0
        self._producer = producer
        self._speed = speed
        self._shift_to_now = shift_to_now
        self._lock = threading.Lock()      # Kafka callbacks run in another thread
        self._began = self._window_start = time.monotonic()
        self._window_sent = 0
        self._position_s = 0.0
        self._late_s = 0.0

    def run(self, items: Iterable[Item]) -> None:
        """Send all items. Raises KafkaError when Kafka does not accept them."""
        start = first_ms = None
        offset_ms = 0
        for item in items:
            has_time = item.event.get("ts_ms") is not None
            if not has_time:
                self.null_ts += 1
            if first_ms is None and has_time:
                first_ms = item.position_ms
                start = time.monotonic()
                if self._shift_to_now:
                    offset_ms = shift_offset_ms(int(time.time() * 1000), first_ms)
            if first_ms is not None:
                self._wait_until(send_time(start, first_ms, item.position_ms, self._speed))
                self._position_s = (item.position_ms - first_ms) / 1000
            self._send(item, offset_ms)
            self._maybe_print()

    def _wait_until(self, due: float) -> None:
        self._late_s = max(0.0, time.monotonic() - due)
        while (remaining := due - time.monotonic()) > 0:
            time.sleep(min(remaining, MAX_SLEEP_S))
            self._maybe_print(next_in_s=due - time.monotonic())

    def _send(self, item: Item, offset_ms: int) -> None:
        value = item.value
        if offset_ms:
            event = shift_event(item.event, offset_ms)
            value = json.dumps(event, ensure_ascii=False).encode("utf-8")
        future = self._producer.send(item.topic, key=item.event["channel"].encode("utf-8"), value=value)
        future.add_callback(self._count_confirmed)
        future.add_errback(self._count_failed)
        self.sent[item.topic] += 1
        self._window_sent += 1

    def _count_confirmed(self, _metadata) -> None:
        with self._lock:
            self.confirmed += 1

    def _count_failed(self, _exc: Exception) -> None:
        with self._lock:
            self.failed += 1

    def _maybe_print(self, next_in_s: float = 0) -> None:
        elapsed = time.monotonic() - self._window_start
        if elapsed < PROGRESS_INTERVAL_S:
            return
        text = (f"[replay] sent: {self.sent.total()} | {self._window_sent / elapsed:.0f}/s "
                f"| position: {timedelta(seconds=int(self._position_s))}")
        if next_in_s > 1:
            text += f" | next event in {next_in_s:.0f}s"
        if self._late_s > 1:
            text += f" | behind schedule: {self._late_s:.0f}s"
        log(text)
        self._window_start = time.monotonic()
        self._window_sent = 0
        # If Kafka stopped, this raises after KAFKA_TIMEOUT_S instead of filling the memory
        self._producer.flush(timeout=KAFKA_TIMEOUT_S)
        if self.failed:
            raise KafkaError(f"{self.failed} event(s) were rejected")

    def print_summary(self, skipped: Counter) -> None:
        seconds = time.monotonic() - self._began
        for _, topic in FILES:
            log(f"[replay] {topic}: {self.sent[topic]} sent, {skipped[topic]} invalid line(s) skipped")
        log(f"[replay] total: {self.sent.total()} sent, {self.confirmed} confirmed by Kafka, "
            f"{self.null_ts} without ts_ms, in {seconds:.1f}s")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish a recorded session to Kafka again.")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--session", type=session_name, help="folder name in data/recordings/")
    source.add_argument("--path", type=Path, help="any folder with recorded files, e.g. ../data/sample")
    parser.add_argument("--speed", type=int, choices=(1, 10, 50), default=1,
                        help="how many times faster than the original (default: 1)")
    parser.add_argument("--shift-to-now", action="store_true",
                        help="move the event times so that the recording starts now")
    return parser.parse_args(argv)


def recording_folder(args: argparse.Namespace) -> Path:
    if args.path is not None:
        return args.path                   # relative to the current folder
    return RECORDINGS_DIR / args.session


def main() -> None:
    args = parse_args()
    folder = recording_folder(args)
    files = find_files(folder)
    if not files:
        raise SystemExit(f"No recording found in {folder}")
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    try:
        producer = KafkaProducer(
            bootstrap_servers=servers.split(","),
            linger_ms=50,                  # small delay so messages are sent in batches
            max_block_ms=KAFKA_TIMEOUT_S * 1000,
        )
    except KafkaError:
        raise SystemExit(f"Kafka is not reachable on {servers}. Is it running?") from None
    for path, topic in files:
        log(f"[replay] {path} -> {topic}")
    log(f"[replay] speed: {args.speed}x, event times: {'shifted to now' if args.shift_to_now else 'original'}")
    if args.shift_to_now and args.speed > 1:
        log("[replay] warning: with --speed above 1, --shift-to-now creates event times in the future")

    skipped = Counter()
    replay = Replay(producer, args.speed, args.shift_to_now)
    problem = None
    try:
        replay.run(merge_items(*(read_file(path, topic, skipped) for path, topic in files)))
        producer.flush(timeout=KAFKA_TIMEOUT_S)
    except KeyboardInterrupt:
        log("stopping")
        try:
            producer.flush(timeout=KAFKA_TIMEOUT_S)
        except KafkaError as exc:
            problem = exc
    except KafkaError as exc:
        problem = exc
    finally:
        producer.close(timeout=KAFKA_TIMEOUT_S)
    replay.print_summary(skipped)
    if problem is not None or replay.confirmed < replay.sent.total():
        raise SystemExit(f"Replay incomplete, Kafka did not confirm all events: {problem or 'see above'}")


if __name__ == "__main__":
    main()
