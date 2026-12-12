"""Read live Twitch chat (anonymous, read-only) and publish chat events to Kafka.

Run from the producer/ folder:
    python chat_producer.py
    python chat_producer.py --record <session>   also save the events to
        data/recordings/<session>/chat_messages.jsonl

Settings come from the .env file in the project root:
    TWITCH_CHANNELS          comma-separated channel names, e.g. theburntpeanut,shroud
    KAFKA_BOOTSTRAP_SERVERS  e.g. localhost:9092
"""

import argparse
import json
import os
import random
import socket
import ssl
import threading
import time
from collections import Counter
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

from chat_events import to_chat_event
from irc_parser import parse_line
from recorder import CHAT_FILE, RECORDINGS_DIR, Recorder, session_name

IRC_HOST = "irc.chat.twitch.tv"
IRC_PORT = 6697
TOPIC = "chat-messages"

STATS_INTERVAL_S = 10
# Twitch sends PING about every 5 minutes, so longer silence means a dead connection
READ_TIMEOUT_S = 360
MAX_BACKOFF_S = 60
# Anonymous logins may join at most 20 channels per 10 seconds
JOIN_INTERVAL_S = 0.55


class TwitchReconnect(ConnectionError):
    """Twitch asked us to reconnect (RECONNECT command)."""


def log(text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {text}", flush=True)


class Stats:
    """Counts events and prints one throughput line every STATS_INTERVAL_S seconds."""

    def __init__(self):
        self.sent = Counter()          # per event type, current window
        self.skipped = Counter()       # per IRC command, current window
        self.total_sent = 0
        self.kafka_errors = 0
        self._lock = threading.Lock()  # Kafka error callbacks run in another thread
        self.window_start = time.monotonic()

    def count_sent(self, event_type: str) -> None:
        self.sent[event_type] += 1
        self.total_sent += 1

    def count_skipped(self, command: str) -> None:
        self.skipped[command] += 1

    def count_kafka_error(self, exc: Exception) -> None:
        with self._lock:
            self.kafka_errors += 1
            first = self.kafka_errors == 1
        if first:
            log(f"[kafka] send failed: {exc!r}")

    def maybe_print(self, now: float) -> None:
        elapsed = now - self.window_start
        if elapsed < STATS_INTERVAL_S:
            return
        n = sum(self.sent.values())
        by_type = " ".join(f"{k}={v}" for k, v in sorted(self.sent.items())) or "-"
        skipped = " ".join(f"{k}={v}" for k, v in sorted(self.skipped.items())) or "-"
        log(f"[stats] {n} events in {elapsed:.0f}s ({n / elapsed:.1f}/s) | {by_type} "
            f"| skipped: {skipped} | total sent: {self.total_sent} | kafka errors: {self.kafka_errors}")
        self.sent.clear()
        self.skipped.clear()
        self.window_start = now


def parse_channels(value: str) -> list[str]:
    """'TheBurntPeanut, #shroud' -> ['theburntpeanut', 'shroud'] (no empties, no duplicates)."""
    channels = []
    for name in value.split(","):
        name = name.strip().lstrip("#").lower()
        if name and name not in channels:
            channels.append(name)
    return channels


def send_line(sock: ssl.SSLSocket, line: str) -> None:
    sock.sendall(f"{line}\r\n".encode("utf-8"))


def handle_line(sock, raw: str, producer: KafkaProducer, stats: Stats,
                recorder: Recorder | None) -> None:
    msg = parse_line(raw)
    if msg is None:
        return
    if msg.command == "PING":
        send_line(sock, f"PONG :{msg.trailing or 'tmi.twitch.tv'}")
        return
    if msg.command == "RECONNECT":
        raise TwitchReconnect("Twitch sent RECONNECT")

    event = to_chat_event(msg)
    if event is None:
        stats.count_skipped(msg.command)
        return
    value = json.dumps(event, ensure_ascii=False).encode("utf-8")
    future = producer.send(TOPIC, key=event["channel"].encode("utf-8"), value=value)
    future.add_errback(stats.count_kafka_error)
    if recorder:
        recorder.write(value)
    stats.count_sent(event["type"])


def read_loop(sock, producer: KafkaProducer, stats: Stats, recorder: Recorder | None) -> None:
    sock.settimeout(1.0)               # wake up every second to print stats
    buffer = b""
    last_data = time.monotonic()
    while True:
        try:
            chunk = sock.recv(65536)
        except TimeoutError:
            chunk = None
        now = time.monotonic()
        stats.maybe_print(now)

        if chunk is None:
            if now - last_data > READ_TIMEOUT_S:
                raise ConnectionError(f"no data from Twitch for {READ_TIMEOUT_S}s")
            continue
        if not chunk:
            raise ConnectionError("connection closed by Twitch")

        last_data = now
        buffer += chunk
        # Split on complete lines only; an unfinished line stays in the buffer
        *lines, buffer = buffer.split(b"\r\n")
        for line in lines:
            handle_line(sock, line.decode("utf-8", errors="replace"), producer, stats, recorder)


def run_session(channels: list[str], producer: KafkaProducer, stats: Stats,
                recorder: Recorder | None) -> None:
    """One connection to Twitch, from connect until it fails."""
    context = ssl.create_default_context()
    with socket.create_connection((IRC_HOST, IRC_PORT), timeout=10) as raw_sock:
        with context.wrap_socket(raw_sock, server_hostname=IRC_HOST) as sock:
            send_line(sock, "CAP REQ :twitch.tv/tags twitch.tv/commands")
            send_line(sock, f"NICK justinfan{random.randint(10000, 99999)}")
            for i, channel in enumerate(channels):
                if i:
                    time.sleep(JOIN_INTERVAL_S)
                send_line(sock, f"JOIN #{channel}")
            log(f"[irc] connected, joined {len(channels)} channel(s): {', '.join(channels)}")
            read_loop(sock, producer, stats, recorder)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish live Twitch chat to Kafka.")
    parser.add_argument("--record", metavar="SESSION", type=session_name,
                        help="also save the events to data/recordings/SESSION/chat_messages.jsonl")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    channels = parse_channels(os.getenv("TWITCH_CHANNELS", ""))
    if not channels:
        raise SystemExit("TWITCH_CHANNELS is empty. Set it in the .env file in the project root.")
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    recorder = None
    if args.record:
        try:
            recorder = Recorder(RECORDINGS_DIR / args.record / CHAT_FILE, log)
        except OSError as exc:
            raise SystemExit(f"Cannot open the recording file: {exc}") from None

    try:
        producer = KafkaProducer(
            bootstrap_servers=servers.split(","),
            linger_ms=50,              # small delay so messages are sent in batches
        )
    except KafkaError:
        if recorder:
            recorder.close()           # opened above, so close it before stopping
        raise SystemExit(f"Kafka is not reachable at {servers}. Is Docker running?") from None
    log(f"[kafka] producer ready, topic {TOPIC} on {servers}")

    stats = Stats()
    backoff = 1
    try:
        while True:
            started = time.monotonic()
            try:
                run_session(channels, producer, stats, recorder)
            except OSError as exc:     # includes ConnectionError, TwitchReconnect, SSL and DNS errors
                log(f"[irc] connection lost: {exc}")
            if time.monotonic() - started > 60:
                backoff = 1            # the last session was stable, so retry quickly
            log(f"[irc] reconnecting in {backoff}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_S)
    except KeyboardInterrupt:
        log("stopping")
    finally:
        if recorder:
            recorder.close()           # first, because the Kafka flush can fail
        producer.flush(timeout=10)     # send what is still buffered
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
