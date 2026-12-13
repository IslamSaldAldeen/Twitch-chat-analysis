"""Poll the Twitch API for viewer counts every minute and publish viewer events to Kafka.

Run from the producer/ folder:
    python viewer_poller.py
    python viewer_poller.py --record <session>   also save the events to
        data/recordings/<session>/viewer_counts.jsonl

Settings come from the .env file in the project root:
    TWITCH_CHANNELS          comma-separated channel names, e.g. theburntpeanut,shroud
    TWITCH_CLIENT_ID         from the Twitch developer console
    TWITCH_CLIENT_SECRET     from the Twitch developer console
    KAFKA_BOOTSTRAP_SERVERS  e.g. localhost:9092
"""

import argparse
import json
import math
import os
import time
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

from chat_producer import log, parse_channels
from recorder import RECORDINGS_DIR, VIEWER_FILE, Recorder, session_name
from viewer_events import to_viewer_event

TOKEN_URL = "https://id.twitch.tv/oauth2/token"
STREAMS_URL = "https://api.twitch.tv/helix/streams"
TOPIC = "viewer-counts"

POLL_INTERVAL_S = 60
# Twitch accepts at most 100 channels per request
CHUNK_SIZE = 100
HTTP_TIMEOUT_S = 10
# Waits between attempts after a network error or 5xx
RETRY_DELAYS_S = (1, 2, 4)
# The Twitch rate limit refills within a minute, so a longer wait means a wrong clock
MAX_RATE_LIMIT_WAIT_S = 60
TOKEN_RENEW_MARGIN_S = 300
KAFKA_TIMEOUT_S = 10


class PollError(Exception):
    """A Twitch request failed. The message goes to the log, so it must never contain secrets."""


def rate_limit_wait(headers) -> float:
    """Seconds until the Ratelimit-Reset time (a Unix timestamp in seconds)."""
    try:
        wait = float(headers["Ratelimit-Reset"]) - time.time()
    except (TypeError, ValueError):        # header missing or not a number
        return MAX_RATE_LIMIT_WAIT_S
    return min(max(wait, 1), MAX_RATE_LIMIT_WAIT_S)


def request_json(request: Request) -> dict:
    """Send the request and return the JSON body, retrying temporary errors.

    Raises HTTPError for 4xx answers other than 429, and PollError when all attempts failed.
    """
    for delay in (*RETRY_DELAYS_S, None):  # None: last attempt, no more waiting
        try:
            with urlopen(request, timeout=HTTP_TIMEOUT_S) as response:
                return json.load(response)
        except HTTPError as exc:
            exc.close()
            if exc.code == 429:
                if delay is not None:
                    delay = rate_limit_wait(exc.headers)
            elif exc.code < 500:
                raise
            problem = f"HTTP {exc.code}"
        except (OSError, HTTPException, ValueError) as exc:
            # Network error or invalid JSON. Only the type: the text could contain header values
            problem = type(getattr(exc, "reason", exc)).__name__
        if delay is not None:
            time.sleep(delay)
    raise PollError(f"no answer from Twitch, last problem: {problem}")


class TwitchClient:
    """Reads live streams from the Twitch API and keeps the app access token valid."""

    def __init__(self, client_id: str, client_secret: str):
        self._client_id = client_id
        self._client_secret = client_secret
        self._token = None                 # kept in memory only
        self._renew_at = 0.0

    def _get_token(self) -> str:
        if self._token is None or time.monotonic() >= self._renew_at:
            self._renew_token()
        return self._token

    def _renew_token(self) -> None:
        body = urlencode({
            "client_id": self._client_id,
            "client_secret": self._client_secret,
            "grant_type": "client_credentials",
        }).encode("ascii")
        try:
            answer = request_json(Request(TOKEN_URL, data=body, method="POST"))
            token, lifetime = answer["access_token"], int(answer["expires_in"])
        except HTTPError as exc:
            raise PollError(f"token request failed: HTTP {exc.code}, "
                            "check TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET") from None
        except (KeyError, TypeError, ValueError):
            raise PollError("unexpected token answer from Twitch") from None
        self._token = token
        self._renew_at = time.monotonic() + max(lifetime - TOKEN_RENEW_MARGIN_S, POLL_INTERVAL_S)

    def get_streams(self, channels: list[str]) -> list[dict]:
        """Return the live streams among these channels (at most 100). Offline ones are missing."""
        # Without "first", Twitch returns only 20 streams
        query = urlencode([("first", CHUNK_SIZE)] + [("user_login", c) for c in channels])
        for is_retry in (False, True):
            request = Request(f"{STREAMS_URL}?{query}", headers={
                "Client-Id": self._client_id,
                "Authorization": f"Bearer {self._get_token()}",
            })
            try:
                return request_json(request)["data"]
            except HTTPError as exc:
                if exc.code == 401 and not is_retry:
                    self._token = None     # token rejected: get a new one and try once more
                    continue
                raise PollError(f"streams request failed: HTTP {exc.code}") from None
            except (KeyError, TypeError):
                raise PollError("unexpected streams answer from Twitch") from None


def publish(producer: KafkaProducer, events: list[dict], errors: list[str],
            recorder: Recorder | None) -> int:
    """Send the events to Kafka and return how many were confirmed."""
    futures = []
    try:
        for event in events:
            value = json.dumps(event, ensure_ascii=False).encode("utf-8")
            futures.append(producer.send(TOPIC, key=event["channel"].encode("utf-8"), value=value))
            if recorder:
                recorder.write(value)
        producer.flush(timeout=KAFKA_TIMEOUT_S)
    except KafkaError:
        pass                               # the unconfirmed events are counted below
    sent = sum(future.succeeded() for future in futures)
    if sent < len(events):
        errors.append(f"kafka: {len(events) - sent} event(s) not confirmed")
    return sent


def poll_once(client: TwitchClient, producer: KafkaProducer, channels: list[str],
              recorder: Recorder | None) -> None:
    ts_ms = int(time.time() * 1000)        # one time for all events of this poll
    errors = []
    events = []
    live = 0
    for i in range(0, len(channels), CHUNK_SIZE):
        try:
            streams = client.get_streams(channels[i:i + CHUNK_SIZE])
        except PollError as exc:
            errors.append(str(exc))
            continue
        live += len(streams)
        for stream in streams:
            try:
                events.append(to_viewer_event(stream, ts_ms))
            except (KeyError, TypeError, ValueError, AttributeError):
                errors.append("unexpected stream object from Twitch")

    sent = publish(producer, events, errors, recorder)
    detail = f" ({'; '.join(errors)})" if errors else ""
    log(f"[poll] live: {live}/{len(channels)} | sent: {sent} | errors: {len(errors)}{detail}")


def poll_loop(client: TwitchClient, producer: KafkaProducer, channels: list[str],
              recorder: Recorder | None) -> None:
    start = time.monotonic()
    tick = 0
    while True:
        try:
            poll_once(client, producer, channels, recorder)
        except Exception as exc:           # one failed poll must never stop the loop
            log(f"[poll] failed: {type(exc).__name__}")
        # Ticks are at start + 60 s, start + 120 s, ... so the poll duration adds no drift.
        # After a slow poll, skip the ticks that are already in the past.
        elapsed = time.monotonic() - start
        tick = max(tick + 1, math.ceil(elapsed / POLL_INTERVAL_S))
        time.sleep(max(0, start + tick * POLL_INTERVAL_S - time.monotonic()))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish Twitch viewer counts to Kafka.")
    parser.add_argument("--record", metavar="SESSION", type=session_name,
                        help="also save the events to data/recordings/SESSION/viewer_counts.jsonl")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    channels = parse_channels(os.getenv("TWITCH_CHANNELS", ""))
    if not channels:
        raise SystemExit("TWITCH_CHANNELS is empty. Set it in the .env file in the project root.")
    client_id = os.getenv("TWITCH_CLIENT_ID", "").strip()
    client_secret = os.getenv("TWITCH_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        raise SystemExit("TWITCH_CLIENT_ID or TWITCH_CLIENT_SECRET is empty. "
                         "Set both in the .env file in the project root.")
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    recorder = None
    if args.record:
        try:
            recorder = Recorder(RECORDINGS_DIR / args.record / VIEWER_FILE, log)
        except OSError as exc:
            raise SystemExit(f"Cannot open the recording file: {exc}") from None

    try:
        producer = KafkaProducer(
            bootstrap_servers=servers.split(","),
            max_block_ms=KAFKA_TIMEOUT_S * 1000,
        )
    except KafkaError:
        raise SystemExit(f"Kafka is not reachable on {servers}. Is it running?") from None
    log(f"[kafka] producer ready, topic {TOPIC} on {servers}")
    log(f"[poll] polling {len(channels)} channel(s) every {POLL_INTERVAL_S}s: {', '.join(channels)}")

    try:
        poll_loop(TwitchClient(client_id, client_secret), producer, channels, recorder)
    except KeyboardInterrupt:
        log("stopping")
    finally:
        if recorder:
            recorder.close()               # first, before the Kafka shutdown
        try:
            producer.flush(timeout=KAFKA_TIMEOUT_S)
        except KafkaError:
            log("[kafka] some events could not be sent")
        producer.close(timeout=KAFKA_TIMEOUT_S)


if __name__ == "__main__":
    main()
