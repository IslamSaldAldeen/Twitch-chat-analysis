"""Fetch the Twitch clips made during a recording, as the answer key for highlight detection.

Run from the producer/ folder after a recording:
    python fetch_clips.py --session <session> [--no-mongo]
    python fetch_clips.py --path <folder> [--no-mongo]

The streams and their time ranges come from viewer_counts.jsonl of the recording. The clips are
written to clips.jsonl in the same folder (replaced on every run) and upserted into the MongoDB
collection "clips" by clip_id, so running it again never creates duplicates.

Settings come from the .env file in the project root:
    TWITCH_CLIENT_ID, TWITCH_CLIENT_SECRET   from the Twitch developer console
    MONGODB_URI, MONGODB_DATABASE            default mongodb://localhost:27017, twitch_chat_pulse
"""

import argparse
import json
import os
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request

from dotenv import load_dotenv

from chat_producer import log
from recorder import VIEWER_FILE, session_name
from replay import recording_folder
from viewer_poller import CHUNK_SIZE, PollError, TwitchClient, request_json

USERS_URL = "https://api.twitch.tv/helix/users"
CLIPS_URL = "https://api.twitch.tv/helix/clips"
CLIPS_FILE = "clips.jsonl"
COLLECTION = "clips"
MINUTE_MS = 60_000
# Twitch returns at most about 1000 clips per query, so long streams are asked for in parts
SLICE_MS = 60 * MINUTE_MS
PAGE_SIZE = 100                            # the largest page Twitch allows
NEAR_LIMIT = 900                           # warn: a slice this full may have lost clips
MAX_PAGES = 15                             # protection against a cursor that never ends
MONGO_TIMEOUT_MS = 5000


class StreamRange(NamedTuple):
    """One stream of a channel and the time it was seen in the recording."""
    channel: str
    stream_id: str
    first_ms: int
    last_ms: int


def stream_ranges(lines: Iterable[bytes]) -> tuple[list[StreamRange], int]:
    """Read viewer events and return each (channel, stream_id) with its first and last ts_ms.

    Also returns the number of lines that were skipped (not JSON, or a field missing).
    The result is sorted by channel and start time.
    """
    ranges: dict[tuple[str, str], list[int]] = {}
    skipped = 0
    for line in lines:
        if not line.strip():
            continue
        try:
            event = json.loads(line)
            channel, stream_id, ts_ms = event["channel"], event["stream_id"], event["ts_ms"]
        except (ValueError, TypeError, KeyError):
            skipped += 1
            continue
        if not isinstance(channel, str) or not isinstance(stream_id, str) or type(ts_ms) is not int:
            skipped += 1
            continue
        seen = ranges.setdefault((channel, stream_id), [ts_ms, ts_ms])
        seen[0] = min(seen[0], ts_ms)
        seen[1] = max(seen[1], ts_ms)
    result = [StreamRange(channel, stream_id, first, last)
              for (channel, stream_id), (first, last) in ranges.items()]
    return sorted(result, key=lambda r: (r.channel, r.first_ms)), skipped


def query_window(first_ms: int, last_ms: int) -> tuple[int, int]:
    """The time window to ask Twitch for, in whole minutes.

    Twitch cuts started_at and ended_at down to the minute, so the end is rounded up:
    otherwise the clips of the last minute would be missing.
    """
    start = first_ms - first_ms % MINUTE_MS
    end = -(-last_ms // MINUTE_MS) * MINUTE_MS     # rounded up
    if end == start:
        end += MINUTE_MS
    return start, end


def time_slices(start_ms: int, end_ms: int, slice_ms: int = SLICE_MS) -> list[tuple[int, int]]:
    """Split [start_ms, end_ms) into consecutive parts of at most slice_ms."""
    return [(s, min(s + slice_ms, end_ms)) for s in range(start_ms, end_ms, slice_ms)]


def to_rfc3339(ts_ms: int) -> str:
    """1796929980000 -> '2026-12-10T19:13:00Z' (UTC, whole seconds)."""
    moment = datetime.fromtimestamp(ts_ms // 1000, timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_rfc3339(value: str) -> datetime:
    """'2026-12-10T19:20:31Z' -> an aware UTC datetime."""
    # Python 3.10 cannot read the "Z"
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def to_clip(clip: dict, channel: str, stream_id: str) -> dict:
    """Map one item of GET /helix/clips to the clips contract (README, "Data contracts").

    channel and stream_id come from the recording. created_at stays the RFC 3339 text here;
    to_document turns it into a date for MongoDB.
    """
    vod_offset = clip.get("vod_offset")
    return {
        "clip_id": clip["id"],
        "channel": channel,
        "stream_id": stream_id,
        "created_at": clip["created_at"],
        # null while Twitch has not made the VOD yet, or when there is no VOD
        "vod_offset_s": None if vod_offset is None else int(vod_offset),
        "duration_s": float(clip["duration"]),
        "title": clip.get("title") or "",
        "url": clip["url"],
        "view_count": int(clip["view_count"]),
    }


def created_ms(clip: dict) -> int:
    return int(parse_rfc3339(clip["created_at"]).timestamp() * 1000)


def in_window(clip: dict, start_ms: int, end_ms: int) -> bool:
    """True if the clip was created in [start_ms, end_ms)."""
    return start_ms <= created_ms(clip) < end_ms


def merge_clips(clips: Iterable[dict]) -> list[dict]:
    """Remove clips that appear twice (e.g. on two pages) and sort by channel and time."""
    unique = {clip["clip_id"]: clip for clip in clips}  # the last answer wins
    return sorted(unique.values(), key=lambda c: (c["channel"], created_ms(c), c["clip_id"]))


def to_document(clip: dict) -> dict:
    """The MongoDB document: like the clip, but created_at is a date."""
    return {**clip, "created_at": parse_rfc3339(clip["created_at"])}


def upsert_pairs(clips: Iterable[dict]) -> list[tuple[dict, dict]]:
    """(filter, document) for every clip: replace the document with this clip_id, or insert it."""
    return [({"clip_id": clip["clip_id"]}, to_document(clip)) for clip in clips]


# ---------- Twitch ----------

class ClipsClient(TwitchClient):
    """Reads users and clips; the app token handling is the one of the viewer poller."""

    def get(self, url: str, query: list[tuple[str, object]], what: str) -> dict:
        """GET with the app token. A rejected token is renewed once. what: name for messages."""
        for is_retry in (False, True):
            request = Request(f"{url}?{urlencode(query)}", headers={
                "Client-Id": self._client_id,
                "Authorization": f"Bearer {self._get_token()}",
            })
            try:
                return request_json(request)
            except HTTPError as exc:
                if exc.code == 401 and not is_retry:
                    self._token = None     # token rejected: get a new one and try once more
                    continue
                raise PollError(f"{what} request failed: HTTP {exc.code}") from None

    def broadcaster_ids(self, logins: list[str]) -> dict[str, str]:
        """Login name -> user id. Unknown logins are missing from the result."""
        ids = {}
        for i in range(0, len(logins), CHUNK_SIZE):
            answer = self.get(USERS_URL, [("login", login) for login in logins[i:i + CHUNK_SIZE]], "users")
            try:
                for user in answer["data"]:
                    ids[user["login"].lower()] = user["id"]
            except (KeyError, TypeError, AttributeError):
                raise PollError("unexpected users answer from Twitch") from None
        return ids

    def clips(self, broadcaster_id: str, start_ms: int, end_ms: int) -> Iterator[dict]:
        """All clips Twitch gives for this broadcaster and time window, page by page."""
        cursor = None
        for _ in range(MAX_PAGES):
            query = [("broadcaster_id", broadcaster_id), ("started_at", to_rfc3339(start_ms)),
                     ("ended_at", to_rfc3339(end_ms)), ("first", PAGE_SIZE)]
            if cursor:
                query.append(("after", cursor))
            answer = self.get(CLIPS_URL, query, "clips")
            try:
                data = list(answer["data"])
                cursor = (answer.get("pagination") or {}).get("cursor")
            except (KeyError, TypeError, AttributeError):
                raise PollError("unexpected clips answer from Twitch") from None
            yield from data
            if not cursor or not data:     # an empty pagination object means: last page
                return


def fetch_stream_clips(client: ClipsClient, broadcaster_id: str, stream: StreamRange) -> tuple[list[dict], int]:
    """The clips created while the stream was recorded, and the number of unusable clip objects."""
    start_ms, end_ms = query_window(stream.first_ms, stream.last_ms)
    clips = []
    bad = 0
    for slice_start, slice_end in time_slices(start_ms, end_ms):
        answers = list(client.clips(broadcaster_id, slice_start, slice_end))
        if len(answers) >= NEAR_LIMIT:
            log(f"[clips] warning: {stream.channel} {to_rfc3339(slice_start)}: {len(answers)} clips, "
                "Twitch may have left some out")
        for answer in answers:
            try:
                clip = to_clip(answer, stream.channel, stream.stream_id)
                if in_window(clip, slice_start, slice_end):
                    clips.append(clip)
            except (KeyError, TypeError, ValueError, AttributeError):
                bad += 1
    return clips, bad


# ---------- Output ----------

def write_clips_file(path: Path, clips: list[dict]) -> None:
    """Replace the file in one step, so a failed run never leaves half a file."""
    unfinished = path.with_name(path.name + ".tmp")
    with open(unfinished, "w", encoding="utf-8", newline="\n") as file:
        for clip in clips:
            file.write(json.dumps(clip, ensure_ascii=False) + "\n")
    os.replace(unfinished, path)


def open_collection():
    """Connect to MongoDB and return (client, clips collection). Stops the program if unreachable."""
    from pymongo import MongoClient        # only needed without --no-mongo
    from pymongo.errors import PyMongoError

    database = os.getenv("MONGODB_DATABASE", "twitch_chat_pulse")
    client = MongoClient(os.getenv("MONGODB_URI", "mongodb://localhost:27017"),
                         serverSelectionTimeoutMS=MONGO_TIMEOUT_MS, tz_aware=True)
    try:
        client.admin.command("ping")
    except PyMongoError as exc:
        client.close()
        # Only the type: the message could contain the connection string with a password
        raise SystemExit(f"MongoDB is not reachable ({type(exc).__name__}). Is it running? "
                         "Use --no-mongo to write only clips.jsonl.") from None
    log(f"[mongo] connected, database {database}")
    return client, client[database][COLLECTION]


def save_to_mongo(collection, clips: list[dict]) -> tuple[int, int]:
    """Upsert the clips; returns (inserted, already there)."""
    from pymongo import ReplaceOne
    from pymongo.errors import PyMongoError

    if not clips:
        return 0, 0
    try:
        result = collection.bulk_write(
            [ReplaceOne(filter_, document, upsert=True) for filter_, document in upsert_pairs(clips)],
            ordered=False)
    except PyMongoError as exc:
        raise SystemExit(f"MongoDB write failed ({type(exc).__name__}); "
                         f"{CLIPS_FILE} was written already") from None
    return result.upserted_count, result.matched_count


# ---------- Program ----------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch the Twitch clips made during a recording.")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--session", type=session_name, help="folder name in data/recordings/")
    source.add_argument("--path", type=Path, help="any folder with a viewer_counts.jsonl")
    parser.add_argument("--no-mongo", action="store_true", help=f"only write {CLIPS_FILE}")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    folder = recording_folder(args)
    viewer_file = folder / VIEWER_FILE
    if not viewer_file.is_file():
        raise SystemExit(f"No {VIEWER_FILE} in {folder}")
    with open(viewer_file, "rb") as file:
        ranges, skipped = stream_ranges(file)
    if not ranges:
        raise SystemExit(f"No viewer events with a stream_id in {viewer_file}")
    log(f"[clips] {len(ranges)} stream(s) in {viewer_file}"
        + (f", {skipped} invalid line(s) skipped" if skipped else ""))

    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    client_id = os.getenv("TWITCH_CLIENT_ID", "").strip()
    client_secret = os.getenv("TWITCH_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        raise SystemExit("TWITCH_CLIENT_ID or TWITCH_CLIENT_SECRET is empty. "
                         "Set both in the .env file in the project root.")

    # Connect first, so an unreachable MongoDB costs no Twitch requests
    mongo, collection = (None, None) if args.no_mongo else open_collection()
    try:
        twitch = ClipsClient(client_id, client_secret)
        try:
            ids = twitch.broadcaster_ids(sorted({stream.channel for stream in ranges}))
            found = []
            for stream in ranges:
                if stream.channel not in ids:
                    log(f"[clips] {stream.channel}: no such user on Twitch, skipped")
                    continue
                clips, bad = fetch_stream_clips(twitch, ids[stream.channel], stream)
                start_ms, end_ms = query_window(stream.first_ms, stream.last_ms)
                log(f"[clips] {stream.channel} stream {stream.stream_id} "
                    f"{to_rfc3339(start_ms)} - {to_rfc3339(end_ms)}: {len(clips)} clip(s)"
                    + (f", {bad} unusable clip object(s) skipped" if bad else ""))
                found.extend(clips)
        except PollError as exc:
            # Nothing is written, so an earlier clips.jsonl stays as it was
            raise SystemExit(f"Twitch: {exc}") from None

        clips = merge_clips(found)
        write_clips_file(folder / CLIPS_FILE, clips)
        log(f"[clips] {len(clips)} clip(s) written to {folder / CLIPS_FILE}")
        if collection is not None:
            inserted, existing = save_to_mongo(collection, clips)
            log(f"[mongo] {COLLECTION}: {inserted} new, {existing} updated")
    finally:
        if mongo is not None:
            mongo.close()


if __name__ == "__main__":
    main()
