"""Tests for the parts of fetch_clips that need no network and no MongoDB.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import contextlib
import io
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from urllib.error import HTTPError

import fetch_clips
from fetch_clips import (MAX_PAGES, ClipsClient, StreamRange, created_ms, fetch_stream_clips,
                         in_window, merge_clips, parse_args, parse_rfc3339, query_window,
                         stream_ranges, time_slices, to_clip, to_document, to_rfc3339,
                         upsert_pairs, write_clips_file)
from recorder import RECORDINGS_DIR
from viewer_poller import PollError

# 2026-12-10T19:13:07.155Z, the first poll of the live2h recording
T0 = 1796929987155
MINUTE = 60_000


def viewer_line(channel: str = "hasanabi", stream_id: str | None = "321540011230",
                ts_ms: int | None = T0, **more) -> bytes:
    event = {"channel": channel, "viewer_count": 4880, "category": "Just Chatting",
             "ts_ms": ts_ms, "stream_id": stream_id, "started_at": "2026-12-10T16:01:22Z", **more}
    return json.dumps(event).encode("utf-8") + b"\n"


def helix_clip(**changes) -> dict:
    """One item of the "data" list of GET /helix/clips, with some fields replaced."""
    clip = {
        "id": "AwkwardHelplessSalamanderSwiftRage",
        "url": "https://clips.twitch.tv/AwkwardHelplessSalamanderSwiftRage",
        "embed_url": "https://clips.twitch.tv/embed?clip=AwkwardHelplessSalamanderSwiftRage",
        "broadcaster_id": "207813352",
        "broadcaster_name": "HasanAbi",
        "creator_id": "53834192",
        "creator_name": "someone",
        "video_id": "2640000000",
        "game_id": "509658",
        "language": "en",
        "title": "what a moment",
        "view_count": 1234,
        "created_at": "2026-12-10T19:45:31Z",
        "thumbnail_url": "https://example.com/thumb.jpg",
        "duration": 30.1,
        "vod_offset": 13447,
        "is_featured": False,
    }
    clip.update(changes)
    return clip


class StreamRangesTest(unittest.TestCase):

    def test_first_and_last_time_per_stream(self):
        lines = [viewer_line(ts_ms=T0 + 2 * MINUTE), viewer_line(ts_ms=T0),
                 viewer_line(ts_ms=T0 + MINUTE)]
        ranges, skipped = stream_ranges(lines)
        self.assertEqual(ranges, [StreamRange("hasanabi", "321540011230", T0, T0 + 2 * MINUTE)])
        self.assertEqual(skipped, 0)

    def test_new_stream_id_is_a_new_range(self):
        # The channel went offline and started again: two streams
        lines = [viewer_line(ts_ms=T0), viewer_line(ts_ms=T0 + MINUTE),
                 viewer_line(stream_id="999", ts_ms=T0 + 30 * MINUTE)]
        ranges, _ = stream_ranges(lines)
        self.assertEqual([(r.stream_id, r.first_ms, r.last_ms) for r in ranges],
                         [("321540011230", T0, T0 + MINUTE), ("999", T0 + 30 * MINUTE, T0 + 30 * MINUTE)])

    def test_sorted_by_channel(self):
        lines = [viewer_line(channel="zackrawrr", stream_id="1"), viewer_line(channel="doble", stream_id="2")]
        ranges, _ = stream_ranges(lines)
        self.assertEqual([r.channel for r in ranges], ["doble", "zackrawrr"])

    def test_bad_lines_are_counted_not_used(self):
        lines = [b"{cut off", b"[1, 2]\n", viewer_line(stream_id=None), viewer_line(ts_ms=None),
                 viewer_line(ts_ms=True), b"\n", viewer_line()]
        ranges, skipped = stream_ranges(lines)
        self.assertEqual(len(ranges), 1)
        self.assertEqual(skipped, 5)               # the empty line is not counted

    def test_no_viewer_events(self):
        self.assertEqual(stream_ranges([]), ([], 0))


class TimeWindowTest(unittest.TestCase):

    def test_rounded_to_whole_minutes(self):
        start, end = query_window(T0, T0 + 124 * MINUTE)       # 19:13:07 .. 21:17:07
        self.assertEqual(to_rfc3339(start), "2026-12-10T19:13:00Z")
        self.assertEqual(to_rfc3339(end), "2026-12-10T21:18:00Z")

    def test_exact_minute_stays(self):
        on_minute = T0 - T0 % MINUTE
        self.assertEqual(query_window(on_minute, on_minute + 5 * MINUTE),
                         (on_minute, on_minute + 5 * MINUTE))

    def test_single_poll_gives_one_minute(self):
        on_minute = T0 - T0 % MINUTE
        self.assertEqual(query_window(on_minute, on_minute), (on_minute, on_minute + MINUTE))

    def test_slices_cover_the_window_without_gaps(self):
        parts = time_slices(0, 150 * MINUTE, 60 * MINUTE)
        self.assertEqual(parts, [(0, 60 * MINUTE), (60 * MINUTE, 120 * MINUTE),
                                 (120 * MINUTE, 150 * MINUTE)])

    def test_short_window_is_one_slice(self):
        self.assertEqual(time_slices(0, 5 * MINUTE, 60 * MINUTE), [(0, 5 * MINUTE)])

    def test_rfc3339_round_trip(self):
        self.assertEqual(to_rfc3339(T0), "2026-12-10T19:13:07Z")
        self.assertEqual(parse_rfc3339("2026-12-10T19:13:07Z"),
                         datetime(2026, 12, 10, 19, 13, 7, tzinfo=timezone.utc))


class ClipMappingTest(unittest.TestCase):

    def test_contract_fields(self):
        clip = to_clip(helix_clip(), "hasanabi", "321540011230")
        self.assertEqual(clip, {
            "clip_id": "AwkwardHelplessSalamanderSwiftRage",
            "channel": "hasanabi",
            "stream_id": "321540011230",
            "created_at": "2026-12-10T19:45:31Z",
            "vod_offset_s": 13447,
            "duration_s": 30.1,
            "title": "what a moment",
            "url": "https://clips.twitch.tv/AwkwardHelplessSalamanderSwiftRage",
            "view_count": 1234,
        })

    def test_missing_vod_offset_is_null(self):
        # Twitch sends null (and video_id "") until the VOD exists
        clip = to_clip(helix_clip(vod_offset=None, video_id=""), "hasanabi", "1")
        self.assertIsNone(clip["vod_offset_s"])

    def test_vod_offset_zero_is_kept(self):
        self.assertEqual(to_clip(helix_clip(vod_offset=0), "hasanabi", "1")["vod_offset_s"], 0)

    def test_types(self):
        clip = to_clip(helix_clip(duration=30, view_count=7, title=None), "hasanabi", "1")
        self.assertIsInstance(clip["duration_s"], float)
        self.assertIsInstance(clip["view_count"], int)
        self.assertEqual(clip["title"], "")

    def test_json_line_has_no_date_objects(self):
        json.dumps(to_clip(helix_clip(), "hasanabi", "1"))   # raises if a value is not JSON

    def test_document_has_a_date(self):
        document = to_document(to_clip(helix_clip(), "hasanabi", "1"))
        self.assertEqual(document["created_at"], datetime(2026, 12, 10, 19, 45, 31, tzinfo=timezone.utc))


class FilterAndMergeTest(unittest.TestCase):

    def clip(self, clip_id: str, created_at: str, channel: str = "hasanabi", views: int = 1) -> dict:
        return to_clip(helix_clip(id=clip_id, created_at=created_at, view_count=views), channel, "1")

    def test_window_includes_start_excludes_end(self):
        start = created_ms(self.clip("a", "2026-12-10T19:13:00Z"))
        self.assertTrue(in_window(self.clip("a", "2026-12-10T19:13:00Z"), start, start + MINUTE))
        self.assertTrue(in_window(self.clip("b", "2026-12-10T19:13:59Z"), start, start + MINUTE))
        self.assertFalse(in_window(self.clip("c", "2026-12-10T19:14:00Z"), start, start + MINUTE))
        self.assertFalse(in_window(self.clip("d", "2026-12-10T19:12:59Z"), start, start + MINUTE))

    def test_duplicates_removed_last_answer_wins(self):
        merged = merge_clips([self.clip("a", "2026-12-10T19:20:00Z", views=5),
                              self.clip("a", "2026-12-10T19:20:00Z", views=9)])
        self.assertEqual([(c["clip_id"], c["view_count"]) for c in merged], [("a", 9)])

    def test_sorted_by_channel_then_time(self):
        merged = merge_clips([self.clip("late", "2026-12-10T20:00:00Z"),
                              self.clip("other", "2026-12-10T19:00:00Z", channel="zackrawrr"),
                              self.clip("early", "2026-12-10T19:30:00Z")])
        self.assertEqual([c["clip_id"] for c in merged], ["early", "late", "other"])


class FakeClient(ClipsClient):
    """Answers GET requests from a list instead of the network and remembers the queries."""

    def __init__(self, answers: list[dict]):
        super().__init__("id", "secret")
        self.answers = answers
        self.queries = []

    def get(self, url, query, what):
        self.queries.append(dict(query))
        return self.answers.pop(0)


def page(clips: list[dict], cursor: str | None = None) -> dict:
    return {"data": clips, "pagination": {"cursor": cursor} if cursor else {}}


class TwitchPartTest(unittest.TestCase):

    def test_pages_follow_the_cursor(self):
        client = FakeClient([page([helix_clip(id="a")], "next"), page([helix_clip(id="b")])])
        clips = list(client.clips("207813352", T0, T0 + MINUTE))
        self.assertEqual([c["id"] for c in clips], ["a", "b"])
        self.assertNotIn("after", client.queries[0])
        self.assertEqual(client.queries[1]["after"], "next")
        self.assertEqual(client.queries[0]["first"], 100)
        self.assertEqual(client.queries[0]["started_at"], "2026-12-10T19:13:07Z")

    def test_cursor_that_never_ends_stops(self):
        client = FakeClient([page([helix_clip()], "again")] * (MAX_PAGES + 5))
        self.assertEqual(len(list(client.clips("1", T0, T0 + MINUTE))), MAX_PAGES)

    def test_empty_page_stops_even_with_cursor(self):
        client = FakeClient([page([], "next"), page([helix_clip()])])
        self.assertEqual(list(client.clips("1", T0, T0 + MINUTE)), [])

    def test_unexpected_answer(self):
        with self.assertRaises(PollError):
            list(FakeClient([{"error": "?"}]).clips("1", T0, T0 + MINUTE))

    def test_broadcaster_ids(self):
        client = FakeClient([{"data": [{"login": "HasanAbi", "id": "207813352"}]}])
        self.assertEqual(client.broadcaster_ids(["hasanabi", "nobody"]), {"hasanabi": "207813352"})
        self.assertEqual(client.queries, [{"login": "nobody"}])   # dict keeps the last "login"

    def test_rejected_token_is_renewed_once(self):
        client = ClipsClient("id", "secret")
        renewals = []

        def renew():
            renewals.append(1)
            client._token, client._renew_at = f"token{len(renewals)}", float("inf")

        unauthorized = HTTPError("url", 401, "Unauthorized", {}, None)
        with mock.patch.object(client, "_renew_token", renew), \
                mock.patch.object(fetch_clips, "request_json", side_effect=[unauthorized, {"data": []}]) as sent:
            self.assertEqual(client.get(fetch_clips.CLIPS_URL, [("id", "x")], "clips"), {"data": []})
        self.assertEqual(len(renewals), 2)          # first token, then the new one after the 401
        self.assertEqual(sent.call_args.args[0].get_header("Authorization"), "Bearer token2")

    def test_second_401_is_an_error_without_secrets(self):
        client = ClipsClient("id", "very-secret")
        client._token, client._renew_at = "tok", float("inf")
        unauthorized = HTTPError("url", 401, "Unauthorized", {}, None)
        with mock.patch.object(client, "_renew_token", lambda: setattr(client, "_token", "tok")), \
                mock.patch.object(fetch_clips, "request_json", side_effect=[unauthorized, unauthorized]):
            with self.assertRaises(PollError) as caught:
                client.get(fetch_clips.CLIPS_URL, [], "clips")
        self.assertEqual(str(caught.exception), "clips request failed: HTTP 401")


class FetchStreamClipsTest(unittest.TestCase):

    def test_only_clips_of_the_recorded_time(self):
        stream = StreamRange("hasanabi", "321540011230", T0, T0 + 5 * MINUTE)  # 19:13:07 .. 19:18:07
        client = FakeClient([page([
            helix_clip(id="inside", created_at="2026-12-10T19:15:00Z"),
            helix_clip(id="last minute", created_at="2026-12-10T19:18:30Z"),
            helix_clip(id="after", created_at="2026-12-10T19:19:00Z"),
            helix_clip(id="broken", created_at="yesterday"),
            {"id": "no fields"},
        ])])
        clips, bad = fetch_stream_clips(client, "207813352", stream)
        self.assertEqual([c["clip_id"] for c in clips], ["inside", "last minute"])
        self.assertEqual(bad, 2)
        self.assertEqual({c["stream_id"] for c in clips}, {"321540011230"})

    def test_long_stream_is_asked_in_slices(self):
        stream = StreamRange("hasanabi", "1", T0, T0 + 124 * MINUTE)
        client = FakeClient([page([]), page([]), page([])])
        fetch_stream_clips(client, "207813352", stream)
        self.assertEqual([(q["started_at"], q["ended_at"]) for q in client.queries], [
            ("2026-12-10T19:13:00Z", "2026-12-10T20:13:00Z"),
            ("2026-12-10T20:13:00Z", "2026-12-10T21:13:00Z"),
            ("2026-12-10T21:13:00Z", "2026-12-10T21:18:00Z")])

    def test_full_slice_gives_a_warning(self):
        stream = StreamRange("hasanabi", "1", T0, T0)
        many = [helix_clip(id=str(i), created_at="2026-12-10T19:13:30Z") for i in range(fetch_clips.NEAR_LIMIT)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            clips, _ = fetch_stream_clips(FakeClient([page(many)]), "1", stream)
        self.assertEqual(len(clips), fetch_clips.NEAR_LIMIT)
        self.assertIn("may have left some out", output.getvalue())


class OutputTest(unittest.TestCase):

    def test_file_is_replaced_and_readable(self):
        clips = [to_clip(helix_clip(title="ñ 🎉"), "hasanabi", "1")]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "clips.jsonl"
            path.write_text("old content\n", encoding="utf-8")
            write_clips_file(path, clips)
            lines = path.read_text(encoding="utf-8").splitlines()
            self.assertEqual([json.loads(line) for line in lines], clips)
            self.assertEqual([p.name for p in Path(folder).iterdir()], ["clips.jsonl"])  # no .tmp left

    def test_no_clips_gives_an_empty_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "clips.jsonl"
            write_clips_file(path, [])
            self.assertEqual(path.read_text(encoding="utf-8"), "")

    def test_upsert_by_clip_id_with_a_date(self):
        clip = to_clip(helix_clip(), "hasanabi", "1")
        [(filter_, document)] = upsert_pairs([clip])
        self.assertEqual(filter_, {"clip_id": "AwkwardHelplessSalamanderSwiftRage"})
        self.assertIsInstance(document["created_at"], datetime)
        self.assertEqual(set(document), set(clip))


class ArgumentsTest(unittest.TestCase):

    def test_session_or_path(self):
        args = parse_args(["--session", "live2h_bots"])
        self.assertEqual(fetch_clips.recording_folder(args), RECORDINGS_DIR / "live2h_bots")
        self.assertFalse(args.no_mongo)
        self.assertTrue(parse_args(["--path", "../x", "--no-mongo"]).no_mongo)

    def test_one_source_needed(self):
        with contextlib.redirect_stderr(io.StringIO()):
            for argv in ([], ["--session", "a", "--path", "b"], ["--session", "../up"]):
                with self.assertRaises(SystemExit):
                    parse_args(argv)


if __name__ == "__main__":
    unittest.main()
