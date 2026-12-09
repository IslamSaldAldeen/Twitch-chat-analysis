"""Tests for viewer_events.to_viewer_event, using stream objects shaped like real Helix output.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import json
import unittest

from viewer_events import FIELDS, to_viewer_event

TS_MS = 1795485961053


def helix_stream(**changes) -> dict:
    """One item of the "data" list of GET /helix/streams, with some fields replaced."""
    stream = {
        "id": "40952121085",
        "user_id": "101051819",
        "user_login": "theburntpeanut",
        "user_name": "TheBurntPeanut",
        "game_id": "509658",
        "game_name": "Just Chatting",
        "type": "live",
        "title": "hello there",
        "tags": ["English"],
        "viewer_count": 36959,
        "started_at": "2026-11-24T01:26:01Z",
        "language": "en",
        "thumbnail_url": "https://example.com/{width}x{height}.jpg",
        "tag_ids": [],
        "is_mature": False,
    }
    stream.update(changes)
    return stream


class ViewerEventTest(unittest.TestCase):

    def test_field_mapping(self):
        self.assertEqual(to_viewer_event(helix_stream(), TS_MS), {
            "channel": "theburntpeanut",
            "viewer_count": 36959,
            "category": "Just Chatting",
            "ts_ms": 1795485961053,
            "stream_id": "40952121085",
            "started_at": "2026-11-24T01:26:01Z",
        })

    def test_channel_is_lowercase(self):
        event = to_viewer_event(helix_stream(user_login="TheBurntPeanut"), TS_MS)
        self.assertEqual(event["channel"], "theburntpeanut")

    def test_empty_game_name_becomes_null(self):
        event = to_viewer_event(helix_stream(game_name=""), TS_MS)
        self.assertIsNone(event["category"])
        self.assertIn('"category": null', json.dumps(event))

    def test_zero_viewers_stays_zero(self):
        event = to_viewer_event(helix_stream(viewer_count=0), TS_MS)
        self.assertEqual(event["viewer_count"], 0)

    def test_field_types(self):
        # assertIs on the type, because 1.0 == 1 would pass assertEqual
        event = to_viewer_event(helix_stream(), float(TS_MS))
        self.assertIs(type(event["viewer_count"]), int)
        self.assertIs(type(event["ts_ms"]), int)
        for field in ("channel", "category", "stream_id", "started_at"):
            self.assertIs(type(event[field]), str, field)

    def test_event_has_exactly_the_contract_fields(self):
        contract = ("channel", "viewer_count", "category", "ts_ms", "stream_id", "started_at")
        self.assertEqual(FIELDS, contract)
        self.assertEqual(tuple(to_viewer_event(helix_stream(), TS_MS)), contract)


if __name__ == "__main__":
    unittest.main()
