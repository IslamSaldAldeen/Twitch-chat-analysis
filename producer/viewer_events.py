"""Turn Twitch Helix stream objects into viewer events.

The output follows the "Viewer event" contract in the README (section "Data contracts").
"""

# Contract field order (same order as viewerEvent in Schemas.scala)
FIELDS = ("channel", "viewer_count", "category", "ts_ms", "stream_id", "started_at")


def to_viewer_event(stream: dict, ts_ms: int) -> dict:
    """Return the viewer event for one live stream; ts_ms is the time of the poll."""
    event = dict.fromkeys(FIELDS)
    event.update(
        channel=stream["user_login"].lower(),
        viewer_count=int(stream["viewer_count"]),
        category=stream.get("game_name") or None,   # "" (no category set) becomes null in JSON
        ts_ms=int(ts_ms),
        stream_id=stream["id"],
        started_at=stream["started_at"],
    )
    return event
