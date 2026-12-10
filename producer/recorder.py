"""Record published events to a file: one JSON object per line, exactly the Kafka value.

Files are stored in data/recordings/<session>/ in the project root.
"""

import argparse
import os
import re
from collections.abc import Callable
from pathlib import Path

RECORDINGS_DIR = Path(__file__).resolve().parent.parent / "data" / "recordings"
CHAT_FILE = "chat_messages.jsonl"
VIEWER_FILE = "viewer_counts.jsonl"


def session_name(value: str) -> str:
    """Check a session name; used as the argparse type of --record and --session."""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise argparse.ArgumentTypeError("use only letters, digits, - and _ in the session name")
    return value


class Recorder:
    """Appends events to one file. A write error stops the recording, never the program."""

    def __init__(self, path: Path, log: Callable[[str], None]):
        self.lines = 0                     # written since this program started
        self._path = path
        self._log = log
        path.parent.mkdir(parents=True, exist_ok=True)
        # Unbuffered: every line goes to the file at once, so a crash loses nothing already written
        self._file = open(path, "a+b", buffering=0)
        self._finish_cut_line()
        log(f"[record] writing to {path}")

    def _finish_cut_line(self) -> None:
        """If the program was killed in the middle of a line, start the next event on a new line."""
        if self._file.seek(0, os.SEEK_END) == 0:
            return
        self._file.seek(-1, os.SEEK_END)
        if self._file.read(1) != b"\n":
            self._file.write(b"\n")

    def write(self, value: bytes) -> None:
        """Append one event; value is the JSON that was sent to Kafka."""
        if self._file is None:             # closed, or stopped after an error
            return
        line = value + b"\n"
        try:
            if self._file.write(line) != len(line):
                raise OSError("line only partly written, is the disk full?")
        except OSError as exc:
            # Not passed on: callers would take it for a lost connection or a failed poll
            self._log(f"[record] write failed, recording stopped (publishing continues): {exc}")
            self.close()
            return
        self.lines += 1

    def close(self) -> None:
        if self._file is None:
            return
        self._file.close()
        self._file = None
        self._log(f"[record] closed, {self.lines} event(s) written to {self._path}")
