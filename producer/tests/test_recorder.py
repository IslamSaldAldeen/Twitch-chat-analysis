"""Tests for recorder, writing to a temporary folder.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import argparse
import json
import tempfile
import unittest
from pathlib import Path

from recorder import CHAT_FILE, VIEWER_FILE, Recorder, session_name


class FullDisk:
    """Stands in for the open file: every write fails, or writes only half of the line."""

    def __init__(self, partial: bool):
        self.partial = partial
        self.closed = False

    def write(self, data: bytes) -> int:
        if self.partial:
            return len(data) // 2
        raise OSError("No space left on device")

    def close(self) -> None:
        self.closed = True


class RecorderTest(unittest.TestCase):

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.session = Path(folder.name) / "recordings" / "test-1"
        self.path = self.session / CHAT_FILE
        self.logs = []

    def open_recorder(self, path: Path | None = None) -> Recorder:
        recorder = Recorder(path or self.path, self.logs.append)
        # Runs before the folder cleanup: Windows cannot delete a file that is still open
        self.addCleanup(recorder.close)
        return recorder

    def test_writes_the_exact_bytes_one_event_per_line(self):
        event = {"type": "message", "channel": "chan", "text": "Pokémon 😀   a\nb", "notice": None}
        value = json.dumps(event, ensure_ascii=False).encode("utf-8")
        recorder = self.open_recorder()
        recorder.write(value)
        recorder.write(b'{"n": 2}')
        self.assertEqual(self.path.read_bytes(), value + b'\n{"n": 2}\n')
        self.assertEqual(recorder.lines, 2)

    def test_line_is_in_the_file_before_close(self):
        self.open_recorder().write(b'{"n": 1}')
        self.assertEqual(self.path.read_bytes(), b'{"n": 1}\n')

    def test_restart_continues_the_session(self):
        for n in (1, 2):
            recorder = self.open_recorder()
            recorder.write(b'{"n": %d}' % n)
            recorder.close()
        self.assertEqual(self.path.read_bytes(), b'{"n": 1}\n{"n": 2}\n')

    def test_cut_last_line_is_not_joined_with_the_next_event(self):
        self.session.mkdir(parents=True)
        self.path.write_bytes(b'{"n": 1}\n{"n": ')
        self.open_recorder().write(b'{"n": 3}')
        self.assertEqual(self.path.read_bytes(), b'{"n": 1}\n{"n": \n{"n": 3}\n')

    def test_two_programs_share_a_session(self):
        chat = self.open_recorder()
        viewers = self.open_recorder(self.session / VIEWER_FILE)
        chat.write(b'{"n": 1}')
        viewers.write(b'{"n": 2}')
        self.assertEqual(self.path.read_bytes(), b'{"n": 1}\n')
        self.assertEqual((self.session / VIEWER_FILE).read_bytes(), b'{"n": 2}\n')

    def test_path_is_logged_at_start(self):
        self.open_recorder()
        self.assertIn(str(self.path), self.logs[0])

    def test_write_error_stops_recording_without_raising(self):
        for partial in (False, True):
            with self.subTest(partial=partial):
                recorder = self.open_recorder()
                recorder._file.close()
                recorder._file = disk = FullDisk(partial)
                self.logs.clear()
                recorder.write(b'{"n": 1}')
                recorder.write(b'{"n": 2}')
                self.assertEqual(sum("write failed" in line for line in self.logs), 1)
                self.assertTrue(disk.closed)
                self.assertEqual(recorder.lines, 0)

    def test_close_twice_and_write_after_close(self):
        recorder = self.open_recorder()
        recorder.close()
        recorder.close()
        recorder.write(b'{"n": 1}')
        self.assertEqual(self.path.read_bytes(), b"")


class SessionNameTest(unittest.TestCase):

    def test_valid_names(self):
        for name in ("test1", "2026-12-10_evening", "A"):
            self.assertEqual(session_name(name), name)

    def test_invalid_names(self):
        for name in ("", "a b", "../x", "a/b", "a\\b", "C:", "a.b", "é", "a\n"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=repr(name)):
                session_name(name)


if __name__ == "__main__":
    unittest.main()
