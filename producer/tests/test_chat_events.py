"""Tests for chat_events.to_chat_event, using raw IRC lines shaped like real Twitch output.

Run from the producer/ folder:
    python -m unittest discover tests
"""

import unittest

from chat_events import FIELDS, to_chat_event
from irc_parser import parse_line


def event_from(line: str) -> dict | None:
    return to_chat_event(parse_line(line))


class PrivmsgTest(unittest.TestCase):

    def test_cheer_from_first_time_chatter(self):
        event = event_from(
            "@badge-info=subscriber/12;badges=subscriber/12,premium/1;bits=100;display-name=Foo;"
            "emotes=301108032:0-8;first-msg=1;id=abc-123;tmi-sent-ts=1795485961053;user-id=1557790539 "
            ":foo!foo@foo.tmi.twitch.tv PRIVMSG #TheBurntPeanut :Cheer100 hi :) there"
        )
        self.assertEqual(event, {
            "type": "message",
            "channel": "theburntpeanut",
            "ts_ms": 1795485961053,
            "msg_id": "abc-123",
            "user_id": "1557790539",
            "username": "Foo",
            "text": "Cheer100 hi :) there",
            "badges": "subscriber/12,premium/1",
            "emotes": "301108032:0-8",
            "bits": 100,
            "is_first_msg": True,
            "notice": None,
        })

    def test_plain_message_defaults(self):
        event = event_from(
            "@badges=;display-name=Bar;emotes=;first-msg=0;id=m-1;tmi-sent-ts=1000;user-id=42 "
            ":bar!bar@bar.tmi.twitch.tv PRIVMSG #chan :hello"
        )
        self.assertEqual(event["badges"], "")
        self.assertEqual(event["emotes"], "")
        self.assertEqual(event["bits"], 0)
        self.assertIs(event["is_first_msg"], False)
        self.assertIsNone(event["notice"])

    def test_me_action_is_unwrapped(self):
        event = event_from(
            "@display-name=Bar;id=m-2;tmi-sent-ts=1000;user-id=42 "
            ":bar!bar@bar.tmi.twitch.tv PRIVMSG #chan :\x01ACTION waves\x01"
        )
        self.assertEqual(event["text"], "waves")

    def test_empty_display_name_falls_back_to_login(self):
        event = event_from(
            "@display-name=;id=m-3;tmi-sent-ts=1000;user-id=42 "
            ":bar!bar@bar.tmi.twitch.tv PRIVMSG #chan :hi"
        )
        self.assertEqual(event["username"], "bar")


class ModerationTest(unittest.TestCase):

    def test_clearmsg_is_msg_deleted(self):
        event = event_from(
            "@login=foo;target-msg-id=abc-123;tmi-sent-ts=1795485962000 "
            ":tmi.twitch.tv CLEARMSG #theburntpeanut :deleted text"
        )
        self.assertEqual(event["type"], "msg_deleted")
        self.assertEqual(event["msg_id"], "abc-123")
        self.assertEqual(event["username"], "foo")
        self.assertEqual(event["text"], "deleted text")
        for field in ("user_id", "badges", "emotes", "bits", "is_first_msg", "notice"):
            self.assertIsNone(event[field], field)

    def test_clearchat_with_user_is_timeout_ban(self):
        event = event_from(
            "@ban-duration=600;target-user-id=1557790539;tmi-sent-ts=1795485963000 "
            ":tmi.twitch.tv CLEARCHAT #theburntpeanut :foo"
        )
        self.assertEqual(event["type"], "timeout_ban")
        self.assertEqual(event["user_id"], "1557790539")
        self.assertEqual(event["username"], "foo")
        self.assertEqual(event["ts_ms"], 1795485963000)
        for field in ("msg_id", "text", "badges", "emotes", "bits", "is_first_msg", "notice"):
            self.assertIsNone(event[field], field)

    def test_clearchat_without_user_is_skipped(self):
        self.assertIsNone(event_from("@tmi-sent-ts=1000 :tmi.twitch.tv CLEARCHAT #chan"))


class UsernoticeTest(unittest.TestCase):

    def test_resub_with_message(self):
        event = event_from(
            "@badges=subscriber/12;display-name=Foo;emotes=;id=n-1;login=foo;msg-id=resub;"
            "system-msg=Foo\\ssubscribed\\sfor\\s12\\smonths;tmi-sent-ts=2000;user-id=1557790539 "
            ":tmi.twitch.tv USERNOTICE #chan :still here"
        )
        self.assertEqual(event["type"], "usernotice")
        self.assertEqual(event["notice"], "resub")
        self.assertEqual(event["msg_id"], "n-1")
        self.assertEqual(event["text"], "still here")
        self.assertEqual(event["badges"], "subscriber/12")
        self.assertIsNone(event["bits"])
        self.assertIsNone(event["is_first_msg"])

    def test_raid_without_message(self):
        event = event_from(
            "@badges=;display-name=;id=n-2;login=raider;msg-id=raid;tmi-sent-ts=3000;user-id=7 "
            ":tmi.twitch.tv USERNOTICE #chan"
        )
        self.assertEqual(event["notice"], "raid")
        self.assertIsNone(event["text"])
        self.assertEqual(event["username"], "raider")


class GeneralTest(unittest.TestCase):

    def test_every_event_has_exactly_the_contract_fields(self):
        lines = [
            "@id=m;tmi-sent-ts=1 :a!a@a.tmi.twitch.tv PRIVMSG #c :x",
            "@target-msg-id=m;tmi-sent-ts=1 :tmi.twitch.tv CLEARMSG #c :x",
            "@target-user-id=1;tmi-sent-ts=1 :tmi.twitch.tv CLEARCHAT #c :a",
            "@msg-id=sub;tmi-sent-ts=1 :tmi.twitch.tv USERNOTICE #c",
        ]
        for line in lines:
            self.assertEqual(tuple(event_from(line)), FIELDS, line)

    def test_other_commands_are_ignored(self):
        self.assertIsNone(event_from("@room-id=1 :tmi.twitch.tv ROOMSTATE #chan"))
        self.assertIsNone(event_from("PING :tmi.twitch.tv"))

    def test_missing_timestamp_becomes_null(self):
        event = event_from("@id=m :a!a@a.tmi.twitch.tv PRIVMSG #c :x")
        self.assertIsNone(event["ts_ms"])


if __name__ == "__main__":
    unittest.main()
