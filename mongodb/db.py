"""Shared MongoDB connection for the scripts in this folder."""

import os

from dotenv import load_dotenv
from pymongo import MongoClient

# Looks for a .env file starting from this folder and walking up to the repo root.
load_dotenv()

DEFAULT_URI = "mongodb://localhost:27017"
DEFAULT_DATABASE = "twitch_chat_pulse"


def get_database():
    """Return the project database, using the settings from .env."""
    uri = os.getenv("MONGODB_URI", DEFAULT_URI)
    database_name = os.getenv("MONGODB_DATABASE", DEFAULT_DATABASE)

    # Fail after 5 seconds instead of hanging if MongoDB is not running.
    # tz_aware=True returns dates as UTC datetimes instead of naive ones.
    client = MongoClient(uri, serverSelectionTimeoutMS=5000, tz_aware=True)
    return client[database_name]
