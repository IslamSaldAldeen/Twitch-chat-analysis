"""Create all MongoDB collections and their indexes. Safe to run more than once."""

from pymongo import ASCENDING

from db import get_database

# For each collection: a list of indexes.
# Each index is (list of fields, unique?). The unique index is the upsert key
# that the Spark jobs use (see docs/mongodb_writes.md).
COLLECTIONS = {
    "bot_risk": [
        (["channel", "window_start"], True),
    ],
    "highlights": [
        (["channel", "window_start"], True),
    ],
    "toxicity": [
        (["channel", "window_start"], True),
    ],
    "top_chatters": [
        (["channel", "stream_id", "user_id"], True),
    ],
    "spam_clusters": [
        (["channel", "window_start", "cluster_id"], True),
    ],
    "stream_reports": [
        (["stream_id"], True),
    ],
    "pds_benchmarks": [
        # No upsert key: every benchmark run is a new document.
        (["structure", "run_at"], False),
    ],
    "clips": [
        (["clip_id"], True),
    ],
    "baselines": [
        (["category", "size_bucket"], True),
    ],
}


def create_collection_if_missing(db, name):
    """Create the collection only if it does not exist yet."""
    if name in db.list_collection_names():
        print(f"{name}: already exists")
    else:
        db.create_collection(name)
        print(f"{name}: created")


def create_indexes(db, name, indexes):
    """Create the indexes. MongoDB skips an index that already exists."""
    for fields, unique in indexes:
        keys = [(field, ASCENDING) for field in fields]
        index_name = db[name].create_index(keys, unique=unique)
        print(f"  index {index_name} (unique={unique})")


def main():
    db = get_database()
    print(f"Database: {db.name}\n")

    for name, indexes in COLLECTIONS.items():
        create_collection_if_missing(db, name)
        create_indexes(db, name, indexes)

    print("\nDone.")


if __name__ == "__main__":
    main()
