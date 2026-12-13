# TwitchChatPulse

A real-time Twitch chat analytics system built using Apache Kafka, Apache Spark, and MongoDB.

The system collects Twitch chat messages and stream metadata, processes data in real time, and analyzes chat behavior to detect spam, bots, toxicity, viewer trends, and interesting moments.

## Project Goals

- Collect Twitch chat messages in real time.
- Monitor stream viewer counts and categories.
- Detect spam and suspicious chat patterns.
- Analyze bot-like behavior.
- Detect toxic content.
- Extract interesting stream highlights.
- Generate stream analytics and reports.

## Tech Stack

- Scala 2.13.18
- Apache Spark 4.2.0
- Apache Kafka 4.1.1
- MongoDB 8.0
- Python 3.10+
- SBT 1.13.0
- Twitch API

## Project Structure

```text
TwitchChatPulse/
├── producer/
│   ├── tests/
│   │   ├── test_chat_events.py
│   │   ├── test_fetch_clips.py
│   │   ├── test_inject_bots.py
│   │   ├── test_recorder.py
│   │   ├── test_replay.py
│   │   └── test_viewer_events.py
│   ├── chat_events.py
│   ├── chat_producer.py
│   ├── fetch_clips.py
│   ├── inject_bots.py
│   ├── irc_parser.py
│   ├── recorder.py
│   ├── replay.py
│   ├── viewer_events.py
│   ├── viewer_poller.py
│   └── requirements.txt
├── dashboard/
├── mongodb/
│   ├── requirements.txt
│   ├── db.py
│   ├── create_collections.py
│   └── seed_fake_data.py
├── data/
│   ├── recordings/        (local only, not committed)
│   └── sample/
├── docs/
├── src/
│   ├── main/
│   │   ├── resources/
│   │   │   └── log4j2.properties
│   │   └── scala/
│   │       └── com/
│   │           └── twitchchatpulse/
│   │               ├── batch/
│   │               ├── common/
│   │               ├── pds/
│   │               └── streaming/
│   └── test/
│       └── scala/
│           └── com/
│               └── twitchchatpulse/
│                   └── pds/
├── .env.example
├── .gitignore
├── docker-compose.yml
├── build.sbt
└── README.md
```

## Prerequisites

Make sure the following tools are installed:

- Java JDK 21
- Scala 2.13.18
- SBT 1.13.0
- Docker Desktop
- Python 3.10+
- Git

## Infrastructure Setup

Kafka and MongoDB run using Docker Compose.

Start the services:

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

Stop the services:

```bash
docker compose down
```

Kafka and MongoDB data persist in Docker volumes: `docker compose down` keeps them, `docker compose down -v` deletes them.

## Kafka Topics

The project uses two Kafka topics:

- `chat-messages`: Stores Twitch chat messages.
- `viewer-counts`: Stores stream viewer count updates.

Create the required topics:

```powershell
docker exec twitch-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic chat-messages --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

```powershell
docker exec twitch-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic viewer-counts --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

List available topics:

```powershell
docker exec twitch-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## Data contracts

### Kafka topics

| Topic | Key | Value |
|---|---|---|
| `chat-messages` | channel | chat event (JSON) |
| `viewer-counts` | channel | viewer event (JSON) |

### Chat event (`chat-messages`)

| Field | Type | Example / meaning |
|---|---|---|
| `type` | string | `message`, `msg_deleted`, `timeout_ban`, `usernotice` |
| `channel` | string | `theburntpeanut` (lowercase) |
| `ts_ms` | long | `1795485961053`: Twitch event time in milliseconds (used for windows and watermarks) |
| `msg_id` | string | message UUID (for `msg_deleted`: the deleted message's id) |
| `user_id` | string | `1557790539` (use this, not `username`, to count distinct users) |
| `username` | string | display name |
| `text` | string | message text |
| `badges` | string | `subscriber/12,premium/1` (empty if none) |
| `emotes` | string | Twitch emote ranges, e.g. `301108032:0-8` (third-party emotes appear only in `text`) |
| `bits` | int | `0` unless the message is a cheer |
| `is_first_msg` | boolean | first message ever from this user in this channel |
| `notice` | string | `usernotice` only: the kind of notice, from Twitch's `msg-id` tag, e.g. `raid`, `sub`, `resub`, `subgift` |

Fields that don't apply to a `type` are `null`. Every Scala job reads this with the same `StructType`,
defined once in `src/main/scala/com/twitchchatpulse/common/Schemas.scala`.

### Viewer event (`viewer-counts`)

| Field | Type | Example / meaning |
|---|---|---|
| `channel` | string | `theburntpeanut` |
| `viewer_count` | int | `36959` |
| `category` | string | Twitch category: `Just Chatting`, `Music`, a game title |
| `ts_ms` | long | time of the poll in milliseconds |
| `stream_id` | string | Twitch stream id, identifies one broadcast |
| `started_at` | string | stream start time (ISO 8601), to compute offsets for highlights |

## MongoDB collections

Database: `twitch_chat_pulse`. Times are stored as MongoDB `Date`.

The collections and their indexes are created by `mongodb/create_collections.py` (see "MongoDB Setup").
Each collection has a **unique index on its key**, so Spark jobs must write with upserts on that key.
How to do this with the MongoDB Spark Connector (`idFieldList`, replace vs update, field types) is explained in
[docs/mongodb_writes.md](docs/mongodb_writes.md).

### `bot_risk`: one document per channel per 1-minute window

Key: `channel` + `window_start`

| Field | Type | Meaning |
|---|---|---|
| `channel` | string | |
| `category` | string | stream category |
| `window_start`, `window_end` | Date | 1-minute event-time window |
| `messages` | int | chat messages in the window |
| `chatters_hll` | long | distinct chatters, `approx_count_distinct` |
| `viewers` | int | latest viewer count in the window |
| `chatters_per_1k` | double | `chatters_hll / viewers * 1000` |
| `baseline_low`, `baseline_high` | double | normal range for this category and channel size (from `baselines`) |
| `first_time_share` | double | share of chatters with `is_first_msg = true` |
| `risk_level` | string | `low`, `medium`, `high` |

### `baselines`: the normal chatter level per category and channel size

Key: `category` + `size_bucket`

| Field | Type | Meaning |
|---|---|---|
| `category` | string | Twitch category, or `__all__` for the fallback document |
| `size_bucket` | string | `<1k`, `1k-10k`, `10k-50k`, `50k+` (by viewers), or `__all__` |
| `chatters_per_1k_low` | double | 25th percentile |
| `chatters_per_1k_median` | double | median |
| `chatters_per_1k_high` | double | 75th percentile |
| `n_windows` | long | 1-minute windows used |
| `n_channels` | int | channels used |
| `computed_at` | Date | |

A category with no baseline uses the fallback document (`__all__` / `__all__`).

### `highlights`: one document per detected moment

Key: `channel` + `window_start`

| Field | Type | Meaning |
|---|---|---|
| `channel` | string | |
| `stream_id` | string | |
| `window_start`, `window_end` | Date | the 10-second window that triggered it |
| `offset_s` | int | seconds from stream start (matches the VOD timeline) |
| `trigger_token` | string | word or emote that spiked, e.g. `LUL` |
| `token_count` | long | Count-Min Sketch estimate in the window |
| `baseline_count` | double | average count over the previous 5 minutes |
| `msg_rate_ratio` | double | message rate vs previous 5 minutes, e.g. `5.0` |
| `strength` | string | `medium`, `high` |
| `matched_clip` | boolean | filled by the batch reports: a viewer clip exists within 30 s |
| `clip_url` | string | the matching clip, or `null` |

### `toxicity`: one document per channel per 5-minute window

Key: `channel` + `window_start`

| Field | Type | Meaning |
|---|---|---|
| `channel` | string | |
| `window_start`, `window_end` | Date | 5-minute window |
| `messages` | int | messages scored |
| `toxic_messages` | int | messages the model marked toxic |
| `toxic_share` | double | `toxic_messages / messages` |
| `toxic_users_hll` | long | distinct users who posted toxic messages |
| `alert` | boolean | share jumped above the alert threshold |
| `model` | string | Spark NLP model name and version |

### `top_chatters`: one document per user per stream

Key: `channel` + `stream_id` + `user_id`

| Field | Type | Meaning |
|---|---|---|
| `channel`, `stream_id` | string | |
| `user_id`, `username` | string | |
| `messages_est` | long | Count-Min Sketch estimate |
| `rank` | int | position in the top-k |
| `toxic_messages` | int | from the toxicity job |
| `label` | string | `engaged` (varied messages) or `spammy` (repeated text) |
| `updated_at` | Date | |

### `spam_clusters`: one document per near-duplicate cluster

Key: `channel` + `window_start` + `cluster_id`

| Field | Type | Meaning |
|---|---|---|
| `channel` | string | |
| `window_start`, `window_end` | Date | 5-minute batch |
| `cluster_id` | string | |
| `accounts` | int | distinct accounts in the cluster |
| `messages` | int | messages in the cluster |
| `sample_text` | string | one representative message |
| `user_ids` | array of string | up to 50 accounts |
| `new_account_share` | double | share of first-time or badge-less accounts |
| `avg_jaccard` | double | average similarity inside the cluster |
| `kind` | string | `crowd_reaction` or `suspicious` |

### `stream_reports`: one document per finished stream

Key: `stream_id`

| Field | Type | Meaning |
|---|---|---|
| `channel`, `stream_id`, `category` | string | |
| `started_at`, `ended_at` | Date | |
| `duration_s` | int | |
| `total_messages` | long | |
| `distinct_chatters` | long | |
| `avg_viewers`, `peak_viewers` | int | |
| `bot_risk_level` | string | `low`, `medium`, `high` |
| `suspicious_periods` | array | `{start_offset_s, end_offset_s, reason}` |
| `highlights` | array | `{offset_s, trigger_token, strength, matched_clip}` |
| `highlight_precision`, `highlight_recall` | double | against viewer-made clips |
| `toxic_share` | double | whole stream |
| `toxicity_peak` | object | `{offset_s, toxic_share}` |
| `top_chatters` | array | `{username, messages_est, label}`, top 10 |
| `generated_at` | Date | |

### `clips`: viewer-made clips, the answer key for highlights

Key: `clip_id`

| Field | Type | Meaning |
|---|---|---|
| `clip_id` | string | Twitch clip id |
| `channel`, `stream_id` | string | |
| `created_at` | Date | |
| `vod_offset_s` | int | position in the stream, if Twitch provides it |
| `duration_s` | double | |
| `title`, `url` | string | |
| `view_count` | int | |

### `pds_benchmarks`: one document per experiment run

No unique key: every run is inserted.

| Field | Type | Meaning |
|---|---|---|
| `structure` | string | `hll`, `cms`, `bloom`, `lsh` |
| `experiment` | string | e.g. `distinct chatters per minute` |
| `dataset` | string | recording file used |
| `params` | object | e.g. `{rsd: 0.02}`, `{eps: 0.001, confidence: 0.99}`, `{fpp: 0.01, expected_items: 100000}`, `{num_hash_tables: 5, threshold: 0.6}` |
| `n_items` | long | items processed |
| `error_metric` | string | e.g. `mean relative error`, `false positive rate`, `recall` |
| `error` | double | measured value |
| `memory_bytes_approx`, `memory_bytes_exact` | long | |
| `time_ms_approx`, `time_ms_exact` | long | |
| `run_at` | Date | |

## Python Producer Setup

Navigate to the producer directory:

```powershell
cd producer
```

Create a virtual environment:

```powershell
python -m venv .venv
```

Activate the virtual environment:

```powershell
.venv\Scripts\Activate.ps1
```

Install the required dependencies:

```powershell
pip install -r requirements.txt
```

## MongoDB Setup

The scripts in `mongodb/` create the collections and indexes in the `twitch_chat_pulse` database and fill them with fake data, so the dashboard and the Spark jobs can be developed before real data exists. They read `MONGODB_URI` and `MONGODB_DATABASE` from `.env` (see [Configuration](#configuration)) and default to `mongodb://localhost:27017` and `twitch_chat_pulse`.

MongoDB must be running (`docker compose up -d`). The commands below use the Windows `py` launcher; on other setups use `python` instead.

Navigate to the mongodb directory, then create and activate a virtual environment:

```powershell
cd mongodb
py -m venv .venv
.venv\Scripts\Activate.ps1
```

Install the required dependencies:

```powershell
pip install -r requirements.txt
```

Create the collections and indexes (safe to run again):

```powershell
py create_collections.py
```

Insert fake data. Every fake document has the field `source: "fake"`:

```powershell
py seed_fake_data.py            # fake streams on fixed dates (late November 2026)
py seed_fake_data.py --recent   # same data, but the streams end a few minutes ago
py seed_fake_data.py --clear    # delete only the fake documents
```

The fake baselines use the categories `Just Chatting`, `Grand Theft Auto VI`, `Music` and `League of Legends`.

Run `py seed_fake_data.py --clear` before real Spark jobs start writing, so fake and real documents never share a key. How Spark jobs must write to MongoDB (upserts, `idFieldList`) is explained in [docs/mongodb_writes.md](docs/mongodb_writes.md).

Check the document counts:

```powershell
docker exec twitch-mongodb mongosh twitch_chat_pulse --quiet --eval "db.getCollectionNames().forEach(c => print(c, db[c].countDocuments()))"
```

## Dashboard

A Streamlit dashboard reads the MongoDB collections. It has three pages:
- **Overview:** live, refreshes every 10 seconds.
- **Channel report:** one finished stream, from `stream_reports`.
- **Probabilistic structures:** the `pds_benchmarks` runs.

It uses `MONGODB_URI` and `MONGODB_DATABASE` from `.env`.

The sidebar switches between **Real data** and **Sample data** (the documents with `source: "fake"` from `mongodb/seed_fake_data.py`). It starts on real data if any exists, otherwise on sample data. Sections without data show which job fills them. Tested with Python 3.14.

From the repo root, create the virtual environment and install the dependencies:

```powershell
py -m venv dashboard\.venv
dashboard\.venv\Scripts\Activate.ps1
pip install -r dashboard\requirements.txt
```

Start the dashboard (opens on http://localhost:8501):

```powershell
streamlit run dashboard/app.py
```

To see the live Overview with sample data, run `py seed_fake_data.py --recent` in `mongodb/` first. Its streams end a few minutes before now.

Run the page tests (MongoDB must be running). They use the sample data and a temporary empty database, which they delete afterwards:

```powershell
pip install pytest
python -m pytest dashboard/tests -v
```

## Configuration

Copy `.env.example` to `.env` and configure the required Twitch credentials and local settings.

The environment file contains the following variables:

```dotenv
TWITCH_CLIENT_ID=
TWITCH_CLIENT_SECRET=
TWITCH_ACCESS_TOKEN=

TWITCH_CHANNELS=

KAFKA_BOOTSTRAP_SERVERS=localhost:9092

MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=twitch_chat_pulse
```

Twitch credentials are required when running Twitch API components.

Never commit real credentials or API secrets.

## Chat Producer

`producer/chat_producer.py` reads live Twitch chat and publishes every event to the `chat-messages` topic (key = channel), in the "Chat event" format described in "Data contracts". It connects anonymously (read-only), so no Twitch credentials are needed.

1. Set up the virtual environment as described in "Python Producer Setup".

2. Set the channels in `.env` (project root), comma-separated, without `#`:

```dotenv
TWITCH_CHANNELS=channel1,channel2,channel3
```

3. Start Kafka and create the topics (see "Kafka Topics"), then run from the `producer` folder:

```powershell
python chat_producer.py
```

Every 10 seconds it prints a throughput line (events per type, skipped IRC commands, total sent, Kafka errors). It reconnects to Twitch automatically. Stop it with Ctrl+C; buffered messages are sent to Kafka before it exits.

Run the tests from the `producer` folder (no Kafka or Twitch needed):

```powershell
python -m unittest discover tests
```

## Viewer Poller

`producer/viewer_poller.py` asks the Twitch API every 60 seconds which channels are live and publishes one event per live channel to the `viewer-counts` topic (key = channel), in the "Viewer event" format described in "Data contracts". Offline channels produce no event. It runs as its own process, next to the chat producer.

Unlike the chat producer, it needs Twitch credentials:

1. Enable two-factor authentication on your Twitch account (Settings > Security and Privacy). Twitch requires it to register an app.

2. Open the [Twitch developer console](https://dev.twitch.tv/console/apps) and click **Register Your Application**:
   - **Name**: any unique name that does not contain the word "Twitch"
   - **OAuth Redirect URLs**: `http://localhost` (required by the form, not used by the poller)
   - **Category**: Analytics Tool
   - **Client Type**: Confidential

3. Open the app with **Manage**, copy the Client ID, click **New Secret**, and set these values in `.env` (project root):

```dotenv
TWITCH_CLIENT_ID=your_client_id
TWITCH_CLIENT_SECRET=your_client_secret
TWITCH_CHANNELS=channel1,channel2,channel3
```

`TWITCH_ACCESS_TOKEN` can stay empty: the poller gets its own token and renews it.

4. Set up the virtual environment (see "Python Producer Setup"), start Kafka and create the topics (see "Kafka Topics"), then run from the `producer` folder:

```powershell
python viewer_poller.py
```

After every poll it prints one line with the number of live channels, events sent and errors. Stop it with Ctrl+C.

Check the events in the topic (Ctrl+C to exit):

```powershell
docker exec -it twitch-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic viewer-counts --from-beginning
```

## Recording and Replay

Record live events to files once, then replay them into Kafka as often as needed, without live streams or Twitch credentials. Run all commands from the `producer` folder, with Kafka running and the topics created.

### Record

Add `--record <session>` to one or both programs, each in its own terminal. They can use the same session name:

```powershell
python chat_producer.py --record evening1
```

```powershell
python viewer_poller.py --record evening1
```

Session names may contain letters, digits, `-` and `_`. The events are still published to Kafka and also saved, one JSON object per line, in `data/recordings/evening1/`:

- `chat_messages.jsonl`: events of the `chat-messages` topic
- `viewer_counts.jsonl`: events of the `viewer-counts` topic

Stop with Ctrl+C. Using the same session name again continues the same files.

Recordings are not committed: `data/recordings/` is in `.gitignore`.

### Replay

```powershell
python replay.py --session evening1 --speed 10
```

- `--session`: a recording in `data/recordings/`.
- `--path`: any other folder, instead of `--session`, e.g. `../data/sample`.
- `--speed`: `1` (default, original timing), `10` or `50` times faster. Only the sending is faster. By default every event keeps its original `ts_ms`, so the time between events in the data does not change.
- `--shift-to-now`: moves `ts_ms` and `started_at` so that the recording starts now.

| Purpose | Command |
|---|---|
| Tests | `python replay.py --session evening1 --speed 10` (or `50`) |
| Tests without your own recording | `python replay.py --path ../data/sample --speed 10` |
| Demo that looks live | `python replay.py --session evening1 --speed 1 --shift-to-now` |

Use `--shift-to-now` only with `--speed 1`: at 10x or 50x, the event times would run ahead of the clock into the future.

`data/sample/` contains about 5 minutes of real chat and viewer counts from two channels, with the users anonymized. Its files are named `chat_sample.jsonl` and `viewer_counts_sample.jsonl`; replay looks for these names when a folder has no `chat_messages.jsonl` or `viewer_counts.jsonl`.

Every 10 seconds it prints the progress, and at the end how many events were sent and confirmed by Kafka.

Do not replay into topics that are receiving live data: replayed events with old timestamps can fall behind the Spark watermark and be dropped as late.

## Bot Injection

`producer/inject_bots.py` copies a recording and adds fake bot activity to the copy. Because we know exactly what was added, we can measure how well the bot and spam detection finds it. It makes two independent changes, each in one channel and one time window:

- **Chat spam bots**: fake accounts that all post the same message at a steady rate. About half of the messages are identical, the rest slightly changed.
- **View bots**: the viewer counts are multiplied, without any extra chat.

Run it from the `producer` folder. Kafka is not needed, and the original recording is never changed:

```powershell
python inject_bots.py --session evening1 --out evening1_bots
```

This writes a new session to `data/recordings/evening1_bots/`: `chat_messages.jsonl`, `viewer_counts.jsonl` and `ground_truth.json`. It stops if that session already exists.

| Option | Meaning | Default |
|---|---|---|
| `--session` or `--path` | the recording to copy, as in replay | required |
| `--out` | name of the new session | required |
| `--seed` | the same seed gives the same result | `1` |
| `--spam-channel`, `--view-channel` | where to inject | busiest chat that is live in both windows |
| `--spam-start`, `--view-start` | time after the recording start, e.g. `90s`, `30m`, `1h30m` | at 25% and 60% of the recording |
| `--spam-duration`, `--view-duration` | length of the window | 20% of the recording, at most `10m` |
| `--bots` | number of fake accounts | `50` |
| `--interval` | each bot posts once per interval | `20s` |
| `--factor` | viewer counts are multiplied by this | `3` |

Spam raises the number of chatters per viewer and view bots lower it. Keep the two windows apart in the same channel (as the defaults do), or the effects can hide each other.

### Ground truth

`ground_truth.json` contains the source recording, the seed, all parameters, the number of lines written, and one entry per injection:

| `kind` | Fields |
|---|---|
| `chat_spam` | `channel`, `start_ts_ms`, `end_ts_ms`, `messages`, `identical_messages`, `near_identical_messages`, `bot_user_ids` |
| `view_bots` | `channel`, `start_ts_ms`, `end_ts_ms`, `factor`, `changed_events` |

A window includes `start_ts_ms` but not `end_ts_ms`.

### Replay the result

```powershell
python replay.py --session evening1_bots --speed 10
```

Do not use `--shift-to-now` when comparing the results with `ground_truth.json`: it changes the event times, but the file keeps the original ones. As with every replay, do not send it into topics that are receiving live data.

## Twitch Clips

`producer/fetch_clips.py` gets the clips that viewers made during a recording. A clip marks a moment viewers found worth keeping, so the clips are the answer key for highlight detection. Run it after the recording, from the `producer` folder. It needs `TWITCH_CLIENT_ID` and `TWITCH_CLIENT_SECRET` in `.env`, but not Kafka:

```powershell
python fetch_clips.py --session evening1
python fetch_clips.py --session evening1 --no-mongo     # only the file, MongoDB not needed
```

| Option | Meaning |
|---|---|
| `--session` or `--path` | the recording, as in replay |
| `--no-mongo` | write only `clips.jsonl` |

How it works:

1. From `viewer_counts.jsonl` it takes each stream (`channel`, `stream_id`) and the first and last time it was polled. Channels without viewer events are not included.
2. For each stream it asks the Twitch API for the clips created in that time. Twitch cuts the times to whole minutes, so the end is rounded up to the next minute. Long streams are asked in 1-hour parts, because Twitch returns at most about 1000 clips per request.
3. It writes all clips to `clips.jsonl` in the recording folder, one JSON object per line in the `clips` format (see "Data contracts"), with `created_at` as text. The file is replaced on every run.
4. It upserts them into the MongoDB collection `clips` by `clip_id`, so running it again updates the clips instead of adding them twice. Run `create_collections.py` once before, for the unique index.

Notes:

- `clips.jsonl` lets teammates use the clips without a Twitch app: share it together with the recording.
- `vod_offset_s` is the position in the stream's video (VOD). It is `null` until Twitch has created the VOD, often for some minutes after the clip, and stays `null` if the streamer keeps no VODs. Running the script again later fills it in.
- `view_count` is the number when the script ran.
- If a Twitch request fails, nothing is written and an older `clips.jsonl` stays unchanged.
- Bot injection does not change the stream times, so a recording and its `_bots` copy have the same clips.

## Running the Scala Project

Compile the project:

```bash
sbt compile
```

Run the Spark setup check:

```bash
sbt "runMain com.twitchchatpulse.common.SparkSetupCheck"
```

These commands require SBT to be available in the system PATH. Alternatively, use the SBT Tool Window in IntelliJ IDEA to run the corresponding tasks.

### Running the Spark Kafka Check

`SparkKafkaCheck` reads the `chat-messages` topic and prints every message to the console. Start the services and create the topics first.

```bash
sbt "runMain com.twitchchatpulse.streaming.SparkKafkaCheck"
```

The job saves its progress in a checkpoint folder, so after a restart it continues where it stopped. The default folder is `checkpoints/spark-kafka-check` inside the project (git-ignored). To use another folder, pass it as the first argument:

```bash
sbt "runMain com.twitchchatpulse.streaming.SparkKafkaCheck C:/path/to/checkpoint"
```

If Kafka's data was deleted (`docker compose down -v`), delete the `checkpoints/` folder before running again.

To send test messages, open a second terminal and start the console producer, then type one JSON message per line (Ctrl+C to exit):

```bash
docker exec -it twitch-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic chat-messages
```

Example message:

```json
{"type":"message","channel":"test_channel","ts_ms":1796500000000,"msg_id":"test-001","user_id":"123","username":"TestUser","text":"Hello TwitchChatPulse!","badges":"","emotes":"","bits":0,"is_first_msg":false}
```

In Git Bash, prefix the command with `MSYS_NO_PATHCONV=1`, otherwise the `/opt/...` path is rewritten to a Windows path and the command fails:

```bash
MSYS_NO_PATHCONV=1 docker exec -it twitch-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic chat-messages
```

### JVM Options (Java 17+)

`build.sbt` runs programs in a separate JVM (`fork := true`) with the `--add-opens` flags that Spark needs on Java 17+, so `sbt run` and `sbt runMain` apply them automatically.

If you start a program with IntelliJ's green run button (Application run configuration), the sbt settings are not used. Paste the same flags into the run configuration's **VM options**:

```text
-XX:+IgnoreUnrecognizedVMOptions --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true
```

If you change javaOptions in build.sbt, update this line too.

### Windows Note

Spark checkpoints need Hadoop's Windows binaries. Set `HADOOP_HOME` to a folder whose `bin` folder contains `winutils.exe` and `hadoop.dll`, and add `%HADOOP_HOME%\bin` to `PATH`.

## Spam Clusters (MinHash LSH)

Finds groups of accounts that post nearly the same text in the same channel and window. The shared code is in `pds/SpamClusters.scala`:

1. Normalize the text (lowercase, single spaces). Texts under 3 characters are skipped.
2. Group the messages of each channel into 5-minute windows. Identical texts are compared only once.
3. Turn each text into its set of character 3-grams.
4. MinHash LSH finds the pairs with Jaccard similarity of at least 0.7. Pairs of the same account do not count.
5. Linked texts form a cluster (connected components). Clusters with fewer than 3 accounts are dropped.
6. Each cluster gets a `kind`: `suspicious` or `crowd_reaction` (see the table below).

### Streaming job

Before the first run, create the collections (`python create_collections.py` in `mongodb/`) and remove fake data (`python seed_fake_data.py --clear`).

```bash
sbt "runMain com.twitchchatpulse.streaming.SpamClustersStreaming"
```

| Option | Default | Meaning |
|---|---|---|
| `--checkpoint` | `checkpoints/spam-clusters` | progress folder |
| `--starting-offsets` | `latest` | `earliest` reads all of Kafka; only used with a new checkpoint |
| `--hash-tables` | `5` | MinHash hash tables |
| `--min-accounts` | `3` | smallest cluster |

Environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `MONGODB_URI`, `MONGODB_DATABASE`.

- Each finished window is written to `spam_clusters` with an upsert on `channel, window_start, cluster_id`, so repeated windows never create duplicates.
- A window is written when the watermark passes its end, that is after newer messages arrive. The last window of a replay stays open.
- To replay a recording again, use a new `--checkpoint` folder. With the old one, all its messages count as late and are dropped.
- Old clusters are never deleted. After changing a parameter, clear the collection: `db.spam_clusters.deleteMany({})`.

Test with a recording: start the job, wait until `checkpoints/<folder>/offsets/0` exists, then run `python replay.py --session live2h_bots --speed 10`. Expected: about 1600 clusters, 3 of them `suspicious` (hasanabi, the three windows of the injected spam, 50 bot accounts each).

### Parameters

| Parameter | Value | Why |
|---|---|---|
| Window | 5 minutes | `spam_clusters` contract; long enough for bots that post every 20 s |
| Watermark | 30 seconds | chat events arrive almost in order; keeps the output delay short |
| Text features | character 3-grams | small changes (an extra letter or emote) keep most 3-grams |
| Similarity | Jaccard ≥ 0.7 | groups slightly changed copies, keeps different sentences apart |
| Hash tables | 5 | pair recall 0.9998 (1 table: 0.894); more tables cost time and give little |
| `suspicious` | ≥ 5 accounts, ≥ 70% new accounts, text ≥ 15 characters | new account: first message in the channel or no badges |

The 15-character rule was added after looking at `live2h_bots`: without it, 3 short crowd reactions (at most 9 characters) were marked suspicious. On `test10_bots`, a different recording, the rule gives no false positive either.

Checks of the shared code (52 checks, no Kafka or MongoDB):

```bash
sbt "Test/runMain com.twitchchatpulse.pds.SpamClustersCheck"
```

### Benchmark

`pds/SpamLshBenchmark.scala` compares LSH with an exact all-pairs Jaccard on recordings (files only, no Kafka):

```bash
sbt "runMain com.twitchchatpulse.pds.SpamLshBenchmark data/recordings/live2h_bots data/recordings/test10_bots"
```

| Option | Default |
|---|---|
| `--hash-tables` | `1,3,5,10` |
| `--scaling-minutes` (per channel) | `1,5,15,30,60,120` |
| `--cross-channel-minutes` (all channels in one window) | `1,5,15,30,60`, or `none` |
| `--no-write` | insert nothing into MongoDB |

The run takes about 20 minutes. The rows are saved to `target/lsh-benchmark/rows-<time>.jsonl`, then inserted into `pds_benchmarks` (58 rows for the two recordings). Exact is split into blocks of about 2000 texts, so it uses all cores like LSH. Times are single runs after a warm-up. Memory is estimated: exact holds the 3-gram sets, LSH the MinHash values.

Results on `live2h_bots` (5-minute windows, about 70,000 distinct texts):

| Hash tables | Pair recall | LSH time | LSH memory |
|---|---|---|---|
| 1 | 0.894 | 6.7 s | 4.5 MB |
| 3 | 0.995 | 10.3 s | 10.6 MB |
| 5 | 0.9998 | 17.1 s | 16.8 MB |
| 10 | 1.000 | 33.5 s | 31.9 MB |
| exact | 1 | 3.5 s | 101.9 MB |

Scaling (5 hash tables). Compared pairs = all pairs the exact method checks. Candidate share = pairs LSH has to check / compared pairs.

| Windows | Compared pairs | Exact | LSH | Candidate share |
|---|---|---|---|---|
| per channel, 1 min | 6.0 M | 2.0 s | 12.0 s | 9.5% |
| per channel, 5 min | 25.2 M | 3.5 s | 17.1 s | 8.3% |
| per channel, 15 min | 66.8 M | 13.4 s | 32.1 s | 8.1% |
| per channel, 30 min | 119 M | 19.0 s | 61.3 s | 8.4% |
| per channel, 60 min | 213 M | 23.3 s | 78.6 s | 7.8% |
| per channel, 120 min | 267 M | 26.7 s | 107.6 s | 8.3% |
| all channels, 1 min | 21.5 M | 3.1 s | 12.4 s | 5.6% |
| all channels, 5 min | 94.5 M | 11.3 s | 27.2 s | 5.1% |
| all channels, 15 min | 259 M | 27.0 s | 51.2 s | 4.9% |
| all channels, 30 min | 461 M | 37.8 s | 121.7 s | 5.1% |
| all channels, 60 min | 821 M | 86.9 s | 225.0 s | 5.4% |

Fitted growth (time = c · pairs^b): per channel exact b = 0.73, LSH b = 0.59; all channels exact b = 0.88, LSH b = 0.79. The lines would meet only at about 0.9 and 6.5 trillion compared pairs, far beyond any real chat window. All channels at 120 minutes took more than 15 minutes and is not in the default.

Detection against `ground_truth.json` (5-minute windows, 5 hash tables):

| Recording | Bots found | Precision / recall / F1 | Spam minutes flagged | Flagged minutes outside the spam |
|---|---|---|---|---|
| `live2h_bots` | 50 of 50 | 1.000 / 1.000 / 1.000 | 100% | 5.0 |
| `test10_bots` | 50 of 50 | 1.000 / 1.000 / 1.000 | 100% | 7.7 |

Exact pairs give the same detection. The minutes outside come from the 5-minute windows: the spam starts and ends inside a window.

Conclusion: on this data, exact all-pairs is 2–6 times faster than Spark's MinHash LSH, while LSH uses 6–8 times less memory with near-perfect recall. LSH does not get ahead because its candidate share stays at 5–9%. Short chat texts have few 3-grams, so many texts share MinHash values and land in the same buckets, and each candidate check in Spark costs much more than one exact comparison.

### Troubleshooting

| Problem | Cause |
|---|---|
| Spark or Python writes succeed, but the Docker MongoDB stays empty | A local Windows MongoDB service also listens on `localhost:27017` and gets the connections. Stop it and set it to Manual (`services.msc`, service "MongoDB"). |
| `late messages dropped` | the checkpoint has already seen later times; use a new checkpoint folder |
| No `[spam]` lines during a replay | the replay started before the job was ready, or the window is still open |

## Distinct Chatters (HyperLogLog)

The bot-risk job counts distinct chatters per channel per 1-minute window with `approx_count_distinct(user_id)`, which uses Spark's default rsd of 0.05 (`chatters_hll` in `bot_risk`). `pds/HllBenchmark.scala` compares it with exact counting on recordings (files only, no Kafka). Messages are filtered like the bot-risk job: `type = "message"` with a channel and a user_id, with or without text.

```bash
sbt "runMain com.twitchchatpulse.pds.HllBenchmark data/recordings/live2h_bots data/recordings/test10_bots"
sbt "Test/runMain com.twitchchatpulse.pds.HllCheck"   # checks on small data with known answers
```

| Option | Default |
|---|---|
| `--rsd` | `0.01,0.02,0.05,0.1` |
| `--scaling-minutes` (per channel) | `1,5,15,60` |
| `--no-write` | insert nothing into MongoDB |

The rows are saved to `target/hll-benchmark/rows-<time>.jsonl`, then inserted into `pds_benchmarks` with `structure = "hll"` (170 rows for the two recordings). Windows longer than the recording are skipped. Relative error = |estimate − exact| / exact per window. Times are single runs after one warm-up, so they vary between runs. Memory: HLL sketches as Spark sizes them (`approx_count_distinct`) or as stored (`hll_sketch_agg`, `octet_length`); exact sets as `java.util.HashSet` estimated with `SizeEstimator`. `pds/BenchmarkIO.scala` holds the code both benchmarks share (reading recordings, saving and inserting rows).

### Accuracy per rsd

`live2h_bots`, 1-minute windows per channel (1,434 windows, at most 474 chatters). rsd is one standard deviation, so about 68% of the windows are expected within rsd and 95% within 2·rsd; Spark rounds the number of registers up, so its true rsd is a bit lower.

| rsd | true rsd | sketch | mean error | p95 error | max error | within rsd | within 2·rsd | memory, all windows | time |
|---|---|---|---|---|---|---|---|---|---|
| 0.01 | 0.81% | 13.1 KB | 0.13% | 0.79% | 7.1% | 96.3% | 98.7% | 18.8 MB | 1.81 s |
| 0.02 | 1.63% | 3.3 KB | 0.30% | 1.75% | 7.1% | 96.4% | 99.5% | 4.7 MB | 0.65 s |
| 0.05 | 4.60% | 416 B | 1.41% | 6.25% | 33.3% | 91.9% | 99.2% | 0.60 MB | 0.30 s |
| 0.10 | 9.19% | 104 B | 3.78% | 12.8% | 33.3% | 89.2% | 99.0% | 0.15 MB | 0.25 s |
| exact | | | 0 | 0 | 0 | | | 6.3 MB | 1.25 s |

`test10_bots` (146 windows) gives the same picture: at rsd 0.05 a mean error of 1.5%, p95 5.6%, 94% within rsd and 100% within 2·rsd.

The errors are smaller than rsd because most 1-minute windows hold few chatters, and HLL++ counts small sets almost exactly (linear counting). The 33% maximum comes from windows with only a few chatters, where a count that is off by one is already a large relative error. Spark's HLL++ always allocates all its registers, so at rsd 0.01 and 0.02 the sketches of small windows take as much memory as the exact sets or more.

### Scaling

`live2h_bots`. Memory is that of the largest window of each scope: its exact id set against one sketch.

| Scope | chatters in largest window | exact set | sketch (rsd 0.05) | mean error, rsd 0.05 | max error, rsd 0.05 | mean error, rsd 0.02 |
|---|---|---|---|---|---|---|
| per channel, 1 min | 474 | 37.9 KB | 416 B | 1.41% | 33.3% | 0.30% |
| per channel, 5 min | 955 | 76.1 KB | 416 B | 1.74% | 20.0% | 0.40% |
| per channel, 15 min | 1,564 | 158.4 KB | 416 B | 1.62% | 14.3% | 0.34% |
| per channel, 60 min | 3,529 | 332.4 KB | 416 B | 2.10% | 6.7% | 0.48% |
| per channel, whole recording | 5,731 | 480.9 KB | 416 B | 2.73% | 8.5% | 0.73% |
| all channels, whole recording | 16,688 | 1.60 MB | 416 B | 8.56% (one window) | | 2.56% |

Exact memory grows by about 80–96 bytes per chatter; the sketch stays the same size. Over larger scopes the mean error moves toward the true rsd, because fewer windows are small. "All channels" is a single window, so its error is one sample (1.9 standard errors at rsd 0.05), not a mean.

### Merging per-minute counts

`approx_count_distinct` cannot be stored or merged, so this part uses Spark's mergeable DataSketches functions: per-minute sketches (`hll_sketch_agg`, lgConfigK chosen so that 1.04/√2^lgK ≤ rsd) merged with `hll_union_agg` and read with `hll_sketch_estimate`. `live2h_bots`, 1,434 per-minute windows:

| Method | stored | hourly per channel (mean / max error) | whole recording per channel (mean / max) | all channels |
|---|---|---|---|---|
| sum of per-minute counts | 11.5 KB | +206% / +475% | +308% / +600% | +302% |
| lgConfigK 14 (rsd 0.01) | 545 KB | 0.02% / 0.28% | 0.02% / 0.26% | 1.33% |
| lgConfigK 12 (rsd 0.02) | 545 KB | 0.21% / 1.23% | 0.15% / 0.71% | 1.71% |
| lgConfigK 9 (rsd 0.05) | 329 KB | 1.46% / 6.00% | 1.79% / 6.61% | 1.41% |
| lgConfigK 7 (rsd 0.1) | 180 KB | 4.92% / 16.3% | 5.41% / 16.7% | 2.82% |
| exact (per-minute id sets) | 6.3 MB | 0 | 0 | 0 |

- **Sum of per-minute counts is wrong:** a chatter is counted once for every minute they write in. On `live2h_bots` the sum is about 3–4 times the real number of chatters (on `test10_bots` about 2 times). A merge of sketches cannot overcount: a user always lands in the same register with the same value, and the merge keeps the larger value of each register, so repeats add nothing.
- **Estimators:** a sketch built from messages estimates with its HIP accumulator (standard error about 0.836/√K). After a union of two or more sketches, DataSketches can only use the registers (composite estimator, about 1.04/√K), which is what lgConfigK is chosen for. A merged window built from a single minute keeps the HIP estimate and is a little more accurate.
- **LIST/SET mode:** a DataSketches sketch with few users stores the hashed ids themselves instead of registers, so it is small and almost exact. That is why lgConfigK 12 and 14 store the same 545 KB here and lgConfigK 14 is almost exact per channel. Spark's `approx_count_distinct` has no such mode, so its 1-minute sketches use more memory (0.60 MB at rsd 0.05 against 329 KB at lgConfigK 9).
- Merging took 0.15–0.54 s, counting exactly from the messages 0.30–1.13 s.

### Chosen rsd: keep 0.05

- **Accurate enough for bot-risk.** At 1-minute windows the mean error is 1.4–1.5% and the p95 6%. `risk_level` compares `chatters_per_1k` with 50% and 100% of `baseline_low`, so an error of a few percent only matters for windows that are already right at a threshold. `first_time_share` divides two estimates, so its error can be about twice as large, which is still small next to those thresholds.
- **Smaller rsd does not pay off at this window size.** rsd 0.02 uses about as much memory as exact counting (4.7 MB against 6.3 MB), and rsd 0.01 three times more and is slower than exact.
- **Larger rsd saves little.** rsd 0.1 saves 312 bytes per window but doubles the p95 error to 13%.
- **Fixed memory in a bot flood.** Exact state grows with every new account, exactly when bots flood a channel; a 416-byte sketch per window does not.
- **Totals over longer periods** must never be the sum of `chatters_hll` (3–4 times too high). If the team needs hourly or per-stream chatter totals, storing an `hll_sketch_agg` sketch (lgConfigK 9, about 330 KB for 2 hours of all channels) and merging it would be the way; that would be a change to the `bot_risk` contract and is only a suggestion here.

## Toxicity Streaming Job

`toxicity/ToxicityStreamingJob.scala` reads `chat-messages` from Kafka and keeps real chat messages: `type = "message"`, non-empty text, no service bots (Nightbot, StreamElements, ...), no `!commands`. It scores a random share of them with the toxicity model (`roberta_toxicity_classifier_s_nlp`, Spark NLP) and counts them per channel in 5-minute windows (watermark 2 minutes). Each window is upserted into `toxicity` on `channel, window_start` with the message count, toxic messages, toxic share, distinct toxic users (HyperLogLog) and an `alert` flag. The filter and model code is shared with the evaluation export (`toxicity/ToxicityPipeline.scala`).

The first run downloads the model (about 450 MB) to `~/cache_pretrained`; later runs load it from disk. Scoring is the slow part, so on a busy chat lower the sample rate.

```powershell
sbt "runMain com.twitchchatpulse.toxicity.ToxicityStreamingJob"
```

The first argument is the checkpoint folder (default `checkpoints/toxicity-stream`). To read the same Kafka events again, use a new folder:

```powershell
sbt "runMain com.twitchchatpulse.toxicity.ToxicityStreamingJob checkpoints/toxicity-run2"
```

| Environment variable | Default | Meaning |
|---|---|---|
| `TOXICITY_SAMPLE_RATE` | `1.0` | share of messages that are scored, between 0.0 and 1.0 |
| `TOXICITY_ALERT_SHARE` | `0.10` | toxic share that sets `alert` |
| `TOXICITY_ALERT_MIN_MESSAGES` | `50` | a window needs at least this many messages for an alert |
| `TOXICITY_MAX_OFFSETS_PER_TRIGGER` | `3000` | most Kafka events read per micro-batch |
| `TOXICITY_STARTING_OFFSETS` | `earliest` | where a new checkpoint starts reading: `earliest` or `latest` |

`KAFKA_BOOTSTRAP_SERVERS`, `MONGODB_URI` and `MONGODB_DATABASE` are read too. Set the variables in the same PowerShell window before starting the job, for example:

```powershell
$env:TOXICITY_SAMPLE_RATE = "0.5"
$env:TOXICITY_STARTING_OFFSETS = "latest"
sbt "runMain com.twitchchatpulse.toxicity.ToxicityStreamingJob"
```

A window is updated after every micro-batch while it is open, so the same document can be written several times with growing counts.

## Toxicity Evaluation

How good the model is on Twitch chat was measured on a hand-labelled sample. The method, the results and the conclusion are in [docs/toxicity_evaluation.md](docs/toxicity_evaluation.md). Short version: precision 7% (7 of 100 flagged messages are toxic), 3 of 200 not-flagged messages are toxic; the model reacts mostly to swearing.

`toxicity/ToxicityLabelExport.scala` scores a JSONL chat file with the same filter and model as the streaming job (no Kafka, no MongoDB) and writes three CSV files:
- `all_scored.csv`: every scored message with `is_toxic` and `timed_out_after` (a timeout or ban of the same user within 60 seconds)
- `to_label.csv`: 100 random flagged and 200 random not-flagged messages (seed 42), shuffled, without the model output, with an empty `label` column
- `to_label_key.csv`: `msg_id`, `is_toxic` and `timed_out_after` for the same 300 messages

Arguments: input file (default `data/sample/chat_sample.jsonl`) and output folder (default `output/toxicity_eval`, git-ignored).

```powershell
sbt "runMain com.twitchchatpulse.toxicity.ToxicityLabelExport"
sbt "runMain com.twitchchatpulse.toxicity.ToxicityLabelExport data/recordings/<session>/chat_messages.jsonl output/toxicity_eval"
```

The labels (`msg_id,label`) and the key are in `data/eval/`, without usernames or message text. `scripts/score_toxicity_labels.py` (standard library only) prints precision, miss rate, their 95% Wilson intervals, the estimated recall and true toxic share for the full run, and the timeout check. The full-run totals are arguments, with the values of the evaluated run as defaults:

```powershell
py scripts/score_toxicity_labels.py
py scripts/score_toxicity_labels.py --labels data/eval/toxicity_labels.csv --key data/eval/toxicity_label_key.csv --scored-total 21879 --flagged-total 464
```

## Bloom Filter Benchmark

`pds/BloomFilterBenchmark.scala` answers "is this chatter returning or new?" with a Bloom filter and compares it with an exact `HashSet` (file only, no Kafka). The recording is split at the median `ts_ms`: the users of the first half are the history, the users of the second half are checked against it. Users are matched across all channels.

For each target false positive probability (fpp 0.1, 0.01, 0.001) it measures the false positive rate (new users called returning), false negatives (always 0), the filter size against the exact set, and the time (median of 3 runs). One document per fpp is inserted into `pds_benchmarks` with `structure = "bloom"`; every run adds new documents.

The first argument is the input JSONL file (default `data/sample/chat_sample.jsonl`). `MONGODB_URI` and `MONGODB_DATABASE` are read from the environment.

```powershell
sbt "runMain com.twitchchatpulse.pds.BloomFilterBenchmark"
sbt "runMain com.twitchchatpulse.pds.BloomFilterBenchmark data/recordings/<session>/chat_messages.jsonl"
```

## Batch Reports

Three batch jobs in `batch/` read the MongoDB collections that the streaming jobs write and add results to them. They use `MONGODB_URI` and `MONGODB_DATABASE` (shared code in `MongoHelper.scala`).

All three take the data mode as the first argument:
- `real` (default): only documents without a `source` field
- `fake`: only the sample documents (`source: "fake"`) from `mongodb/seed_fake_data.py`, to try the jobs without real data

| Job | Reads | Writes |
|---|---|---|
| `BaselinesJob` | `bot_risk` | `baselines`: 25th percentile, median and 75th percentile of chatters per 1K viewers per category and size bucket (groups with fewer than 30 windows are dropped), plus the `__all__` fallback document; replaced on `category, size_bucket` |
| `HighlightClipMatchJob` | `highlights`, `clips` | `matched_clip` and `clip_url` in `highlights`; prints precision and recall of the highlights against the viewer clips |
| `StreamReportsJob` | viewer and chat events, `bot_risk`, `toxicity`, `highlights`, `clips`, `top_chatters` | `stream_reports`: one document per finished stream, replaced on `stream_id` |

`StreamReportsJob` takes a recording folder as an optional second argument (real mode only). It then reads the chat and viewer events from the files in that folder (`chat_messages.jsonl` and `viewer_counts.jsonl`, or the sample files in `data/sample`) instead of from Kafka, which keeps events for only 7 days. A stream counts as finished 10 minutes after its last viewer poll, or when its channel has a newer stream.

Run them in this order, after the streaming jobs have written data (bot risk, highlights, toxicity, top chatters) and the clips were fetched:

```powershell
sbt "runMain com.twitchchatpulse.batch.BaselinesJob"
sbt "runMain com.twitchchatpulse.batch.HighlightClipMatchJob"
sbt "runMain com.twitchchatpulse.batch.StreamReportsJob"
```

1. `BaselinesJob` first: the bot-risk job reads `baselines` when it starts, so run it again after collecting more `bot_risk` windows, then restart the bot-risk job.
2. `HighlightClipMatchJob` next, so the highlights carry their matched clips.
3. `StreamReportsJob` last, because it summarises all the other collections.

With a recording, or with the sample data:

```powershell
sbt "runMain com.twitchchatpulse.batch.StreamReportsJob real data/recordings/<session>"
sbt "runMain com.twitchchatpulse.batch.StreamReportsJob real data/sample"
```

With the fake data (no Kafka needed):

```powershell
sbt "runMain com.twitchchatpulse.batch.BaselinesJob fake"
sbt "runMain com.twitchchatpulse.batch.HighlightClipMatchJob fake"
sbt "runMain com.twitchchatpulse.batch.StreamReportsJob fake"
```

Running a job again replaces its earlier results, so it is safe to repeat.

## Service Ports

| Service | Port |
|---|---|
| Kafka (External) | 9092 |
| Kafka (Internal Docker Network) | 29092 |
| MongoDB | 27017 |

## Team Project

*TwitchChatPulse is developed as a collaborative Big Data project.*