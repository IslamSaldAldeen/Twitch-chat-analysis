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
│   └── main/
│       ├── resources/
│       │   └── log4j2.properties
│       └── scala/
│           └── com/
│               └── twitchchatpulse/
│                   ├── batch/
│                   ├── common/
│                   ├── pds/
│                   └── streaming/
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

## Service Ports

| Service | Port |
|---|---|
| Kafka (External) | 9092 |
| Kafka (Internal Docker Network) | 29092 |
| MongoDB | 27017 |

## Team Project

*TwitchChatPulse is developed as a collaborative Big Data project.*