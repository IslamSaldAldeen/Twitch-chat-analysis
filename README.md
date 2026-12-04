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
│   └── requirements.txt
├── dashboard/
├── mongodb/
│   ├── requirements.txt
│   ├── db.py
│   ├── create_collections.py
│   └── seed_fake_data.py
├── data/
│   └── sample/
├── docs/
├── src/
│   └── main/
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

Twitch credentials are required when running Twitch API or chat collection components.

Never commit real credentials or API secrets.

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

## Service Ports

| Service | Port |
|---|---|
| Kafka (External) | 9092 |
| Kafka (Internal Docker Network) | 29092 |
| MongoDB | 27017 |

## Team Project

*TwitchChatPulse is developed as a collaborative Big Data project.*