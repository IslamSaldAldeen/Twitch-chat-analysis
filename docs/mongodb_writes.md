# Writing to MongoDB from Spark

How Spark jobs must write to the `twitch_chat_pulse` database so that re-running a job,
late data and restarts from a checkpoint never create duplicate documents.

Connector: MongoDB Spark Connector 11.x (`mongo-spark-connector_2.13`), format `mongodb`.

## Why this matters

Every collection (except `pds_benchmarks`) has a **unique index** on its key, created by
`mongodb/create_collections.py`. If a job inserts a second document with the same key, MongoDB
rejects it with `E11000 duplicate key error`:

- the write fails with a `MongoBulkWriteException` and the Spark task is retried, then the job
  (or streaming query) stops;
- writes are ordered by default, so the rows before the bad one are already saved and the rest
  are not: a partial write.

This happens quickly in streaming: with `outputMode("update")` the same window is emitted again
whenever late data changes it, and after a restart the last micro-batch is replayed.

**The default does not upsert.** The connector's defaults are `operationType=replace` and
`idFieldList=_id`. Our rows have no `_id` column, and a row without the `idFieldList` fields
is always written as a plain insert. You must set `idFieldList` to the collection's key.

## Write options

```scala
df.writeStream
  .format("mongodb")
  .option("checkpointLocation", "checkpoints/bot_risk")
  .option("spark.mongodb.connection.uri", "mongodb://localhost:27017")
  .option("spark.mongodb.database", "twitch_chat_pulse")
  .option("spark.mongodb.collection", "bot_risk")
  .option("operationType", "replace")
  .option("idFieldList", "channel,window_start")
  .option("upsertDocument", "true")
  .outputMode("update")
  .start()
```

For a batch job use the same options with `df.write.format("mongodb").mode("append").save()`.

| Option | Values | Default | Meaning |
|---|---|---|---|
| `operationType` | `insert`, `replace`, `update` | `replace` | how each row is written |
| `idFieldList` | comma-separated field names | `_id` | fields used to find the existing document |
| `upsertDocument` | `true`, `false` | `true` | insert the row if no document matches |

Option names can be written bare (`idFieldList`) or with a prefix (`spark.mongodb.write.idFieldList`);
both work in `.option(...)`. In `SparkConf` (for example `SparkSession.builder.config(...)`) the
prefix `spark.mongodb.write.` is required.

## replace or update

- **`replace`**: the whole document is replaced by the row. Use it when the job computes every
  field of the document.
- **`update`**: only the row's columns are set (`$set`); other fields in the document are kept.
  Use it when another task fills some fields of the same document.

| Collection | Key (`idFieldList`) | `operationType` | Why |
|---|---|---|---|
| `bot_risk` | `channel,window_start` | `replace` | |
| `highlights` | `channel,window_start` | `update` | Task 11 fills `matched_clip`, `clip_url` |
| `toxicity` | `channel,window_start` | `replace` | |
| `top_chatters` | `channel,stream_id,user_id` | `update` | Task 9 fills `toxic_messages` |
| `spam_clusters` | `channel,window_start,cluster_id` | `replace` | |
| `stream_reports` | `stream_id` | `replace` | |
| `clips` | `clip_id` | `replace` | |
| `baselines` | `category,size_bucket` | `replace` | |
| `pds_benchmarks` | none | `insert` | every run is a new document |

## Two type details

1. **Key fields must have the same type as in MongoDB.** Times are stored as `Date`, so
   `window_start` must be a Spark `TimestampType`, not a string. A string never matches a `Date`:
   the upsert finds nothing and silently inserts a second document.
2. **Flatten the window struct.** `window(...)` produces a struct column. Select
   `col("window.start").as("window_start")` and `col("window.end").as("window_end")` before writing.

## Fake data

`mongodb/seed_fake_data.py` fills every collection with test documents marked `source: "fake"`.
Run `mongodb/seed_fake_data.py --clear` before real jobs start writing, so fake and real
documents never share a key.

## Check your job

Run the batch job (or the same micro-batch) twice. The document count must not change:

```powershell
docker exec twitch-mongodb mongosh twitch_chat_pulse --quiet --eval "db.bot_risk.countDocuments()"
```

## Sources

- Batch write options: https://www.mongodb.com/docs/spark-connector/current/batch-mode/batch-write-config/
- Streaming write options: https://www.mongodb.com/docs/spark-connector/current/streaming-mode/streaming-write-config/
- Streaming write example: https://www.mongodb.com/docs/spark-connector/current/streaming-mode/streaming-write/
- Connector source (`MongoDataWriter`, `WriteConfig`): https://github.com/mongodb/mongo-spark
