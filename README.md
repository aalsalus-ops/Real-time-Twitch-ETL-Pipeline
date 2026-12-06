# Real-time Twitch Data Pipeline

A big data project that collects live data from Twitch (streams, users, videos, clips and top games), cleans it, and stores it in Google BigQuery so it can be used for dashboards and machine learning.

## What it does

1. **Collect:** A Python script calls the Twitch API and sends the data to Kafka (Confluent Cloud).
2. **Clean:** Apache Spark reads the data, fixes data types, removes duplicates and empty values, and tidies up text fields.
3. **Store:** The clean data is saved to BigQuery in six tables: `streams`, `stream_tags`, `users`, `videos`, `clips`, `top_games`.
4. **Use:** The data feeds a Looker dashboard and machine learning models in Vertex AI.

The project handles data in two ways:
- **Live (streaming):** new Twitch data is processed as it arrives.
- **Historical (batch):** about 1.3 GB of older CSV files are processed in one go.

Both end up in the same BigQuery tables.

## How it works

```mermaid
flowchart LR
    A[Twitch API] --> B[Kafka]
    B --> C[Spark Streaming]
    D[Historical CSVs] --> E[Spark Batch]
    C --> F[(BigQuery)]
    E --> F
    F --> G[Looker Dashboard]
    F --> H[Vertex AI ML]
```

## Tech stack

Python · Apache Kafka (Confluent Cloud) · Apache Spark · Google Cloud (Dataproc, Cloud Run, Cloud Storage, BigQuery, Vertex AI, Secret Manager) · Delta Lake · Looker

## Project structure

| Folder | What's inside |
| --- | --- |
| `jobs/` | Data collector, Spark streaming and batch jobs |
| `Preprocessing/` | Cleaning code for each data type |
| `notebooks/` | Data exploration and machine learning notebooks |

## How to run

1. Install Python 3.10+ and Java 11+.
2. Install the libraries: `pip install -r requirements.txt`
3. Create a `.env` file with your Twitch and Confluent keys (never upload this file).
4. Start the data collector: `python jobs/producer.py`
5. Submit the Spark jobs to Google Cloud Dataproc.

## My contributions

- [Write the parts YOU built, e.g. "Built the Spark cleaning step for streams and users"]
- [e.g. "Created the Looker dashboard"]

## Team

Built together with [OmarAInajmi](https://github.com/OmarAInajmi).
