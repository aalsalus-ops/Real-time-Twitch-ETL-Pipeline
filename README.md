# Real-time Twitch ETL Pipeline

An end-to-end big data pipeline that ingests live Twitch data through Kafka, processes it
with Spark on Google Cloud Dataproc, and lands it in BigQuery for machine learning and BI.

The project runs **two parallel paths** over the same schema — a streaming path for live
data and a batch path for historical CSVs — so both converge on the same BigQuery tables.

## Architecture

```mermaid
flowchart LR
    subgraph S["Streaming"]
        API[Twitch Helix API] --> CR[Cloud Run<br/>producer]
        CR --> K[Kafka<br/>Confluent Cloud]
        K --> SS[Spark Structured<br/>Streaming]
    end

    subgraph H["Historical"]
        CSV[Raw CSVs] --> GCS[Cloud Storage]
        GCS --> DP[Dataproc Serverless<br/>batch job]
    end

    SS --> BQ[(BigQuery<br/>TwitchAnalytics)]
    DP --> BQ
    BQ --> V[Vertex AI<br/>ML]
    BQ --> L[Looker<br/>BI dashboard]
```

In the streaming path Spark runs on a Dataproc cluster; the historical path uses Dataproc
Serverless. Delta Lake tables are also written to GCS as an intermediate layer.

## Pipeline stages

**1. Ingest** — [jobs/producer.py](jobs/producer.py) authenticates against the Twitch Helix
API with client credentials and publishes five topics to Confluent Cloud: `stream`, `user`,
`video`, `clip`, and `top_game`. Streams are fetched first, then the user and game IDs they
reference drive the follow-up calls.

**2. Process** — Spark reads each topic, parses the JSON against a declared schema
([jobs/schemas.py](jobs/schemas.py)), and applies the per-entity cleaning in
[Preprocessing/](Preprocessing/): type casting, whitespace trimming, title normalization,
language-code expansion, deduplication, and null filtering. Stream tags are exploded into a
separate `stream_tags` table.

**3. Load** — [jobs/writes.py](jobs/writes.py) provides four sinks:

| Function | Target | Mode |
|---|---|---|
| `write_to_bq_stream` | BigQuery | append, 15s trigger |
| `write_to_gcs_stream` | GCS Delta | append, 5s trigger |
| `write_to_bq_batch` | BigQuery | overwrite |
| `write_to_gcs_batch` | GCS Parquet | overwrite |

Six tables are produced either way: `streams`, `stream_tags`, `users`, `videos`, `clips`,
`top_games`.

## Repository layout

```
jobs/
  producer.py           Twitch API -> Kafka
  spark_stream_bq.py    Kafka -> BigQuery  (streaming)
  spark_stream_gcs.py   Kafka -> GCS Delta (streaming)
  spark_job_static.py   GCS CSV -> GCS + BigQuery (batch)
  schemas.py            Spark schemas for the five topics
  writes.py             Sink functions
  Dockerfile            Dataproc Serverless runtime image
Preprocessing/          Per-entity cleaning (streams, users, videos, clips, top_games)
notebooks/
  Twitch_EDA.ipynb      Exploratory analysis
  ML_Notebook_MLSpark.ipynb   Spark MLlib modeling
```

## Setup

Requires Python 3.10+, Java 11+ (for Spark), and a GCP project with BigQuery, GCS,
Dataproc, and Secret Manager enabled.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create a `.env` in the project root for the **producer** (it is gitignored — never commit it):

```
TWITCH_CLIENT_ID=
TWITCH_CLIENT_SECRET=
CONFLUENT_BOOTSTRAP_SERVERS=
CONFLUENT_API_KEY=
CONFLUENT_API_SECRET=
```

The **Spark jobs** do not read `.env`. They pull `CONFLUENT_BOOTSTRAP_SERVERS`,
`CONFLUENT_API_KEY`, and `CONFLUENT_API_SECRET` from GCP Secret Manager at runtime, so those
three secrets must exist in the project before submitting a job.

## Running

Producer (locally or on Cloud Run):

```bash
python jobs/producer.py
```

Streaming job on Dataproc:

```bash
gcloud dataproc jobs submit pyspark jobs/spark_stream_bq.py \
  --cluster=<cluster> --region=<region> \
  --py-files=jobs/schemas.py,jobs/writes.py
```

Batch job over the historical CSVs:

```bash
gcloud dataproc batches submit pyspark jobs/spark_job_static.py \
  --region=<region> --deps-bucket=gs://twitch-big-data
```

## A note on the data

`historical_data/` is excluded from this repository. The raw CSVs total roughly 1.3 GB and
`clips.csv` alone is 754 MB, well past GitHub's 100 MB per-file limit. The batch job reads
them from `gs://twitch-big-data/Raw_data/` rather than from disk, and a fresh set can be
regenerated at any time by running the producer against the Twitch API.

## Configuration

Project and bucket names are currently hardcoded:

- GCP project — `twitch-data-493815`
- BigQuery dataset — `TwitchAnalytics`
- GCS bucket — `gs://twitch-big-data`

Change these in [jobs/writes.py](jobs/writes.py) and [jobs/spark_job_static.py](jobs/spark_job_static.py)
to point at your own infrastructure.
