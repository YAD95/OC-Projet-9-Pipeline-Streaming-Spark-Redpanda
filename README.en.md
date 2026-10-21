🇬🇧 English | readme en français 👉 [🇫🇷 Français](README.md)

# Real-Time Customer Ticket Pipeline — Redpanda & PySpark

POC built for InduTech as part of a real-time customer ticket management project. The idea: simulate a continuous stream of customer requests (support, billing, complaints...), route it through Redpanda, then process it with PySpark to generate usable statistics, all packaged in Docker containers so it runs anywhere without manual setup.

## Context

InduTech receives customer tickets continuously and wants a system able to:
- ingest these tickets in real time as soon as they're created,
- automatically enrich them (assigning a support team based on the request type),
- generate metrics from them (ticket count by type),
- and save all of this into usable files for later analysis.

This repo contains a working POC that meets this need, fully containerized.

## Architecture

```mermaid
flowchart LR
    subgraph Docker["🐳 Docker Compose"]
        direction LR
        INIT[redpanda-topic-init]
        RP[(Redpanda<br/>topic: client_tickets)]
        PROD[Producer<br/>producer.py]
        CONS[PySpark Consumer<br/>consumer_spark.py]
        CONSOLE[Redpanda Console<br/>localhost:8080]

        INIT -. creates the topic .-> RP
        PROD -->|JSON tickets| RP
        RP -->|streaming read| CONS
        RP -. monitoring .-> CONSOLE
    end

    CONS --> PARQUET[["export_tickets_parquet/"]]
    CONS --> JSON[["export_insights_json/"]]
    CONS --> LIVE[["live console output"]]
```

The producer generates a ticket every few seconds and sends it to Redpanda. The PySpark consumer reads this stream continuously, adds a "support team" column based on the request type, calculates the number of tickets per category, and exports everything to Parquet and JSON. Redpanda Console lets you inspect the topic live from a browser.

## Tech Stack

- **Redpanda** — Kafka-compatible streaming platform, lighter than a classic Kafka cluster
- **PySpark 3.5.1** (Structured Streaming) — real-time stream processing
- **Python 3** — ticket generation (`kafka-python`)
- **Docker & Docker Compose** — orchestrating the whole setup
- **Redpanda Console** — web monitoring interface

## Project Structure

```
.
├── producer.py                  # generates and sends tickets to Redpanda
├── consumer_spark.py            # reads, transforms, and exports tickets
├── Dockerfile.redpanda          # Redpanda server image
├── Dockerfile.producer          # ticket generator image
├── Dockerfile.consumer          # PySpark processing image
├── docker-compose.yml           # orchestration of the 5 containers
├── requirements-producer.txt
├── requirements-consumer.txt
├── .dockerignore
└── README.md
```


## Setup and Launch

Prerequisite: Docker Desktop installed and running.

```bash
git clone <this-repo-url>
cd <folder-name>
docker compose up --build
```

This command builds the images and starts the 5 containers in the right order: Redpanda starts first, the `client_tickets` topic is created automatically, then the producer and consumer start up.

To stop cleanly:

```bash
docker compose down
```

Once running:
- Producer and consumer logs appear directly in the terminal.
- The Redpanda Console interface is available at [http://localhost:8080](http://localhost:8080), with a live view of the topic and the messages flowing through it.
- Processing results appear in two folders automatically created at the project root: `export_tickets_parquet/` and `export_insights_json/`.

## Video Demo

[Watch the pipeline demo](https://youtu.be/Lvz9GBYO-IA)

## Generated Results

- `export_tickets_parquet/` — each processed ticket, enriched with its assigned support team, in Parquet format
- `export_insights_json/` — the number of tickets per request type, exported to JSON with every new processed batch
- `checkpoints/` — technical folders used by Spark to resume processing where it left off in case of a restart

## Robustness Considerations

- **Memory**: the Spark session is configured with dedicated memory allocation for the driver and executor rather than leaving the default values.
- **Resilience**: errors (e.g. a connection drop to Redpanda) are caught to avoid a hard crash of the pipeline, and each stream has its own checkpoint to resume from.
- **Portability**: the Redpanda address is never hardcoded — it's read from an environment variable, so the same code works both locally and in a container.

## --- 👤 Author ---
YILMAZ - AD
Project completed as part of the **Data Engineer** training program — OpenClassrooms
