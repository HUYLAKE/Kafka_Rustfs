# Real-Time E-commerce Data Pipeline | Kafka + RustFS

An end-to-end real-time data ingestion pipeline that streams simulated e-commerce events through Apache Kafka and persists them into RustFS, an S3-compatible object storage system, using Kafka Connect Sink.

This project demonstrates core Data Engineering concepts, including event streaming, distributed messaging, data ingestion, object storage integration, and containerized infrastructure.

## Project Overview

The goal of this project is to build a scalable and decoupled data ingestion architecture that continuously captures e-commerce events and stores them in a data lake for downstream processing.

Instead of directly writing data from an application into object storage, Apache Kafka acts as an intermediate event streaming platform, while Kafka Connect handles the delivery of messages to RustFS.

This architecture separates data production from data storage, making the ingestion workflow more modular and easier to extend.

## Architecture

```text
              E-commerce Data Generator
                         |
                         v
                  Kafka Producer
                         |
                         v
                  Apache Kafka
                   (KRaft Mode)
                         |
                         v
                   Kafka Topic
                 ecommerce-orders
                         |
                         v
                   Kafka Connect
                         |
                         v
                  S3 Sink Connector
                         |
                         v
                      RustFS
                (S3-Compatible Storage)
                         |
                         v
                  Object Storage
                 kafka-lake bucket
                         |
                         v
                 Partitioned JSON
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Generate simulated e-commerce events |
| Apache Kafka | Distributed event streaming platform |
| Kafka Producer | Publish events to Kafka topics |
| Kafka Connect | Integrate Kafka with external storage |
| S3 Sink Connector | Deliver Kafka messages to object storage |
| RustFS | S3-compatible object storage |
| Docker Compose | Container orchestration |
| uv | Python dependency and environment management |

## Key Features

### 1. Real-Time Event Generation

- Developed a Python-based producer to generate simulated e-commerce order events.
- Publish JSON-formatted messages to the `ecommerce-orders` Kafka topic.
- Simulate continuous data ingestion through Kafka's producer-client architecture.

### 2. Event Streaming with Apache Kafka

- Deploy Kafka in KRaft mode, eliminating the need for an external ZooKeeper service.
- Use Kafka topics as the messaging layer between data producers and downstream consumers.
- Decouple event generation from data storage.

### 3. Kafka Connect Integration

- Configure Kafka Connect to integrate Kafka with external object storage.
- Implement an S3 Sink Connector to transfer Kafka topic data into RustFS.
- Automate data delivery without requiring custom storage-writing logic inside the producer.

### 4. S3-Compatible Object Storage with RustFS

- Deploy RustFS as the object storage layer.
- Configure S3-compatible access for Kafka Connect.
- Persist incoming e-commerce events as JSON objects in a dedicated storage bucket.

### 5. Time-Based Data Partitioning

Organize ingested data using date-based partitioning:

```text
kafka-lake/
└── topics/
    └── ecommerce-orders/
        └── year=2026/
            └── month=11/
                └── day=20/
                    └── ...
```

This partitioning strategy provides a foundation for efficient data discovery, incremental processing, and downstream analytical workloads.

## Sample Event Schema

The producer generates e-commerce order events with the following fields:

| Field | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Customer identifier |
| product_id | Product identifier |
| product_name | Product name |
| quantity | Number of purchased items |
| total_amount | Total order amount |
| timestamp_ms | Event timestamp in milliseconds |

Example JSON event:

```json
{
  "order_id": "ORD-10001",
  "customer_id": "CUS-001",
  "product_id": "PROD-101",
  "product_name": "Wireless Headphones",
  "quantity": 2,
  "total_amount": 150.00,
  "timestamp_ms": 1795132800000
}
```

## Project Structure

```text
Kafka_Rustfs/
│
├── docker-compose.yml
├── Dockerfile
├── producer.py
├── rustfs-s3-sink.json
├── pyproject.toml
├── uv.lock
├── .python-version
├── .gitignore
└── README.md
```

## Data Flow

1. **Event Generation:** Python generates simulated e-commerce order events in JSON format.
2. **Event Publishing:** Kafka Producer publishes events to the `ecommerce-orders` topic.
3. **Message Streaming:** Apache Kafka stores and distributes incoming events.
4. **Data Integration:** Kafka Connect consumes messages from the topic through the configured S3 Sink Connector.
5. **Data Ingestion:** The connector writes event data into RustFS using its S3-compatible API.
6. **Data Lake Storage:** RustFS stores ingested objects using date-based partitioning.

## Getting Started

### Prerequisites

- Docker Desktop
- Docker Compose
- Python
- uv package manager
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/HUYLAKE/Kafka_Rustfs.git

cd Kafka_Rustfs
```

### 2. Configure Environment Variables

Configure the required Kafka and RustFS credentials in your environment.

Use placeholder credentials in `.env.example` and keep actual credentials in `.env`.

Never commit real access keys or passwords to GitHub.

### 3. Start Infrastructure

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

### 4. Install Python Dependencies

```bash
uv sync
```

### 5. Start the Kafka Producer

```bash
uv run python producer.py
```

The producer generates and publishes e-commerce events to the configured Kafka topic.

### 6. Configure Kafka Connect Sink

Register the S3 Sink Connector using the connector configuration:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @rustfs-s3-sink.json
```

Check connector status:

```bash
curl http://localhost:8083/connectors/rustfs-s3-sink/status
```

### 7. Verify Data in RustFS

Access the RustFS console using the port configured in Docker Compose.

Inspect the `kafka-lake` bucket and verify that Kafka topic data has been persisted into date-partitioned objects.

## Engineering Concepts Demonstrated

- Real-time event-driven data ingestion.
- Distributed messaging with Apache Kafka.
- Kafka Producer and Topic management.
- Kafka Connect and Sink Connector integration.
- S3-compatible object storage.
- Data lake ingestion and time-based partitioning.
- Docker-based infrastructure deployment.
- Decoupled and modular data pipeline architecture.

## Future Improvements

- Integrate Apache Spark Structured Streaming to process ingested Kafka data.
- Implement Bronze, Silver, and Gold data layers.
- Convert raw JSON data into Parquet for analytical workloads.
- Introduce Apache Iceberg for open table format and ACID transactions.
- Add data quality validation and schema management.
- Implement monitoring and alerting for Kafka and Kafka Connect.
- Orchestrate downstream data processing using Apache Airflow.

## Author

**HUYLAKE**

Aspiring Data Engineer focused on building reliable data pipelines, real-time streaming systems, and modern Lakehouse architectures.

- GitHub: https://github.com/HUYLAKE
