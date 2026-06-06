# Real-Time ML Pipeline with Apache Flink and Kafka

This project implements a real-time feature engineering pipeline using Apache Flink, Kafka, and FastAPI. It processes user events and content metadata to generate real-time features.

## Prerequisites

- Docker
- Docker Compose

## Setup and Configuration

1. **Environment Variables**:
   Create a `.env` file in the root directory based on the provided `.env.example` file.
   ```bash
   cp .env.example .env
   ```
   The `.env` file should contain the necessary configurations such as `KAFKA_BOOTSTRAP_SERVERS`.

2. **Secrets**:
   Do not commit the `.env` file to the repository. It is already included in the `.gitignore`.

## Execution

To build and start all services, run the following command in the root directory:

```bash
docker-compose up --build -d
```

This command will orchestrate the following services:
- **Zookeeper**: Manages Kafka brokers.
- **Kafka**: Message broker for real-time data streaming.
- **Kafka-init**: Initializes the necessary Kafka topics (`user-events`, `content-metadata`, `feature-store`).
- **Jobmanager & Taskmanager**: Apache Flink cluster components for stream processing.
- **Flink-submitter**: Submits the PyFlink job (`feature_pipeline.py`) to the Flink cluster.
- **Producer**: Generates and sends mock user events and content metadata to Kafka.
- **Dashboard**: A FastAPI application that consumes the generated features from Kafka and provides a real-time dashboard accessible at `http://localhost:8000`.

## Verification

- **Dashboard**: Once all services are running, you can access the dashboard at `http://localhost:8000` to view the real-time features.
- **Flink UI**: You can monitor the PyFlink job execution through the Flink web interface at `http://localhost:8081`.

## Stopping the Pipeline

To stop the pipeline and remove the containers, run:

```bash
docker-compose down
```

## Project Structure

- `docker-compose.yml`: Orchestrates all services.
- `producer/`: Contains the source code and Dockerfile for the data producer.
- `flink_job/`: Contains the PyFlink feature pipeline source code.
- `flink_base/`: Contains the Dockerfile for building the Flink base image.
- `dashboard/`: Contains the source code and Dockerfile for the FastAPI dashboard application.
- `ANALYSIS.md`: Contains the architectural analysis and stream processing concepts report.
- `submission.json`: Configuration file for automated evaluation.
