# Live Kiosk Pipeline

A pipeline for the Liverpool Natural History Museum (LMNH) kiosks. It:

1. **Extracts** live kiosk interaction events (visitor ratings and assistance/emergency requests) from a Kafka topic.
2. **Validates and transforms** them: it checks timestamps, values and sites, cleans the data and maps it to exhibitions.
3. **Loads** the result into a PostgreSQL database hosted on AWS RDS.

Tableau dashboards then read from that database.

## Repository structure

| Folder | Purpose | Docs |
|--------|---------|------|
| [pipeline/](./pipeline) | Kafka consumer, validation/transform/load script, DB schema, reset script and tests | [PIPELINE_README.md](./pipeline/documentation/PIPELINE_README.md), [CONSUMER_README.md](./pipeline/documentation/CONSUMER_README.md) |
| [deploy/](./deploy) | Terraform that provisions the AWS EC2 instance and RDS database | [deploy/README.md](./deploy/README.md) |
| [dashboard/](./dashboard) | Tableau dashboards for security and exhibitions stakeholders | [dashboard/README.md](./dashboard/README.md) |

## Prerequisites

- Python 3.10+
- Access to the Kafka cluster (bootstrap server and credentials)
- A PostgreSQL database. Use the RDS instance created by [deploy/](./deploy), which also needs Terraform and the AWS CLI.
- `psql` (only needed for loading the schema or resetting the database)
- Tableau Desktop (only needed for the dashboards)

### Python dependencies

Listed in [requirements.txt](./requirements.txt): `confluent-kafka`, `pandas`, `psycopg2-binary`, `python-dotenv`, `regex`, plus `pytest`, `pytest-mock` and `pylint` for testing and linting.

## Setup

```bash
# 1. Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. (If you don't already have a database) provision AWS infrastructure
#    See deploy/README.md

# 4. Create the database tables
psql -h <DB_HOST> -U <DB_USER> -d <DB_NAME> -f pipeline/schema.sql
```

Create a `.env` file in the repo root with the following values. **Never commit it.**

```env
# PostgreSQL (RDS)
DB_HOST=your-rds-endpoint
DB_NAME=postgres
DB_USER=your_username
DB_PASSWORD=your_password

# Kafka
BOOTSTRAP_SERVERS=kafka-broker:9092
SECURITY_PROTOCOL=SASL_SSL
SASL_MECHANISM=PLAIN
USERNAME=kafka_user
PASSWORD=kafka_password
GROUP=pipeline-consumer
TOPIC=kiosk-interactions
```

## Running

```bash
cd pipeline
python pipeline.py
```

The pipeline runs continuously, processing events in 10-minute batches. Press `Ctrl+C` to stop. Logs go to `app.log`.

To reset the database, run `./pipeline/scripts/reset_db.sh`. This re-applies the schema.

## Testing

```bash
pytest pipeline/testing
```