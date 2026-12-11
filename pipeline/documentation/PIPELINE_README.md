# Pipeline Week Two - Documentation

## Overview
Real-time pipeline that consumes Kafka messages, validates/transforms kiosk interaction data, and loads it into PostgreSQL. Processes events in 10-minute batches.

## Environment Variables

Create a `.env` file in the pipeline directory:

```env
# PostgreSQL
DB_HOST=localhost
DB_NAME=museum_data
DB_USER=postgres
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

## Dependencies

```bash
pip install -r requirements.txt
```

Required packages:
- `pandas` - Data manipulation
- `psycopg2-binary` - PostgreSQL adapter
- `confluent-kafka` - Kafka client
- `python-dotenv` - Environment variables

## How to Run

```bash
# Navigate to pipeline directory
cd pipeline_week_two

# Install dependencies (first time only)
pip install -r requirements.txt

# Run the pipeline
python pipeline.py
```

The pipeline will run continuously, collecting and processing events every 10 minutes. Press `Ctrl+C` to stop.

## What It Does

1. **Consumer**: Collects and validates Kafka messages for 10 minutes
   - Validates timestamps (8:45 AM - 6:15 PM operating hours)
   - Checks value ranges: `val` -1 to 4, `site` 0-5, `type` 0-1
   - Cleans timestamps to `YYYY-MM-DD HH:MM:SS` format
   - Rejects invalid messages

2. **Transform**: 
   - Maps site codes to exhibition IDs
   - Splits data into rating interactions (val 0-4) and request interactions (val -1)
   - Removes unnecessary columns

3. **Load**: Inserts transformed data into PostgreSQL tables with duplicate prevention

## Kafka Message Format

**Rating** (val 0-4):
```json
{"at": "2024-12-08T14:30:45", "val": 3, "site": 1}
```

**Request** (val -1):
```json
{"at": "2024-12-08T14:30:45", "val": -1, "site": 1, "type": 0}
```

## Output

- Logs to console (warnings/errors only)
- Full logs in `app.log`
- Consumer summary report on shutdown (message counts, validation stats)

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Kafka connection fails | Check `.env` variables and broker is running |
| Database connection fails | Verify `.env` DB settings and PostgreSQL is running |
| No messages processed | Ensure topic exists and messages are being published |
| High rejection rate | Check message format matches schema and timestamps are within operating hours |
| Memory growing | Restart pipeline periodically; each 10-min batch is held in memory |
