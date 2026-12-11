# Kafka Consumer Script - Documentation

## Overview
Consumes Kafka messages, validates them against business rules, cleans timestamps, and returns valid events. Called by the pipeline every 10 minutes.

## Environment Variables

Create a `.env` file:

```env
BOOTSTRAP_SERVERS=kafka-broker:9092
SECURITY_PROTOCOL=SASL_SSL
SASL_MECHANISM=PLAIN
USERNAME=your_username
PASSWORD=your_password
GROUP=consumer_group
TOPIC=kiosk-interactions
```

## Dependencies

```bash
pip install -r requirements.txt
```

Required packages:
- `confluent-kafka` - Kafka client
- `python-dotenv` - Environment variables
- `regex` - Pattern matching

## How to Run Standalone

```bash
cd pipeline_week_two
python consumer.py
```

**Note**: This script is typically called by `pipeline.py`, not run directly. Running standalone will collect and validate messages for 10 minutes, then print a summary report and exit.

## Validation Rules

Messages are validated for 10 minutes then returned as valid events only if they pass:

| Field | Valid Values | Notes |
|-------|--------------|-------|
| `at` | ISO 8601 timestamp | Cleaned to YYYY-MM-DD HH:MM:SS, must be 8:45 AM - 6:15 PM |
| `val` | -1, 0, 1, 2, 3, 4 | -1 requires `type` field |
| `site` | 0, 1, 2, 3, 4, 5 | Exhibition identifier |
| `type` | 0, 1 | Only when val == -1 |

**Operating Hours**: 8:45 AM - 6:15 PM. Messages outside this window are rejected.

## Code Structure

Each field has its own validator in `consumer.py`. Validators take the `cleaned_fields` / `ignore_reasons` counters, update them directly (logging the problem and recording the reject reason, i.e. the keys listed under "Reason for ignored messages"), and return `True` if the field is valid, `False` otherwise.

| Function | Responsibility |
|----------|----------------|
| `validate_keys` | Only `at`, `val`, `site`, `type` allowed |
| `validate_timestamp` | `at` present, cleaned, within operating hours |
| `validate_value` | `val` present, integer, in range -1 to 4 |
| `validate_site` | `site` present and a known exhibition |
| `validate_type` | `type` required and checked only when `val == -1`, otherwise dropped |
| `validate_event` | Runs the validators in the order above, stopping at the first failure |
| `build_event` | Builds the cleaned event from a validated message |
| `print_summary_report` | Prints the report shown on keyboard interrupt |

`get_data` polls Kafka, parses JSON, calls `validate_event`, skips rejected messages, and appends `build_event(data)` for valid ones.

## Output

**Console**: Valid messages printed as JSON (one per line)

**File (`app.log`)**: INFO level logs of all processing

**Summary Report** (on Ctrl+C):
```
Total messages received: 1250
Messages processed successfully: 1180
Messages ignored: 70

Fields cleaned:
  - at: 42

Reason for ignored messages:
  - invalid_time: 15
  - val_out_of_range: 12
  - invalid_site: 10
  - missing_type_for_val_minus1: 8
  - invalid_json: 7
```

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Kafka connection fails | Verify `.env` variables and broker is running |
| No messages received | Confirm topic exists and messages are being published |
| High rejection rate | Check message format and ensure timestamps are within operating hours (8:45 AM - 6:15 PM) |
| JSON errors | Verify messages are valid UTF-8 encoded JSON with required fields |

## Security

- Never commit `.env` file to version control
- Keep credentials secure
- Rotate credentials regularly
