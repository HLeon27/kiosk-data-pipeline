"""Kafka consumer module for fetching and validating events."""

from os import environ
import regex as re
import json
import logging
from dotenv import load_dotenv
from confluent_kafka import Consumer
from datetime import datetime, timedelta
from collections import defaultdict


def get_consumer() -> Consumer:
    """Function returns a configured Kafka consumer instance."""
    try:
        consumer_conn = Consumer({
            "bootstrap.servers": environ["BOOTSTRAP_SERVERS"],
            'security.protocol': environ["SECURITY_PROTOCOL"],
            'sasl.mechanism': environ["SASL_MECHANISM"],
            'sasl.username': environ["USERNAME"],
            'sasl.password': environ["PASSWORD"],
            'group.id': environ["GROUP"]
        })
        consumer_conn.subscribe([environ["TOPIC"]])
        return consumer_conn
    except Exception as e:
        logging.error("Failed to create Kafka consumer: %s", e)


def clean_time(timestamp: str) -> str:
    """ Function returns a cleaned ISO 8601 timestamp to 'YYYY-MM-DD HH:MM:SS' format."""
    return re.sub(r'(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2}).*', r'\1 \2', timestamp)


def is_valid_time(timestamp: str) -> bool:
    """Function checks if the timestamp is within 8:45 am and 6:15 pm."""
    try:
        dt = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
        time_in_minutes = (dt.hour * 60) + dt.minute
        start_time = 8 * 60 + 45
        end_time = 18 * 60 + 15
        return start_time <= time_in_minutes <= end_time
    except ValueError:
        return False


def is_valid_val(val: int) -> bool:
    """Function checks if the value is in the range -1 to 4"""
    try:
        return -1 <= val <= 4
    except TypeError:
        return False


def is_valid_site(site: str) -> bool:
    """Function checks if the site string is in the existing exhibition list."""
    try:
        site = int(site)
        return site in {0, 1, 2, 3, 4, 5}
    except (TypeError, ValueError):
        return False


def is_valid_type(type_int: int) -> bool:
    """Function checks if the type integer is either 1 or 0"""
    return type_int in {0, 1}


def is_valid_keys(keys: list) -> bool:
    """Function checks if the keys list contains only valid keys."""
    valid_keys = {"at", "val", "site", "type"}
    return all(key in valid_keys for key in keys)


def validate_keys(data: dict, consumer_logger: logging.Logger,
                  ignore_reasons: dict) -> bool:
    """Returns True if the message only has allowed keys.
    Otherwise records the ignore reason and returns False."""
    if not is_valid_keys(data.keys()):
        consumer_logger.warning("Invalid keys in message: %s", list(data.keys()))
        ignore_reasons["invalid_keys"] += 1
        return False
    return True


def validate_timestamp(data: dict, consumer_logger: logging.Logger,
                       cleaned_fields: dict, ignore_reasons: dict) -> bool:
    """Returns True if 'at' is present and within operating hours.
    Counts the field as cleaned if the timestamp was modified.
    Otherwise records the ignore reason and returns False."""
    if "at" not in data:
        consumer_logger.warning("Missing 'at' field in message")
        ignore_reasons["missing_at"] += 1
        return False

    cleaned_at = clean_time(data["at"])
    if not is_valid_time(cleaned_at):
        consumer_logger.debug(
            "Timestamp outside valid hours (8:45-18:15): %s", cleaned_at)
        ignore_reasons["invalid_time"] += 1
        return False

    if cleaned_at != data["at"]:
        cleaned_fields["at"] += 1
    return True


def validate_value(data: dict, consumer_logger: logging.Logger,
                   ignore_reasons: dict) -> bool:
    """Returns True if 'val' is present, an integer and in range.
    Otherwise records the ignore reason and returns False."""
    if "val" not in data:
        consumer_logger.warning("Missing 'val' field in message")
        ignore_reasons["missing_val"] += 1
        return False

    try:
        val = int(data["val"])
    except (ValueError, TypeError):
        consumer_logger.warning(
            "Invalid 'val' field (not an integer): %s", data["val"])
        ignore_reasons["invalid_val_type"] += 1
        return False

    if not is_valid_val(val):
        consumer_logger.warning("'val' out of range [-1, 4]: %s", val)
        ignore_reasons["val_out_of_range"] += 1
        return False
    return True


def validate_site(data: dict, consumer_logger: logging.Logger,
                  ignore_reasons: dict) -> bool:
    """Returns True if 'site' is present and a known exhibition.
    Otherwise records the ignore reason and returns False."""
    if "site" not in data:
        consumer_logger.warning("Missing 'site' field in message")
        ignore_reasons["missing_site"] += 1
        return False

    if not is_valid_site(data["site"]):
        consumer_logger.warning("Invalid 'site' value: %s", data["site"])
        ignore_reasons["invalid_site"] += 1
        return False
    return True


def validate_type(data: dict, consumer_logger: logging.Logger,
                  cleaned_fields: dict, ignore_reasons: dict) -> bool:
    """Returns True if 'type' is valid. Expects 'val' to be already validated.
    'type' is required (and checked) only when val is -1; otherwise it is
    dropped and counted as removed.
    Otherwise records the ignore reason and returns False."""
    if int(data["val"]) != -1:
        if "type" in data:
            consumer_logger.debug(
                "'type' field present but 'val' is not -1, ignoring 'type'")
            cleaned_fields["type_removed"] += 1
        return True

    if "type" not in data:
        consumer_logger.warning("Missing 'type' field when 'val' is -1")
        ignore_reasons["missing_type_for_val_minus1"] += 1
        return False

    try:
        type_val = int(data["type"])
    except (ValueError, TypeError):
        consumer_logger.warning(
            "Invalid 'type' field (not an integer): %s", data["type"])
        ignore_reasons["invalid_type_type"] += 1
        return False

    if not is_valid_type(type_val):
        consumer_logger.warning(
            "'type' must be 0 or 1 when 'val' is -1: %s", type_val)
        ignore_reasons["invalid_type_value"] += 1
        return False
    return True


def validate_event(data: dict, consumer_logger: logging.Logger,
                   cleaned_fields: dict, ignore_reasons: dict) -> bool:
    """Applies all field validators in order, stopping at the first failure."""
    return (validate_keys(data, consumer_logger, ignore_reasons)
            and validate_timestamp(data, consumer_logger, cleaned_fields, ignore_reasons)
            and validate_value(data, consumer_logger, ignore_reasons)
            and validate_site(data, consumer_logger, ignore_reasons)
            and validate_type(data, consumer_logger, cleaned_fields, ignore_reasons))


def build_event(data: dict) -> dict:
    """Builds the cleaned event from a message that passed validation."""
    event = {
        "at": clean_time(data["at"]),
        "val": int(data["val"]),
        "site": int(data["site"])
    }
    if event["val"] == -1:
        event["type"] = int(data["type"])
    return event


def print_summary_report(total_messages: int, ignored_messages: int,
                         cleaned_fields: dict, ignore_reasons: dict) -> None:
    """Prints a summary of processed, ignored and cleaned messages."""
    print("\n" + "="*60)
    print("KAFKA CONSUMER SUMMARY REPORT")
    print("="*60)
    print(f"Total messages received: {total_messages}")
    print(
        f"Messages processed successfully: {total_messages - ignored_messages}")
    print(f"Messages ignored: {ignored_messages}")

    if cleaned_fields:
        print("\nFields cleaned:")
        for field, count in cleaned_fields.items():
            print(f"  - {field}: {count}")

    if ignore_reasons:
        print("\nReason for ignored messages:")
        for reason, count in sorted(ignore_reasons.items(), key=lambda x: x[1], reverse=True):
            print(f"  - {reason}: {count}")
    print("="*60 + "\n")


def get_data(kafka_consumer: Consumer, consumer_logger: logging.Logger) -> list[dict]:
    """Function fetches data from the Kafka consumer and validates against business rules.
    Prints valid events as JSON to terminal.
    Returns a list of valid events."""

    valid_events = []
    total_messages = 0
    ignored_messages = 0
    cleaned_fields = defaultdict(int)
    ignore_reasons = defaultdict(int)
    start_time = datetime.now()
    end_time = start_time + timedelta(minutes=10)

    try:
        while datetime.now() < end_time:
            msg = kafka_consumer.poll(1)
            try:
                if msg is None:
                    continue

                if msg.error():
                    consumer_logger.error("Kafka error: %s", msg.error())
                    continue

                total_messages += 1
                raw_message = msg.value().decode('utf-8')

                try:
                    data = json.loads(raw_message)
                except json.JSONDecodeError:
                    consumer_logger.warning("Invalid JSON received: %s", raw_message)
                    ignored_messages += 1
                    ignore_reasons["invalid_json"] += 1
                    continue

                if not validate_event(data, consumer_logger, cleaned_fields, ignore_reasons):
                    ignored_messages += 1
                    continue

                valid_events.append(build_event(data))

            except Exception as e:
                consumer_logger.error("Failed to process Kafka message: %s", e)
                ignored_messages += 1
                ignore_reasons["exception"] += 1

    except KeyboardInterrupt:
        consumer_logger.info("Keyboard interrupt received. Generating summary report...")
        print_summary_report(total_messages, ignored_messages,
                             cleaned_fields, ignore_reasons)

        consumer_logger.info("Stream interrupted. Total messages: %d, Ignored: %d",
                    total_messages, ignored_messages)
        raise

    return valid_events


if __name__ == "__main__":
    load_dotenv()

    stream_handler = logging.StreamHandler()

    stream_handler.setLevel(logging.WARNING)

    logging.basicConfig(
        level=logging.INFO,
        handlers=[stream_handler],
        format="%(asctime)s - %(name)s - %(levelname)s : %(message)s"
    )

    logger = logging.getLogger("kafka.consumer")

    consumer = get_consumer()
    get_data(consumer, logger)
