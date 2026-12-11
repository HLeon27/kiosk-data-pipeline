"""Tests for consumer.py."""

import json
from collections import defaultdict
from unittest.mock import MagicMock, patch

import pytest

import consumer


@pytest.mark.parametrize("raw, expected", [
    ("2025-01-01T09:30:15.123456+00:00", "2025-01-01 09:30:15"),
    ("2025-01-01T09:30:15", "2025-01-01 09:30:15"),
    ("2025-01-01 09:30:15", "2025-01-01 09:30:15"),
])
def test_clean_time(raw, expected):
    assert consumer.clean_time(raw) == expected


@pytest.mark.parametrize("ts, expected", [
    ("2025-01-01 08:45:00", True),
    ("2025-01-01 18:15:00", True),
    ("2025-01-01 12:00:00", True),
    ("2025-01-01 08:44:00", False),
    ("2025-01-01 18:16:00", False),
    ("not a time", False),
])
def test_is_valid_time(ts, expected):
    assert consumer.is_valid_time(ts) is expected


@pytest.mark.parametrize("val, expected", [
    (-1, True), (0, True), (4, True), (-2, False), (5, False), (None, False),
])
def test_is_valid_val(val, expected):
    assert consumer.is_valid_val(val) is expected


@pytest.mark.parametrize("site, expected", [
    (0, True), ("5", True), (6, False), ("abc", False), (None, False),
])
def test_is_valid_site(site, expected):
    assert consumer.is_valid_site(site) is expected


@pytest.mark.parametrize("type_int, expected", [(0, True), (1, True), (2, False)])
def test_is_valid_type(type_int, expected):
    assert consumer.is_valid_type(type_int) is expected


@pytest.mark.parametrize("keys, expected", [
    (["at", "val", "site", "type"], True),
    (["at", "val"], True),
    (["at", "bad"], False),
])
def test_is_valid_keys(keys, expected):
    assert consumer.is_valid_keys(keys) is expected


def test_get_consumer_subscribes(monkeypatch):
    for key in ["BOOTSTRAP_SERVERS", "SECURITY_PROTOCOL", "SASL_MECHANISM",
                "USERNAME", "PASSWORD", "GROUP", "TOPIC"]:
        monkeypatch.setenv(key, "x")
    with patch("consumer.Consumer") as mock_cls:
        result = consumer.get_consumer()
    assert result is mock_cls.return_value
    mock_cls.return_value.subscribe.assert_called_once_with(["x"])


def test_get_consumer_missing_env_returns_none(monkeypatch):
    monkeypatch.delenv("BOOTSTRAP_SERVERS", raising=False)
    assert consumer.get_consumer() is None


def _run_get_data(messages, logger):
    """Feed messages through get_data, then stop the loop via a fake clock."""
    kafka = MagicMock()
    kafka.poll.side_effect = messages + [None]
    with patch("consumer.datetime") as mock_dt:
        from datetime import datetime as real_dt, timedelta
        start = real_dt(2025, 1, 1, 12, 0, 0)
        ticks = [start] + [start] * len(messages) + [start + timedelta(days=1)]
        mock_dt.now.side_effect = ticks + [ticks[-1]] * 5
        mock_dt.strptime = real_dt.strptime
        return consumer.get_data(kafka, logger)


@pytest.mark.parametrize("payload, expected", [
    ({"at": "2025-01-01T10:00:00.5+00:00", "val": 2, "site": "1"},
     [{"at": "2025-01-01 10:00:00", "val": 2, "site": 1}]),
    ({"at": "2025-01-01T10:00:00", "val": -1, "site": 3, "type": 1},
     [{"at": "2025-01-01 10:00:00", "val": -1, "site": 3, "type": 1}]),
    ({"at": "2025-01-01T10:00:00", "val": 3, "site": 3, "type": 1},
     [{"at": "2025-01-01 10:00:00", "val": 3, "site": 3}]),
])
def test_get_data_valid(payload, expected, logger, message_factory):
    msg = message_factory(json.dumps(payload).encode())
    assert _run_get_data([msg], logger) == expected


@pytest.mark.parametrize("payload", [
    {"at": "2025-01-01T03:00:00", "val": 2, "site": 1},
    {"at": "2025-01-01T10:00:00", "val": 9, "site": 1},
    {"at": "2025-01-01T10:00:00", "val": "x", "site": 1},
    {"at": "2025-01-01T10:00:00", "val": 2, "site": 9},
    {"at": "2025-01-01T10:00:00", "val": 2},
    {"at": "2025-01-01T10:00:00", "val": -1, "site": 1},
    {"at": "2025-01-01T10:00:00", "val": -1, "site": 1, "type": 5},
    {"at": "2025-01-01T10:00:00", "val": 2, "site": 1, "extra": 1},
    {"val": 2, "site": 1},
])
def test_get_data_invalid_ignored(payload, logger, message_factory):
    msg = message_factory(json.dumps(payload).encode())
    assert _run_get_data([msg], logger) == []


def test_get_data_bad_json_and_kafka_error(logger, message_factory):
    messages = [message_factory(b"{not json"),
                message_factory(error="boom")]
    assert _run_get_data(messages, logger) == []
    logger.warning.assert_called()
    logger.error.assert_called()


def test_get_data_keyboard_interrupt_reraised(logger):
    kafka = MagicMock()
    kafka.poll.side_effect = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        consumer.get_data(kafka, logger)


@pytest.mark.parametrize("payload, reason", [
    ({"at": "2025-01-01T10:00:00", "val": 2, "site": 1, "extra": 1}, "invalid_keys"),
    ({"val": 2, "site": 1}, "missing_at"),
    ({"at": "2025-01-01T03:00:00", "val": 2, "site": 1}, "invalid_time"),
    ({"at": "2025-01-01T10:00:00", "site": 1}, "missing_val"),
    ({"at": "2025-01-01T10:00:00", "val": "x", "site": 1}, "invalid_val_type"),
    ({"at": "2025-01-01T10:00:00", "val": 9, "site": 1}, "val_out_of_range"),
    ({"at": "2025-01-01T10:00:00", "val": 2}, "missing_site"),
    ({"at": "2025-01-01T10:00:00", "val": 2, "site": 9}, "invalid_site"),
    ({"at": "2025-01-01T10:00:00", "val": -1, "site": 1}, "missing_type_for_val_minus1"),
    ({"at": "2025-01-01T10:00:00", "val": -1, "site": 1, "type": "x"}, "invalid_type_type"),
    ({"at": "2025-01-01T10:00:00", "val": -1, "site": 1, "type": 5}, "invalid_type_value"),
])
def test_validate_event_reject_reasons(payload, reason, logger):
    reasons = defaultdict(int)
    assert consumer.validate_event(payload, logger, defaultdict(int), reasons) is False
    assert dict(reasons) == {reason: 1}


def test_validate_event_counts_cleaned_fields_even_if_later_rejected(logger):
    cleaned, reasons = defaultdict(int), defaultdict(int)
    payload = {"at": "2025-01-01T10:00:00.5Z", "val": 9, "site": 1}
    assert consumer.validate_event(payload, logger, cleaned, reasons) is False
    assert reasons["val_out_of_range"] == 1
    assert cleaned["at"] == 1


def test_validate_type_drops_type_when_val_not_minus_one(logger):
    cleaned, reasons = defaultdict(int), defaultdict(int)
    assert consumer.validate_type({"val": 2, "type": 1}, logger, cleaned, reasons) is True
    assert cleaned["type_removed"] == 1
    assert not reasons
