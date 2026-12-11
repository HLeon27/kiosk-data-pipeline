"""Shared fixtures for the pipeline tests."""

import logging
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
from psycopg2.extensions import connection

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# pipeline.py attaches a FileHandler("app.log") on import; stop it touching real logs.
_real_file_handler = logging.FileHandler
logging.FileHandler = lambda *args, **kwargs: logging.NullHandler()
import pipeline  # noqa: E402,F401
logging.FileHandler = _real_file_handler


@pytest.fixture
def logger():
    return MagicMock(spec=logging.Logger)


@pytest.fixture
def mock_conn():
    """A fake psycopg2 connection that never touches a real database."""
    conn = MagicMock(spec=connection)
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    conn.__enter__.return_value = conn
    conn.test_cursor = cursor
    return conn


@pytest.fixture
def interactions_df():
    return pd.DataFrame([
        {"at": "2025-01-01 09:00:00", "val": 2, "site": 1, "exhibition_id": 10},
        {"at": "2025-01-01 10:00:00", "val": -1, "site": 2, "type": 0, "exhibition_id": 20},
        {"at": "2025-01-01 11:00:00", "val": 4, "site": 1, "exhibition_id": 10},
    ])


@pytest.fixture
def rating_ids():
    return {0: 100, 1: 101, 2: 102, 3: 103, 4: 104}


@pytest.fixture
def request_ids():
    return {0: 200, 1: 201}


def make_message(value=None, error=None):
    msg = MagicMock()
    msg.error.return_value = error
    msg.value.return_value = value
    return msg


@pytest.fixture
def message_factory():
    return make_message
