"""Tests for pipeline.py."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

import pipeline


def test_get_db_connection_success():
    with patch("pipeline.psycopg2.connect") as mock_connect:
        assert pipeline.get_db_connection() is mock_connect.return_value


def test_get_db_connection_failure():
    with patch("pipeline.psycopg2.connect", side_effect=Exception("down")):
        with pytest.raises(ConnectionError):
            pipeline.get_db_connection()


def test_get_exhibition_ids(mock_conn):
    mock_conn.test_cursor.fetchall.return_value = [
        {"public_id": "EXH_00", "exhibition_id": 1},
        {"public_id": "EXH_03", "exhibition_id": 4},
    ]
    assert pipeline.get_exhibition_ids(mock_conn) == {0: 1, 3: 4}


def test_get_exhibition_ids_failure(mock_conn):
    mock_conn.test_cursor.execute.side_effect = Exception("bad")
    with pytest.raises(RuntimeError):
        pipeline.get_exhibition_ids(mock_conn)


@pytest.mark.parametrize("table", ["request", "rating"])
def test_get_ids(mock_conn, table):
    mock_conn.test_cursor.fetchall.return_value = [
        {f"{table}_value": 1, f"{table}_id": 7}]
    assert pipeline.get_ids(mock_conn, table) == {1: 7}


def test_get_ids_invalid_table(mock_conn):
    with pytest.raises(ValueError):
        pipeline.get_ids(mock_conn, "users; DROP TABLE x")


def test_add_exhibition_ids_to_csv():
    df = pd.DataFrame({"site": [1, 2, 9]})
    result = pipeline.add_exhibition_ids_to_csv(df, {1: 10, 2: 20})
    assert result["exhibition_id"].iloc[:2].tolist() == [10, 20]
    assert pd.isna(result["exhibition_id"].iloc[2])


def test_transform_rating(interactions_df, rating_ids):
    result = pipeline.transform_interaction(interactions_df, rating_ids, "rating")
    assert list(result.columns) == ["event_at", "exhibition_id", "rating_id"] or \
        set(result.columns) == {"event_at", "exhibition_id", "rating_id"}
    assert result["rating_id"].tolist() == [102, 104]


def test_transform_request(interactions_df, request_ids):
    result = pipeline.transform_interaction(interactions_df, request_ids, "request")
    assert set(result.columns) == {"event_at", "exhibition_id", "request_id"}
    assert result["request_id"].tolist() == [200]
    assert result["event_at"].iloc[0] == "2025-01-01 10:00:00"


@pytest.mark.parametrize("df, id_map, table", [
    ("not df", {}, "rating"),
    (pd.DataFrame(), [], "rating"),
    (pd.DataFrame(), {}, 5),
    (pd.DataFrame(), {}, "bad"),
])
def test_transform_invalid_inputs(df, id_map, table):
    with pytest.raises(ValueError):
        pipeline.transform_interaction(df, id_map, table)


def test_transform_missing_columns_raises():
    with pytest.raises(RuntimeError):
        pipeline.transform_interaction(pd.DataFrame({"a": [1]}), {}, "rating")


@pytest.mark.parametrize("table", ["request", "rating"])
def test_insert_interaction(mock_conn, table):
    df = pd.DataFrame([{"event_at": "2025-01-01 10:00:00",
                        "exhibition_id": 1, f"{table}_id": 2}])
    pipeline.insert_interaction(mock_conn, df, table)
    mock_conn.test_cursor.executemany.assert_called_once()
    query, rows = mock_conn.test_cursor.executemany.call_args[0]
    assert f"{table}_interaction" in query
    assert rows == df.to_dict(orient="records")


@pytest.mark.parametrize("conn, df, table", [
    ("conn", pd.DataFrame(), "rating"),
    (None, "df", "rating"),
    (None, pd.DataFrame(), 1),
    (None, pd.DataFrame(), "bad"),
])
def test_insert_invalid_inputs(mock_conn, conn, df, table):
    conn = mock_conn if conn is None else conn
    with pytest.raises(ValueError):
        pipeline.insert_interaction(conn, df, table)


def test_insert_failure(mock_conn):
    mock_conn.test_cursor.executemany.side_effect = Exception("bad")
    df = pd.DataFrame([{"event_at": "x", "exhibition_id": 1, "rating_id": 1}])
    with pytest.raises(RuntimeError):
        pipeline.insert_interaction(mock_conn, df, "rating")


def test_pipeline_runs_once_then_stops(mock_conn):
    events = [{"at": "2025-01-01 10:00:00", "val": 2, "site": 1}]
    with patch("pipeline.get_db_connection", return_value=mock_conn), \
            patch("pipeline.get_consumer"), \
            patch("pipeline.get_exhibition_ids", return_value={1: 10}), \
            patch("pipeline.get_ids", return_value={2: 5, 0: 1}), \
            patch("pipeline.get_data", side_effect=[events, KeyboardInterrupt]), \
            patch("pipeline.insert_interaction") as mock_insert:
        pipeline.pipeline()
    assert mock_insert.call_count == 2
