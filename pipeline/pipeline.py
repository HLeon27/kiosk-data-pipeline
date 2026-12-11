"""Pipeline for loading and transforming CSV data into a database from an S3 bucket."""

import os
import logging

import pandas as pd
import psycopg2
from psycopg2.extensions import connection
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv


from consumer import get_data, get_consumer

console = logging.StreamHandler()
console.setLevel(logging.WARNING)

logging.basicConfig(
        level=logging.INFO,
        handlers=[console],
        format="%(asctime)s - %(name)s - %(levelname)s : %(message)s"
    )

extract_log = logging.getLogger("pipeline.extract")
transform_log = logging.getLogger("pipeline.transform")
load_log = logging.getLogger("pipeline.load")



def get_db_connection() -> connection:
    """Get a database connection using environment variables."""
    try:
        conn = psycopg2.connect(
            host=os.getenv("DB_HOST"),
            database=os.getenv("DB_NAME"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            cursor_factory=RealDictCursor
        )
        extract_log.info("Successfully connected to the database")
        return conn
    except Exception as exc:
        extract_log.error("Failed to connect to the database", exc_info=True)
        raise ConnectionError("Failed to connect to the database") from exc


def get_exhibition_ids(conn: connection) -> dict:
    """Function returns a dictionary containing the public_id
    code as the key and the exhibition_id as the value."""
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT public_id, exhibition_id FROM exhibition")
            rows = cur.fetchall()
        extract_log.info("Fetched exhibition IDs from database")
        return {int(row["public_id"][-1]): row["exhibition_id"] for row in rows}
    except Exception as exc:
        extract_log.error("Failed to get exhibition IDs", exc_info=True)
        raise RuntimeError("Failed to get exhibition IDs") from exc


def get_ids(conn: connection, table: str) -> dict:
    """Function returns a dictionary containing the specified key_column
    as the key and the value_column as the value."""
    if table not in {"request", "rating"}:
        extract_log.error("Invalid table specified")
        raise ValueError("Invalid table specified")
    key_column = f"{table}_id"
    value_column = f"{table}_value"
    query = f"SELECT {value_column}, {key_column} FROM {table}"
    try:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
        extract_log.info("Fetched IDs from database for %s table", table)
        return {row[value_column]: row[key_column] for row in rows}

    except Exception as exc:
        extract_log.error("Failed to get IDs for %s table",
                          table, exc_info=True)
        raise RuntimeError(f"Failed to get IDs for {table} table") from exc


def add_exhibition_ids_to_csv(df: pd.DataFrame, exhibition_ids: dict) -> pd.DataFrame:
    """Function adds exhibition IDs and converts at column to datetime
    to the CSV DataFrame based on the exhibition mapping."""
    try:
        df["exhibition_id"] = df["site"].map(exhibition_ids)
        return df
    except Exception as exc:
        extract_log.error("Failed to add exhibition IDs to CSV", exc_info=True)
        raise RuntimeError("Failed to add exhibition IDs to CSV") from exc


def transform_interaction(df: pd.DataFrame, id_map: dict, table: str) -> pd.DataFrame:
    """Function transforms the interaction DataFrame by mapping
    values to their corresponding IDs based on the specified table and 
    deletes unnecessary columns."""
    if not isinstance(df, pd.DataFrame):
        transform_log.error("Input is not a valid DataFrame")
        raise ValueError("Input is not a valid DataFrame")
    if not isinstance(id_map, dict):
        transform_log.error("ID map is not a valid dictionary")
        raise ValueError("ID map is not a valid dictionary")
    if not isinstance(table, str):
        transform_log.error("Table name is not a valid string")
        raise ValueError("Table name is not a valid string")
    if table not in {"request", "rating"}:
        transform_log.error("Invalid table specified")
        raise ValueError("Invalid table specified")

    try:
        interaction = df.copy()

        if table == "request":
            interaction = interaction[interaction["val"] == -1]
            if "type" in interaction.columns:
                interaction[f"{table}_id"] = interaction["type"].map(id_map)
            else:
                transform_log.warning(
                    "'type' column not found in request interaction DataFrame")

        else:
            interaction = interaction[interaction["val"] != -1]
            interaction[f"{table}_id"] = interaction["val"].map(id_map)

        interaction = interaction.drop(columns=["val", "site"])

        if "type" in interaction.columns:
            interaction = interaction.drop(columns=["type"])

        interaction.rename(columns={"at": "event_at"}, inplace=True)

        interaction["event_at"] = pd.to_datetime(
            interaction["event_at"]).dt.strftime("%Y-%m-%d %H:%M:%S")

        transform_log.info(
            "Successfully transformed %s_interaction DataFrame", table)

        return interaction

    except Exception as exc:
        transform_log.error(
            "Failed to transform %s_interaction DataFrame", table, exc_info=True)
        raise RuntimeError(
            f"Failed to transform {table}_interaction DataFrame") from exc


def insert_interaction(conn: connection, interaction: pd.DataFrame, table: str) -> None:
    """Function inserts the interaction DataFrame into the specified table in the database."""
    if not isinstance(conn, connection):
        load_log.error("Invalid database connection")
        raise ValueError("Invalid database connection")
    if not isinstance(interaction, pd.DataFrame):
        load_log.error("Interaction is not a valid DataFrame")
        raise ValueError("Interaction is not a valid DataFrame")
    if not isinstance(table, str):
        load_log.error("Table name is not a valid string")
        raise ValueError("Table name is not a valid string")
    if table not in {"request", "rating"}:
        load_log.error("Invalid table specified")
        raise ValueError("Invalid table specified")

    interaction_id = f"{table}_id"

    try:
        with conn:
            with conn.cursor() as cursor:
                query = f"""
                INSERT INTO {table}_interaction (event_at, exhibition_id, {table}_id)
                VALUES (%(event_at)s, %(exhibition_id)s, %({interaction_id})s)
                ON CONFLICT (exhibition_id, {table}_id, event_at) DO NOTHING"""
                data = interaction.to_dict(orient="records")
                cursor.executemany(query, data)

        load_log.info(
            "Successfully inserted %s_interaction DataFrame into the database", table)

    except Exception as exc:
        load_log.error(
            "Failed to insert %s_interaction DataFrame into the database", table, exc_info=True)
        raise RuntimeError(
            f"Failed to insert {table}_interaction DataFrame into the database") from exc


def pipeline() -> None:
    """Function runs the main pipeline process."""
    kafka_consumer = get_consumer()
    while True:
        conn = get_db_connection()
        exhibition_ids = get_exhibition_ids(conn)
        request_ids = get_ids(conn, "request")
        rating_ids = get_ids(conn, "rating")

        try:
            interactions = get_data(kafka_consumer, extract_log)
            if not interactions:
                extract_log.info("No interactions received from Kafka")
                continue
            interactions = pd.DataFrame(interactions)
            interactions = add_exhibition_ids_to_csv(
                interactions, exhibition_ids)
            rating_interaction = transform_interaction(
                interactions, rating_ids, "rating")
            request_interaction = transform_interaction(
                interactions, request_ids, "request")

            # Load transformed interactions into the database
            insert_interaction(conn, rating_interaction, "rating")
            insert_interaction(conn, request_interaction, "request")
            conn.close()
        except KeyboardInterrupt:
            extract_log.info("Pipeline execution interrupted by user")
            break


if __name__ == "__main__":
    load_dotenv()

    pipeline()
