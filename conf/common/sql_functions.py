import logging
import sys
import json
import re
import hashlib
import time
from typing import TYPE_CHECKING, Optional, Dict, Iterable, List, Tuple
from collections import defaultdict
from datetime import datetime, date

import pandas as pd
import numpy as np

from conf.common.logger import setup_logger
from conf.common.format_error import formatError
from .config import config
from .query_profiler import profiler


def _redact_sql_for_log(sql_text, limit: int = 500) -> str:
    """
    Return a version of a SQL statement (or exception message containing one)
    safe to write to a log file. Query builders in this module interpolate
    values -- including patient data -- directly into SQL text rather than
    binding them as parameters, so every single-quoted literal is replaced
    with a placeholder before truncating, rather than logging it verbatim.
    """
    redacted = re.sub(r"'(?:[^']|'')*'", "'<redacted>'", str(sql_text))
    if len(redacted) > limit:
        return redacted[:limit] + "...<truncated>"
    return redacted

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine
    from sqlalchemy.engine import Connection
    from psycopg2 import sql as psycopg2_sql
    from psycopg2.extras import execute_values as psycopg2_execute_values

try:
    from sqlalchemy import create_engine, text, bindparam
    from sqlalchemy.engine import URL
    from sqlalchemy.types import TEXT
    SQLALCHEMY_AVAILABLE = True
except ImportError:
    SQLALCHEMY_AVAILABLE = False
    create_engine = None  # type: ignore
    text = None  # type: ignore
    bindparam = None  # type: ignore
    URL = None  # type: ignore
    TEXT = None  # type: ignore

try:
    from psycopg2 import sql
    from psycopg2.extras import execute_values
    PSYCOPG2_AVAILABLE = True
except ImportError:
    PSYCOPG2_AVAILABLE = False
    sql = None  # type: ignore
    execute_values = None  # type: ignore

# Base field keys (without .value/.label suffix) marked confidential_label_only
# in the (eventual) script metadata. Their raw ".value" now arrives from the
# mobile app already hashed with CryptoJS SHA256; limit_key_length() below
# passes that through untouched, and only shortens+hashes it itself for
# legacy clients/historic data that haven't been hashed yet. The ".label" is
# always nulled for these keys -- a confidential_label_only field must never
# carry a persisted label.
CONFIDENTIAL_HASHED_KEYS = [
    "HCWID",
    "HCWSig",
    "HCWIDDIS",
]

SHA256_HEX_RE = re.compile(r'^[0-9a-f]{64}$', re.IGNORECASE)


def is_sha256_hex(value) -> bool:
    """True when value already looks like a 64-character SHA256 hex digest."""
    if pd.isna(value):
        return False
    return bool(SHA256_HEX_RE.match(str(value).strip()))


def shorten_key_value(value):
    """
    Shortens a value to 4 characters or less.

    - Single word, <=4 chars: kept as is.
    - Single word, >=5 chars: first 4 characters.
    - Two or more words: first 2 characters of the first word + first 2
      characters of the second word.
    Result is uppercased.
    """
    if pd.isna(value):
        return value

    words = str(value).strip().split()
    if not words:
        return value

    if len(words) >= 2:
        formatted = words[0][:2] + words[1][:2]
    else:
        formatted = words[0][:4]

    return formatted.upper()


def hash_confidential_value(value):
    """
    Normalizes a confidential_label_only ".value": a value already hashed by
    the mobile app (SHA256 via CryptoJS) is passed through unchanged;
    anything else is shortened via shorten_key_value() and hashed here with
    plain SHA256 (no salt), so the same input string always produces the same
    digest. That reproducibility is what lets this run against already-hashed
    data (from a prior pipeline run, or from the mobile app itself) as a no-op.
    """
    if pd.isna(value):
        return value

    text_value = str(value).strip()
    if is_sha256_hex(text_value):
        return text_value

    shortened = shorten_key_value(text_value)
    return hashlib.sha256(str(shortened).encode('utf-8')).hexdigest()


def limit_key_length(df: pd.DataFrame, keys):
    """
    For each base key (e.g. "HCWID"), normalizes "<key>.value" into a SHA256
    hash via hash_confidential_value() and nulls "<key>.label", since these
    keys are confidential_label_only.
    """
    column_lookup = {col.lower(): col for col in df.columns}
    for key in keys:
        value_col = column_lookup.get(f"{str(key).lower()}.value")
        label_col = column_lookup.get(f"{str(key).lower()}.label")

        if value_col is not None:
            df[value_col] = df[value_col].apply(hash_confidential_value)

        if label_col is not None:
            df[label_col] = None

    return df


params = config()
# Postgres Connection String -- built via URL.create() rather than string
# concatenation so that special characters in the username/password/database
# (":", "@", "/", "%", ...) are percent-encoded instead of corrupting the URL.
con = URL.create(
    "postgresql+psycopg2",
    username=params["user"],
    password=params["password"],
    host=params["host"],
    port=5432,
    database=params["database"],
).render_as_string(hide_password=False)

# Create SQLAlchemy engine with connection pooling
if TYPE_CHECKING:
    engine: Optional['Engine'] = None
else:
    engine = None

if SQLALCHEMY_AVAILABLE and create_engine:
    engine = create_engine(
        con,
        pool_size=5,        # Maximum number of connections in the pool
        max_overflow=10,    # Maximum number of connections to allow in excess of pool_size
        pool_timeout=30,    # Maximum number of seconds to wait for a connection to become available
        pool_recycle=1800,  # Number of seconds a connection can persist before being recycled
        hide_parameters=True,  # Don't let SQLAlchemy echo bound parameter values (patient data) into exception messages/logs
    )
#Useful functions to inject sql queries
#Inject SQL Procedures
QUERY_LOG_PATH="logs/queries.log"
query_logger = setup_logger(QUERY_LOG_PATH,'queries')

DEFAULT_PROTECTED_COLUMNS = {
    "uid",
    "facility",
    "unique_key",
    "unique_key_discharge",
    "scriptid",
    "started_at",
    "completed_at",
    "completed_time",
    "ingested_at",
    "review_number",
    "transformed",
}


def quote_identifier(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def qualified_table(schema: str, table_name: str) -> str:
    return f"{quote_identifier(schema)}.{quote_identifier(table_name)}"


def sql_literal(value) -> str:
    if pd.isna(value):
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"

def inject_sql_procedure(sql_script, file_name):
    """Execute a SQL procedure using raw psycopg2 connection."""
    if not engine:
        raise RuntimeError("Database engine not initialized")

    # Get raw psycopg2 connection directly from pool
    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            cur.execute(sql_script)
            raw_conn.commit()  # type: ignore[union-attr]
            query_logger.info(f"::DEDUPLICATING::")
            query_logger.info(f"DEDUP-{sql_script}")
        except Exception as e:
            raw_conn.rollback()  # type: ignore[union-attr]
            logging.error(e)
            logging.error('Something went wrong with the SQL file')
            logging.error(sql_script)
            raise
        finally:
            cur.close()
    finally:
        raw_conn.close()  # type: ignore[union-attr]
    logging.info('... {0} has successfully run'.format(file_name))

def insert_session(sess):
    """Insert a session into the database using parameterized query."""
    if not engine:
        raise RuntimeError("Database engine not initialized")

    # Serialize session dict to JSON
    insertion_data = json.dumps(sess)
    ingested_at = datetime.now()
    uid = sess.get("uid")
    scriptId = sess.get("script", {}).get("id")

    # Get raw psycopg2 connection for parameterized query
    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            # Parameterized query — safe for any data
            insertion_query = """
                INSERT INTO public.sessions (ingested_at, uid, scriptid, data)
                VALUES (%s, %s, %s, %s)
            """
            cur.execute(insertion_query, (ingested_at, uid, scriptId, insertion_data))
            raw_conn.commit()  # type: ignore[union-attr]
        except Exception:
            raw_conn.rollback()  # type: ignore[union-attr]
            raise
        finally:
            cur.close()
    finally:
        raw_conn.close()  # type: ignore[union-attr]

def inject_sql(sql_script, file_name):
    """Execute SQL commands with automatic transaction management."""
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")

    if not sql_script.strip():  # skip if empty
        return

    sql_commands = str(sql_script).split(';;')

    # Use raw psycopg2 connection to commit after each command
    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            for idx, command in enumerate(sql_commands):
                command = command.strip()
                if not command:
                    continue
                try:
                    started = time.perf_counter()
                    cur.execute(command)
                    raw_conn.commit()  # type: ignore[union-attr]  # Commit after each successful command
                    profiler.observe(
                        "inject_sql", file_name, command, time.perf_counter() - started,
                        rows=cur.rowcount, explain_runner=_run_explain,
                    )
                except Exception as e:
                    # A failed PostgreSQL statement leaves the transaction aborted.
                    # Clear it before returning this pooled connection to other tables.
                    raw_conn.rollback()  # type: ignore[union-attr]
                    logging.error(f"Error executing command in {file_name}")
                    logging.error(f"Command {idx + 1}/{len(sql_commands)}")
                    logging.error(f"Error type: {type(e)}")
                    # PostgreSQL error details can echo patient values in double
                    # quotes. Log only the error class and SQLSTATE.
                    logging.error("Full error: %s (SQLSTATE %s)",
                                  type(e).__name__, getattr(e, 'pgcode', None))
                    logging.error(f"Failed SQL: {_redact_sql_for_log(command)}")

                    logging.error(f"Note: Previously executed commands were already committed")
                    raise
        finally:
            cur.close()
    finally:
        raw_conn.close()  # type: ignore[union-attr]


def execute_rows_with_fallback(rows, build_query, operation, row_ids=None):
    """Write a batch atomically, retrying smaller batches to isolate bad rows.

    Successful sub-batches commit. A row that still fails alone is left
    unwritten and logged by a hash of its supplied identifier. Schema/SQL errors
    cannot be fixed by splitting rows, so they are raised immediately.
    Returns (written_rows, failed_rows).
    """
    if not rows:
        return 0, 0

    def write_range(start, stop):
        try:
            inject_sql(build_query(rows[start:stop]), operation)
            return stop - start, 0
        except Exception as exc:
            sqlstate = getattr(exc, 'pgcode', None) or getattr(getattr(exc, 'orig', None), 'pgcode', None)
            if sqlstate and sqlstate.startswith('42'):
                raise
            if stop - start == 1:
                uid = row_ids[start] if row_ids is not None else None
                uid_hash = hashlib.sha256(str(uid).encode()).hexdigest()[:12] if uid is not None else 'unknown'
                logging.error('Skipped failed row in %s (row identifier hash %s): %s (SQLSTATE %s)',
                              operation, uid_hash, type(exc).__name__, sqlstate)
                return 0, 1
            middle = (start + stop) // 2
            left_written, left_failed = write_range(start, middle)
            right_written, right_failed = write_range(middle, stop)
            return left_written + right_written, left_failed + right_failed

    return write_range(0, len(rows))

def generate_timestamp_conversion_query(table_name, columns):
    """
    Generate PostgreSQL query to convert columns to TIMESTAMP type.
    Handles edge cases: trailing dots, nan, None, and empty strings.

    Args:
        table_name (str): Table name (can include schema, e.g., 'schema.table')
        columns (list): List of column names to convert

    Returns:
        Void
    """
    if not columns:
        return ""

    # Split table name into schema and table if needed
    if '.' in table_name:
        schema, table = table_name.split('.', 1)
        full_table_name = f'"{schema}"."{table}"'
    else:
        full_table_name = f'"{table_name}"'

    # Generate individual ALTER COLUMN statements with comprehensive date format handling
    alter_statements = []
    for column in columns:
        # Use CASE to clean and convert the timestamp values with all supported formats
        alter_statements.append(
            f'''ALTER COLUMN "{column}" TYPE TIMESTAMP USING
            CASE
                -- Handle NULL, empty strings, 'nan', 'None', 'NaT' FIRST
                WHEN "{column}" IS NULL
                    OR TRIM("{column}"::TEXT) = ''
                    OR LOWER(TRIM("{column}"::TEXT)) IN ('nan', 'none', 'nat', '<na>')
                    THEN NULL

                -- Handle trailing dots with T separator (e.g., "2025-06-28T06:00:00.")
                WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T.*\\.$'
                    THEN TO_TIMESTAMP(RTRIM("{column}"::TEXT, '.'), 'YYYY-MM-DD"T"HH24:MI:SS')

                -- Handle trailing dots with space separator (e.g., "2025-07-03 03:15:00.")
                WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+.*\\.$'
                    THEN TO_TIMESTAMP(RTRIM("{column}"::TEXT, '.'), 'YYYY-MM-DD HH24:MI:SS')

                -- ISO-like formats: 2025-07-19 or 2025/07/19 or 2025.07.19
                WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY-MM-DD')

                -- ISO with time: 2025-07-19 14:30:00
                WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+\\d{{1,2}}:\\d{{2}}(:\\d{{2}})?'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY-MM-DD HH24:MI:SS')

                -- ISO 8601 with T separator: 2025-07-19T14:30:00
                WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}'
                    THEN TO_TIMESTAMP(SUBSTRING("{column}"::TEXT FROM '^[^+Z]+'), 'YYYY-MM-DD"T"HH24:MI:SS')

                -- DD Month YYYY: 19 July 2025
                WHEN "{column}"::TEXT ~ '^\\d{{1,2}}\\s+[A-Za-z]+\\s+\\d{{4}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'DD Month YYYY')

                -- Month DD, YYYY: July 19, 2025
                WHEN "{column}"::TEXT ~ '^[A-Za-z]+\\s+\\d{{1,2}},?\\s+\\d{{4}}$'
                    THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, ',', ''), 'Month DD YYYY')

                -- YYYY Month DD: 2025 July 19
                WHEN "{column}"::TEXT ~ '^\\d{{4}}\\s+[A-Za-z]+\\s+\\d{{1,2}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY Month DD')

                -- YYYY Month,DD or YYYY Month, DD: 2025 July,19
                WHEN "{column}"::TEXT ~ '^\\d{{4}}\\s+[A-Za-z]+,?\\s?\\d{{1,2}}$'
                    THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, ',', ''), 'YYYY Month DD')

                -- DD-Month-YYYY or DD Month YYYY: 19-Jul-2025, 19 Jul 2025
                WHEN "{column}"::TEXT ~ '^\\d{{1,2}}[- ]?[A-Za-z]{{3,9}}[- ]?\\d{{4}}$'
                    THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, '-', ' '), 'DD Month YYYY')

                -- US format MM/DD/YYYY: 07/19/2025
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{4}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'MM/DD/YYYY')

                -- European DD/MM/YYYY: 19/07/2025
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{4}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'DD/MM/YYYY')

                -- European DD.MM.YYYY: 19.07.2025
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])\\.(0?[1-9]|1[0-2])\\.\\d{{4}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'DD.MM.YYYY')

                -- DD-MM-YYYY: 19-07-2025
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])-(0?[1-9]|1[0-2])-\\d{{4}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'DD-MM-YYYY')

                -- Short format DD/MM/YY: 19/07/25 (assume 20xx for YY)
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{2}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'DD/MM/YY')

                -- Short format MM/DD/YY: 07/19/25 (assume 20xx for YY)
                WHEN "{column}"::TEXT ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{2}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'MM/DD/YY')

                -- Compact YYYYMMDD: 20250719
                WHEN "{column}"::TEXT ~ '^\\d{{8}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYYMMDD')

                -- Unix timestamp (10 digits): 1721395200
                WHEN "{column}"::TEXT ~ '^\\d{{10}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT::bigint)

                -- Unix timestamp milliseconds (13 digits): 1721395200000
                WHEN "{column}"::TEXT ~ '^\\d{{13}}$'
                    THEN TO_TIMESTAMP("{column}"::TEXT::bigint / 1000.0)

                -- If already timestamp type, keep as is
                ELSE "{column}"::TIMESTAMP
            END'''
        )

    # Combine into single query
    query = f'ALTER TABLE {full_table_name}\n'
    query += ',\n'.join(alter_statements) + ';;'
    if query:
        inject_sql(query,'ENFORCE TIMESTAMP COLUMNS')
   

def create_table(df: pd.DataFrame, table_name):
    """Create tables in derived schema."""
    if not engine:
        raise RuntimeError("Database engine not initialized")

    try:
        df.to_sql(table_name, con=engine, schema='derived', if_exists='replace', index=False)
    except Exception as e:
        logging.error(e)
        raise e

def create_exploded_table(df: pd.DataFrame, table_name):
    """Create tables in derived schema and restrict all columns to Text."""
    if not engine or not TEXT:
        raise RuntimeError("Database engine not initialized")

    try:
        if "How is the baby being fed?.label" in df:
            df.rename(columns={'FeedAsse.label': 'How is the baby being fed?.label'}, inplace=True)

        if "How is the baby being fed?.value" in df:
            df.rename(columns={'FeedAsse.value': 'How is the baby being fed?.value'}, inplace=True)
        if "How is the baby being fed" in table_name:
            table_name = "exploded_twenty_8_day_follow_u_FeedAsse.label"
        if "exploded_daily_review_Checklist" in table_name:
            table_name = "exploded_daily_review_Surgcheck"

        df.to_sql(table_name, con=engine, schema='derived', if_exists='append', index=False, dtype={col_name: TEXT for col_name in df})
    except Exception as ex:
        # Do not log df.to_string() here -- these rows are patient data and this
        # is a routine failure path (schema drift/type mismatches), not an edge case.
        logging.error(f"FAILED to append to derived.{table_name}: {len(df)} rows, columns={list(df.columns)}")
        logging.error(f'ERR DF=={ex}')

def append_data(df: pd.DataFrame, table_name):
    """Add data to an existing table in batches using parameterized queries."""
    if not engine:
        raise RuntimeError("Database engine not initialized")

    schema = 'derived'
    batch_size = 1000
    total_inserted = 0
    
    for i in range(0, len(df), batch_size):
        batch = df.iloc[i:i+batch_size]
        
        if batch.empty:
            continue
        
        # Use the existing generate_postgres_insert function for proper type handling
        try:
            failed_rows = generate_postgres_insert(batch, schema, table_name)
            total_inserted += len(batch) - (failed_rows or 0)
        except Exception as e:
            logging.error(f"Error appending batch {i//batch_size + 1} to {table_name}: {e}")
            raise
    
    logging.info(f"Appended {total_inserted} rows to {table_name} in {(total_inserted // batch_size) + 1} batches")

# def inject_sql_with_return(sql_script):
#     conn = engine.raw_connection()
#     cur = conn.cursor()
#     data = []
#     try:
#         result =cur.execute(sql_script)
#         conn.commit()
#         rows = [result] if isinstance(result, dict) else result
#         for row in rows:
#             data.append(row)
#         result.close()
#         return data
#     except Exception as e:
#         logging.error(e)
#         raise e


def _run_explain(sql_script, analyze=False, bind_params=None, expanding_params=None):
    """EXPLAIN a statement on its own connection (never the caller's transaction).

    Plain EXPLAIN only plans; ANALYZE executes, so the profiler only asks for it for
    read-only statements, and it runs in a READ ONLY transaction that is rolled back.
    Returns the parsed FORMAT JSON plan.
    """
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")
    options = "ANALYZE, BUFFERS, FORMAT JSON" if analyze else "FORMAT JSON"
    statement = text(f"EXPLAIN ({options}) {str(sql_script).strip().rstrip(';')}")
    if expanding_params:
        statement = statement.bindparams(*(bindparam(name, expanding=True) for name in expanding_params))
    with engine.connect() as conn:  # type: ignore[union-attr]
        transaction = conn.begin()
        try:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text("SET LOCAL statement_timeout = '600s'"))
            result = conn.execute(statement, bind_params or {}).scalar()
        finally:
            transaction.rollback()
    return json.loads(result) if isinstance(result, str) else result


def inject_sql_with_return(sql_script, bind_params=None, expanding_params=None):
    """
    Execute SQL and return results as list of tuples.

    `bind_params` is an optional dict of bind values for named placeholders
    (e.g. ":uid") in `sql_script`. `expanding_params` names which of those
    keys hold a list that should be expanded into a bound `IN (...)` clause
    (e.g. `WHERE "uid" IN :uids` with `bind_params={"uids": [...]}` and
    `expanding_params=["uids"]`), instead of interpolating the list into the
    SQL text.
    """
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")

    if not sql_script.strip():  # skip empty commands
        return []

    try:
        statement = text(sql_script)
        if expanding_params:
            statement = statement.bindparams(
                *(bindparam(name, expanding=True) for name in expanding_params)
            )
        # Use connect() for read operations - no transaction needed
        started = time.perf_counter()
        with engine.connect() as conn:  # type: ignore[union-attr]
            result = conn.execute(statement, bind_params or {})
            data = list(result.fetchall())  #  type: ignore[union-attr]
        profiler.observe(
            "inject_sql_with_return", "query", sql_script, time.perf_counter() - started,
            rows=len(data),
            explain_runner=lambda sql_text, analyze: _run_explain(
                sql_text, analyze, bind_params, expanding_params),
        )
        return data

    except Exception as e:
        logging.error(f"Error executing SQL: {_redact_sql_for_log(str(e))}")
        raise

    

def inject_bulk_sql(queries, batch_size=1000):
    """Execute multiple SQL queries in batches with transaction management."""
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")

    try:
        # Process queries in batches
        for i in range(0, len(queries), batch_size):
            batch = queries[i:i + batch_size]

            # Use begin() for automatic transaction commit/rollback per batch
            with engine.begin() as conn:  # type: ignore[union-attr]
                for command in batch:
                    try:
                        conn.execute(text(command))
                    except Exception as e:
                        logging.error(f"Error executing command: {_redact_sql_for_log(command)}")
                        logging.error(_redact_sql_for_log(str(e)))
                        raise e

        logging.info("########################### DONE BULK PROCESSING ################")

    except Exception as e:
        logging.error("Something went wrong with the SQL batch processing")
        logging.error(_redact_sql_for_log(str(e)))
        raise

def get_table_columns(table_name,table_schema):
    query = f''' SELECT column_name,data_type  FROM information_schema.columns WHERE table_schema = '{table_schema}' AND table_name   = '{table_name}';; ''';
    return inject_sql_with_return(query);

def get_table_column_type(table_name,table_schema,column):
    query = f''' SELECT data_type  FROM information_schema.columns WHERE table_schema = '{table_schema}' AND table_name   = '{table_name}' AND column_name='{column}' ;; ''';
    return inject_sql_with_return(query);

def get_table_column_names(table_name,table_schema):
    query = f''' SELECT column_name FROM information_schema.columns WHERE table_schema = '{table_schema}' AND table_name   = '{table_name}';; ''';
    return inject_sql_with_return(query);

def get_date_column_names(table_name,table_schema):
    query = f''' SELECT column_name FROM information_schema.columns WHERE table_schema = '{table_schema}' AND table_name   = '{table_name}' and  (data_type like '%time%' or data_type like '%date%') ;; '''
    return inject_sql_with_return(query);

def get_confidential_columns(table_name,table_schema):
    query= f'''
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = '{table_schema}'
                AND table_name = '{table_name}'
                AND (
                    column_name ILIKE '%dobtob%'
                    OR column_name ILIKE '%firstname%'
                    OR column_name ILIKE '%lastname%'
                );;
            '''
    return inject_sql_with_return(query);


def first_column_values(rows) -> List[str]:
    if rows is None:
        return []
    if isinstance(rows, pd.DataFrame):
        if rows.empty:
            return []
        values = rows["column_name"] if "column_name" in rows.columns else rows.iloc[:, 0]
        return [str(value) for value in values.dropna().tolist()]

    values = []
    for row in rows:
        if isinstance(row, dict):
            value = row.get("column_name")
        elif isinstance(row, (list, tuple)):
            value = row[0] if row else None
        elif hasattr(row, "_mapping"):
            mapping = row._mapping
            value = mapping.get("column_name") if "column_name" in mapping else row[0]
        else:
            value = row
        if value is not None:
            values.append(str(value))
    return values


def dataframe_column_has_non_null_values(df: pd.DataFrame, column: str) -> bool:
    values = df[column]
    if isinstance(values, pd.DataFrame):
        return bool(values.notna().any().any())
    return bool(values.notna().any())


def normalize_column_name_for_safety(column: str) -> str:
    return re.sub(r"\s+", "", str(column)).lower()


def drop_all_null_dataframe_columns(
    df: pd.DataFrame,
    context: str,
    protected_columns: Optional[Iterable[str]] = None,
) -> Tuple[pd.DataFrame, List[str]]:
    if df is None or df.empty:
        return df, []

    protected = set(protected_columns or DEFAULT_PROTECTED_COLUMNS)
    null_columns = [
        column
        for column in df.columns
        if column not in protected
        and not dataframe_column_has_non_null_values(df, column)
    ]

    if null_columns:
        logging.info(
            "Dropping %s all-null dataframe column(s) before writing %s. "
            "Examples: %s",
            len(null_columns),
            context,
            null_columns[:20],
        )
        df = df.drop(columns=null_columns, errors="ignore")

    return df, null_columns


def build_table_rebuild_sql(schema: str, table_name: str) -> str:
    """SQL (one DO block, therefore one transaction) that rebuilds a table to
    reclaim the slots of dropped columns.

    Postgres views bind to a table by OID, so after ``table`` is renamed to
    ``table_backup`` every dependent view follows the backup and
    ``DROP TABLE table_backup`` fails with "other objects depend on it". The
    block therefore records every (transitively) dependent view, drops them,
    swaps the tables, drops the backup and recreates the views with their
    original definition, options, owner and grants. Any failure aborts the whole
    block, which Postgres rolls back atomically: the original table and views
    are left exactly as they were.
    """
    target = qualified_table(schema, table_name)
    rebuild = qualified_table(schema, table_name + "_rebuild")
    backup = qualified_table(schema, table_name + "_backup")
    return f"""
        DO $$
        DECLARE
            original_row_count BIGINT;
            rebuild_row_count BIGINT;
            dep RECORD;
            unsupported TEXT;
            quarantine_name TEXT;
        BEGIN
            -- A leftover {table_name}_backup (e.g. from a manual rebuild that kept it after a
            -- failed validation) may be the only intact copy of that data, so it is never
            -- dropped. It is renamed out of the way instead -- unless one has already been
            -- quarantined, in which case a human has to deal with them first.
            IF EXISTS (
                SELECT FROM pg_tables
                WHERE schemaname = {sql_literal(schema)}
                AND tablename = {sql_literal(table_name + "_backup")}
            ) THEN
                IF EXISTS (
                    SELECT FROM pg_tables
                    WHERE schemaname = {sql_literal(schema)}
                    AND starts_with(tablename, {sql_literal(table_name + "_backup_")})
                    AND substr(tablename, length({sql_literal(table_name + "_backup_")}) + 1) ~ '^[0-9]{{14}}$'
                ) THEN
                    RAISE EXCEPTION 'Cannot rebuild %.%: a stale backup exists and an earlier one is already quarantined (%_backup_<timestamp>). Review and drop them first.',
                        {sql_literal(schema)}, {sql_literal(table_name)}, {sql_literal(table_name)};
                END IF;
                quarantine_name := {sql_literal(table_name + "_backup_")} || to_char(clock_timestamp(), 'YYYYMMDDHH24MISS');
                IF length(quarantine_name) > 63 THEN
                    RAISE EXCEPTION 'Cannot quarantine stale backup of %.%: name too long', {sql_literal(schema)}, {sql_literal(table_name)};
                END IF;
                EXECUTE format('ALTER TABLE %I.%I RENAME TO %I', {sql_literal(schema)}, {sql_literal(table_name + "_backup")}, quarantine_name);
                RAISE WARNING 'Stale backup %.%_backup renamed to %.% (not dropped); drop it once reviewed',
                    {sql_literal(schema)}, {sql_literal(table_name)}, {sql_literal(schema)}, quarantine_name;
            END IF;

            -- A leftover from an interrupted manual rebuild; always safe to recreate.
            DROP TABLE IF EXISTS {rebuild};

            SELECT COUNT(*) INTO original_row_count FROM {target};

            -- Every view / materialized view that depends on the table, directly or
            -- through other views, with what is needed to recreate it.
            DROP TABLE IF EXISTS pg_temp.neotree_rebuild_dependents;
            CREATE TEMP TABLE neotree_rebuild_dependents ON COMMIT DROP AS
            WITH RECURSIVE deps(view_oid, depth) AS (
                SELECT DISTINCT r.ev_class, 1
                FROM pg_depend d
                JOIN pg_rewrite r ON r.oid = d.objid
                WHERE d.classid = 'pg_rewrite'::regclass
                  AND d.refclassid = 'pg_class'::regclass
                  AND d.refobjid = {sql_literal(target)}::regclass
                  AND r.ev_class <> d.refobjid
                UNION
                SELECT r.ev_class, deps.depth + 1
                FROM deps
                JOIN pg_depend d ON d.refobjid = deps.view_oid
                JOIN pg_rewrite r ON r.oid = d.objid
                WHERE d.classid = 'pg_rewrite'::regclass
                  AND d.refclassid = 'pg_class'::regclass
                  AND r.ev_class <> deps.view_oid
            )
            SELECT c.oid AS view_oid,
                   MAX(deps.depth) AS depth,
                   n.nspname AS view_schema,
                   c.relname AS view_name,
                   c.relkind AS view_kind,
                   pg_get_viewdef(c.oid, true) AS view_def,
                   c.reloptions AS view_options,
                   pg_get_userbyid(c.relowner) AS view_owner,
                   (SELECT string_agg(
                        format('GRANT %s ON %I.%I TO %s', a.privilege_type,
                               n.nspname, c.relname,
                               CASE WHEN a.grantee = 0 THEN 'PUBLIC'
                                    ELSE quote_ident(pg_get_userbyid(a.grantee)) END),
                        '; ')
                    FROM aclexplode(c.relacl) a
                    WHERE a.grantee <> c.relowner) AS view_grants
            FROM deps
            JOIN pg_class c ON c.oid = deps.view_oid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            GROUP BY c.oid, n.nspname, c.relname, c.relkind, c.reloptions,
                     c.relowner, c.relacl;

            SELECT string_agg(view_schema || '.' || view_name, ', ') INTO unsupported
            FROM neotree_rebuild_dependents WHERE view_kind <> 'v';
            IF unsupported IS NOT NULL THEN
                RAISE EXCEPTION 'Cannot rebuild %.%: dependent non-view objects must be handled manually: %',
                    {sql_literal(schema)}, {sql_literal(table_name)}, unsupported;
            END IF;

            CREATE TABLE {rebuild} (LIKE {target} INCLUDING ALL);
            INSERT INTO {rebuild} SELECT * FROM {target};

            SELECT COUNT(*) INTO rebuild_row_count FROM {rebuild};
            IF rebuild_row_count <> original_row_count THEN
                RAISE EXCEPTION 'Row count mismatch while rebuilding %.%: % vs %',
                    {sql_literal(schema)}, {sql_literal(table_name)},
                    original_row_count, rebuild_row_count;
            END IF;

            -- Drop dependents, most dependent first.
            FOR dep IN SELECT * FROM neotree_rebuild_dependents ORDER BY depth DESC, view_name LOOP
                EXECUTE format('DROP VIEW %I.%I', dep.view_schema, dep.view_name);
            END LOOP;

            ALTER TABLE {target} RENAME TO {quote_identifier(table_name + "_backup")};
            ALTER TABLE {rebuild} RENAME TO {quote_identifier(table_name)};
            DROP TABLE {backup};

            -- Recreate dependents, least dependent first.
            FOR dep IN SELECT * FROM neotree_rebuild_dependents ORDER BY depth ASC, view_name LOOP
                EXECUTE format('CREATE VIEW %I.%I %s AS %s',
                    dep.view_schema, dep.view_name,
                    CASE WHEN dep.view_options IS NULL THEN ''
                         ELSE 'WITH (' || array_to_string(dep.view_options, ', ') || ')' END,
                    rtrim(dep.view_def, '; ' || chr(10)));
                IF dep.view_owner <> current_user THEN
                    EXECUTE format('ALTER VIEW %I.%I OWNER TO %I',
                        dep.view_schema, dep.view_name, dep.view_owner);
                END IF;
                IF dep.view_grants IS NOT NULL THEN
                    EXECUTE dep.view_grants;
                END IF;
            END LOOP;
        END $$;
    """


def compact_table_to_reclaim_dropped_columns(
    table_name: str,
    schema: str = "derived",
) -> bool:
    if not table_exists(schema, table_name):
        return False

    rebuild_query = build_table_rebuild_sql(schema, table_name)

    try:
        if not engine:
            raise RuntimeError("Database engine not initialized")

        raw_conn = engine.raw_connection()  # type: ignore[union-attr]
        try:
            cur = raw_conn.cursor()  # type: ignore[union-attr]
            try:
                cur.execute(rebuild_query)
                raw_conn.commit()  # type: ignore[union-attr]
            except Exception:
                raw_conn.rollback()  # type: ignore[union-attr]
                raise
            finally:
                cur.close()
        finally:
            raw_conn.close()  # type: ignore[union-attr]

        logging.info("Compacted %s.%s to reclaim dropped column slots", schema, table_name)
        return True
    except Exception as exc:
        logging.warning(
            "Could not compact %s.%s after dropping all-null columns: %s",
            schema,
            table_name,
            exc,
        )
        return False


def drop_all_null_table_columns(
    table_name: str,
    schema: str = "derived",
    protected_columns: Optional[Iterable[str]] = None,
    compact_after_drop: bool = True,
) -> List[str]:
    if not table_exists(schema, table_name):
        return []

    protected = set(protected_columns or DEFAULT_PROTECTED_COLUMNS)
    all_table_columns = first_column_values(get_table_column_names(table_name, schema))
    normalized_column_groups = defaultdict(list)
    for column in all_table_columns:
        normalized_column_groups[normalize_column_name_for_safety(column)].append(column)

    table_columns = [
        column
        for column in all_table_columns
        if column not in protected
    ]
    dropped_columns = []
    checked_columns = set()

    # One full scan per column made this O(columns x rows): ~1,600 scans of a wide
    # table per call, and it runs after most writes. COUNT(col) ignores NULLs, so a
    # whole batch of columns is answered by a single scan.
    null_count_cache: Dict[str, Tuple[int, int]] = {}
    null_count_batch_size = 200

    def _prefetch_null_counts(columns: List[str]) -> None:
        for start in range(0, len(columns), null_count_batch_size):
            batch = columns[start:start + null_count_batch_size]
            select_list = ", ".join(f"COUNT({quote_identifier(c)})" for c in batch)
            batch_query = (
                f"SELECT COUNT(*), {select_list} "
                f"FROM {qualified_table(schema, table_name)};;"
            )
            try:
                result = inject_sql_with_return(batch_query)
            except Exception as exc:
                logging.warning(
                    "Batched null count failed for %s.%s (%s); falling back to per-column checks",
                    schema, table_name, exc,
                )
                continue
            if not result or not result[0] or len(result[0]) != len(batch) + 1:
                continue
            row = result[0]
            total = int(row[0])
            for column, non_null in zip(batch, row[1:]):
                null_count_cache[column] = (total, total - int(non_null))

    def _null_counts(column: str) -> Optional[Tuple[int, int]]:
        if column in null_count_cache:
            return null_count_cache[column]
        null_count_query = f'''
            SELECT
                COUNT(*) AS total_count,
                COUNT(*) FILTER (
                    WHERE {quote_identifier(column)} IS NULL
                ) AS null_count
            FROM {qualified_table(schema, table_name)};;
        '''
        result = inject_sql_with_return(null_count_query)
        if not result or not result[0]:
            return None
        total_count, null_count = result[0]
        return int(total_count), int(null_count)

    def _drop_column(column: str) -> None:
        # Views depend on the original table column even when every row is NULL.
        # Check first so a routine cleanup run does not log a failed DDL command.
        dependency_query = f'''
            SELECT EXISTS (
                SELECT 1
                FROM pg_depend dependency
                JOIN pg_attribute attribute
                  ON attribute.attrelid = dependency.refobjid
                 AND attribute.attnum = dependency.refobjsubid
                WHERE dependency.refobjid = to_regclass(
                    '{qualified_table(schema, table_name).replace("'", "''")}'
                )
                  AND attribute.attname = '{str(column).replace("'", "''")}'
                  AND dependency.classid = 'pg_rewrite'::regclass
                  AND dependency.deptype = 'n'
            );
        '''
        dependency_result = inject_sql_with_return(dependency_query)
        if dependency_result and dependency_result[0][0]:
            logging.warning(
                "Keeping all-null column %s.%s.%s because a view depends on it",
                schema,
                table_name,
                column,
            )
            return

        drop_query = (
            f"ALTER TABLE {qualified_table(schema, table_name)} "
            f"DROP COLUMN IF EXISTS {quote_identifier(column)};;"
        )
        try:
            inject_sql(drop_query, f"DROP ALL-NULL COLUMN {schema}.{table_name}.{column}")
        except Exception as exc:
            sqlstate = getattr(exc, "pgcode", None) or getattr(
                getattr(exc, "orig", None), "pgcode", None
            )
            if sqlstate != "2BP01":
                raise
            logging.warning(
                "Keeping all-null column %s.%s.%s because a database object depends on it",
                schema,
                table_name,
                column,
            )
            return
        dropped_columns.append(column)

    _prefetch_null_counts(table_columns)

    for column in table_columns:
        if column in checked_columns or column in dropped_columns:
            continue
        checked_columns.add(column)

        counts = _null_counts(column)
        if counts is None:
            continue

        total_count, null_count = counts
        if total_count == 0:
            logging.info(
                "Skipping all-null cleanup for %s.%s.%s because table has no rows",
                schema,
                table_name,
                column,
            )
            continue

        if null_count != total_count:
            continue

        normalized_name = normalize_column_name_for_safety(column)
        near_duplicate_columns = [
            candidate
            for candidate in normalized_column_groups.get(normalized_name, [])
            if candidate != column
        ]
        if near_duplicate_columns:
            logging.warning(
                "Column %s.%s.%r is all-null and has visually similar "
                "column(s) after whitespace normalization: %s. Candidate "
                "length=%s normalized=%r",
                schema,
                table_name,
                column,
                near_duplicate_columns,
                len(column),
                normalized_name,
            )

            for near_duplicate in near_duplicate_columns:
                if near_duplicate in checked_columns or near_duplicate in dropped_columns:
                    continue
                checked_columns.add(near_duplicate)
                near_counts = _null_counts(near_duplicate)
                if near_counts is None:
                    continue
                near_total_count, near_null_count = near_counts
                logging.info(
                    "Whitespace-normalized sibling %s.%s.%r has "
                    "null_count=%s total_count=%s length=%s",
                    schema,
                    table_name,
                    near_duplicate,
                    near_null_count,
                    near_total_count,
                    len(near_duplicate),
                )
                if near_total_count > 0 and near_null_count == near_total_count:
                    logging.info(
                        "Confirmed sibling %s.%s.%r is also all null; "
                        "dropping it with %r",
                        schema,
                        table_name,
                        near_duplicate,
                        column,
                    )
                    _drop_column(near_duplicate)

        logging.info(
            "Confirmed %s.%s.%r is all null: null_count=%s total_count=%s",
            schema,
            table_name,
            column,
            null_count,
            total_count,
        )
        _drop_column(column)

    if dropped_columns:
        logging.warning(
            "Dropped %s all-null column(s) from %s.%s. Examples: %s",
            len(dropped_columns),
            schema,
            table_name,
            dropped_columns[:20],
        )
        if compact_after_drop:
            logging.info(
                "Reclaiming column slots for %s.%s after all droppable columns "
                "were dropped",
                schema,
                table_name,
            )
            compact_table_to_reclaim_dropped_columns(table_name, schema)

    return dropped_columns


def insert_old_adm_query(target_table, source_table, columns):
    # Join the column names with commas
    columns_str = '","'.join(columns)
    
    # Construct the SQL INSERT INTO ... SELECT statement
    insert_select_statement = (
        f'INSERT INTO {target_table} ("{columns_str}") '
        f'SELECT "{columns_str}" FROM {source_table};'
    )
    
    return insert_select_statement
    
def is_date_column_by_name(column_name: str, table_name: str = '') -> bool:
    """
    VERY CONSERVATIVE date column detection - only matches exact system timestamp columns.

    Does NOT try to auto-detect date columns based on naming patterns.
    Use date_data_type_fix() function to manually convert specific columns.

    Args:
        column_name: Name of the column
        table_name: Optional table name to check field metadata

    Returns:
        True if column should be TIMESTAMP type
    """
    # Check column name patterns (case-insensitive)
    col_lower = column_name.lower()

    # ONLY match exact system timestamp columns - nothing else
    # Do NOT try to be smart about detecting date columns by name
    exact_matches = [
        col_lower == 'created_at',
        col_lower == 'updated_at',
        col_lower == 'deleted_at',
        col_lower == 'ingested_at',
    ]

    # Return True only for exact system column matches
    if any(exact_matches):
        return True

    # Check field metadata if available and table_name provided
    if table_name:
        try:
            from data_pipeline.pipelines.data_engineering.utils.field_info import (
                get_script_field_schemas,
                load_json_for_comparison,
            )

            schema = load_json_for_comparison(table_name)
            if schema:
                # Build field lookup
                field_info = {}
                if isinstance(schema, list):
                    field_info = {f['key']: f for f in schema}
                elif isinstance(schema, dict):
                    script_schemas = get_script_field_schemas(schema)
                    first_value = next(iter(script_schemas.values()), None)
                    if isinstance(first_value, list):
                        field_info = {f['key']: f for f in first_value}
                    elif isinstance(first_value, dict) and 'key' not in first_value:
                        field_info = first_value
                    else:
                        field_info = script_schemas

                # Check both exact match and without .value/.label suffix
                base_key = column_name
                if column_name.endswith('.value') or column_name.endswith('.label'):
                    base_key = column_name.rsplit('.', 1)[0]

                if base_key in field_info:
                    field = field_info[base_key]
                    data_type = field.get('dataType', field.get('type', ''))
                    if data_type in ['datetime', 'timestamp', 'date']:
                        return True
        except Exception:
            pass  # Metadata not available, continue with pattern matching

    return False


def get_expected_sql_type(col_type: str, column_name: str = '', table_name: str = ''):
    """
    Map pandas dtype to PostgreSQL type with intelligent date and boolean detection.

    Args:
        col_type: Pandas dtype as string
        column_name: Optional column name for intelligent type detection
        table_name: Optional table name for metadata lookup

    Returns:
        PostgreSQL type string
    """
    # First check if pandas already detected it as boolean
    if "bool" in col_type.lower():
        return "BOOLEAN"

    # First check if pandas already detected it as datetime
    if "datetime" in col_type or "date" in col_type:
        return "TIMESTAMP"

    # Check if column name suggests it's a date (even if pandas says 'object')
    if column_name and is_date_column_by_name(column_name, table_name):
        return "TIMESTAMP"

    # Check if column name suggests it's a boolean (even if pandas says 'object')
    # Common boolean column names
    if column_name:
        col_lower = column_name.lower()
        boolean_column_names = ['transformed', 'is_active', 'is_deleted', 'enabled', 'disabled', 'active']
        if col_lower in boolean_column_names:
            return "BOOLEAN"

    # Standard type mapping
    if col_type == "object":
        return "TEXT"
    elif "float" in col_type:
        return "DOUBLE PRECISION"
    elif "int" in col_type:
        # BIGINT: 32-bit INTEGER overflows on large ids/timestamps ("integer out of range")
        return "BIGINT"
    else:
        return "TEXT"


def normalize_pg_type(pg_type):
    """Normalize PostgreSQL type names for comparison."""
    pg_type = pg_type.lower().strip()
    # Map variations to canonical types
    type_map = {
        'character varying': 'text',
        'varchar': 'text',
        'double precision': 'double precision',
        'timestamp without time zone': 'timestamp',
        'timestamp with time zone': 'timestamp',
        'integer': 'integer',
        'bigint': 'integer',
        'smallint': 'integer',
        'boolean': 'boolean',
        'bool': 'boolean'
    }
    return type_map.get(pg_type, pg_type)


def verify_and_fix_column_type(table_name, schema, column, expected_type):
    """Verify column type matches expected type, and fix if needed."""
    try:
        # Get current column type from database
        current_type_result = get_table_column_type(table_name, schema, column)

        if not current_type_result or len(current_type_result) == 0:
            return  # Column doesn't exist, will be created

        current_pg_type = current_type_result[0][0]
        normalized_current = normalize_pg_type(current_pg_type)
        normalized_expected = normalize_pg_type(expected_type)

        # Check if types match
        if normalized_current != normalized_expected:
            logging.warning(f"Column type mismatch for {schema}.{table_name}.{column}: "
                          f"DB has {current_pg_type}, expected {expected_type}")
            logging.info(f"Altering column {column} from {current_pg_type} to {expected_type}")

            # Use USING clause to handle type conversion
            if expected_type.upper() == "TEXT":
                # Convert to TEXT safely
                alter_query = f'''
                    ALTER TABLE "{schema}"."{table_name}"
                    ALTER COLUMN "{column}" TYPE TEXT USING "{column}"::TEXT;;
                '''
            elif "TIMESTAMP" in expected_type.upper():
                # Convert to TIMESTAMP with comprehensive date format handling
                alter_query = f'''
                    ALTER TABLE "{schema}"."{table_name}"
                    ALTER COLUMN "{column}" TYPE TIMESTAMP USING
                    CASE
                        -- Handle NULL, empty strings, 'nan', 'None', 'NaT' FIRST
                        WHEN "{column}" IS NULL
                            OR TRIM("{column}"::TEXT) = ''
                            OR LOWER(TRIM("{column}"::TEXT)) IN ('nan', 'none', 'nat', '<na>')
                            THEN NULL

                        -- Handle trailing dots with T separator (e.g., "2025-06-28T06:00:00.")
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T.*\\.$'
                            THEN TO_TIMESTAMP(RTRIM("{column}"::TEXT, '.'), 'YYYY-MM-DD"T"HH24:MI:SS')

                        -- Handle trailing dots with space separator (e.g., "2025-07-03 03:15:00.")
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+.*\\.$'
                            THEN TO_TIMESTAMP(RTRIM("{column}"::TEXT, '.'), 'YYYY-MM-DD HH24:MI:SS')

                        -- ISO-like formats: 2025-07-19 or 2025/07/19 or 2025.07.19
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY-MM-DD')

                        -- ISO with time: 2025-07-19 14:30:00
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+\\d{{1,2}}:\\d{{2}}(:\\d{{2}})?'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY-MM-DD HH24:MI:SS')

                        -- ISO 8601 with T separator: 2025-07-19T14:30:00
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}'
                            THEN TO_TIMESTAMP(SUBSTRING("{column}"::TEXT FROM '^[^+Z]+'), 'YYYY-MM-DD"T"HH24:MI:SS')

                        -- DD Month YYYY: 19 July 2025
                        WHEN "{column}"::TEXT ~ '^\\d{{1,2}}\\s+[A-Za-z]+\\s+\\d{{4}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'DD Month YYYY')

                        -- Month DD, YYYY: July 19, 2025
                        WHEN "{column}"::TEXT ~ '^[A-Za-z]+\\s+\\d{{1,2}},?\\s+\\d{{4}}$'
                            THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, ',', ''), 'Month DD YYYY')

                        -- YYYY Month DD: 2025 July 19
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}\\s+[A-Za-z]+\\s+\\d{{1,2}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYY Month DD')

                        -- YYYY Month,DD or YYYY Month, DD: 2025 July,19
                        WHEN "{column}"::TEXT ~ '^\\d{{4}}\\s+[A-Za-z]+,?\\s?\\d{{1,2}}$'
                            THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, ',', ''), 'YYYY Month DD')

                        -- DD-Month-YYYY or DD Month YYYY: 19-Jul-2025, 19 Jul 2025
                        WHEN "{column}"::TEXT ~ '^\\d{{1,2}}[- ]?[A-Za-z]{{3,9}}[- ]?\\d{{4}}$'
                            THEN TO_TIMESTAMP(REPLACE("{column}"::TEXT, '-', ' '), 'DD Month YYYY')

                        -- US format MM/DD/YYYY: 07/19/2025
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{4}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'MM/DD/YYYY')

                        -- European DD/MM/YYYY: 19/07/2025
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{4}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'DD/MM/YYYY')

                        -- European DD.MM.YYYY: 19.07.2025
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])\\.(0?[1-9]|1[0-2])\\.\\d{{4}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'DD.MM.YYYY')

                        -- DD-MM-YYYY: 19-07-2025
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])-(0?[1-9]|1[0-2])-\\d{{4}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'DD-MM-YYYY')

                        -- Short format DD/MM/YY: 19/07/25 (assume 20xx for YY)
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{2}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'DD/MM/YY')

                        -- Short format MM/DD/YY: 07/19/25 (assume 20xx for YY)
                        WHEN "{column}"::TEXT ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{2}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'MM/DD/YY')

                        -- Compact YYYYMMDD: 20250719
                        WHEN "{column}"::TEXT ~ '^\\d{{8}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT, 'YYYYMMDD')

                        -- Unix timestamp (10 digits): 1721395200
                        WHEN "{column}"::TEXT ~ '^\\d{{10}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT::bigint)

                        -- Unix timestamp milliseconds (13 digits): 1721395200000
                        WHEN "{column}"::TEXT ~ '^\\d{{13}}$'
                            THEN TO_TIMESTAMP("{column}"::TEXT::bigint / 1000.0)

                        -- If already timestamp type, keep as is
                        ELSE "{column}"::TIMESTAMP
                    END;;
                '''
            elif "INTEGER" in expected_type.upper() or "BIGINT" in expected_type.upper():
                alter_query = f'''
                    ALTER TABLE "{schema}"."{table_name}"
                    ALTER COLUMN "{column}" TYPE {expected_type} USING
                    CASE
                        WHEN "{column}"::TEXT ~ '^\\d+$' THEN "{column}"::TEXT::{expected_type}
                        ELSE NULL
                    END;;
                '''
            elif "DOUBLE PRECISION" in expected_type.upper():
                alter_query = f'''
                    ALTER TABLE "{schema}"."{table_name}"
                    ALTER COLUMN "{column}" TYPE {expected_type} USING
                    CASE
                        WHEN "{column}"::TEXT ~ '^\\d+\\.?\\d*$' THEN "{column}"::TEXT::{expected_type}
                        ELSE NULL
                    END;;
                '''
            else:
                # Generic conversion
                alter_query = f'''
                    ALTER TABLE "{schema}"."{table_name}"
                    ALTER COLUMN "{column}" TYPE {expected_type} USING "{column}"::{expected_type};;
                '''

            inject_sql(alter_query, f'ALTER {column} TYPE TO {expected_type} ON "{schema}"."{table_name}"')
            logging.info(f"Successfully altered {column} to {expected_type}")

    except Exception as e:
        logging.warning(f"Could not verify/fix column type for {column}: {e}")


def create_new_columns(table_name, schema, columns):
    """Create new columns with intelligent type detection for dates."""
    drop_all_null_table_columns(table_name, schema)

    for column, col_type in columns:
        # Pass column name and table name for intelligent date detection
        expected_sql_type = get_expected_sql_type(col_type, column_name=column, table_name=table_name)

        if not column_exists(schema, table_name, column):
            # Column doesn't exist - create it
            alter_query = f'ALTER TABLE "{schema}"."{table_name}" ADD COLUMN IF NOT EXISTS "{column}" {expected_sql_type};;'
            inject_sql(alter_query, f'ADD {column} ON  "{schema}"."{table_name}"')
            logging.info(f"Created column {column} as {expected_sql_type} in {schema}.{table_name}")
        else:
            # Column exists - verify and fix type if needed
            verify_and_fix_column_type(table_name, schema, column, expected_sql_type)


def column_exists(schema, table_name,column_name):

    query = f''' SELECT EXISTS (
                SELECT column_name FROM information_schema.columns 
                WHERE  table_schema = '{schema}'
                AND    table_name   = '{table_name}'
                AND column_name = '{column_name}'
                );;'''
    query_result = inject_sql_with_return(query)
    if len(query_result) >0:
        result = query_result[0]
        if result:
            return result[0]
        else:
            return False
        
def run_query_and_return_df(query) -> pd.DataFrame:
    """Execute query and return results as pandas DataFrame."""
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")

    try:
        if not isinstance(query, str):
            logging.warning(f"Query is of type {type(query)}, converting to string")
            query = str(query)
        # Use connect() for read operations
        started = time.perf_counter()
        with engine.connect() as conn:  # type: ignore[union-attr]
            df = pd.read_sql_query(text(query), conn)
        profiler.observe(
            "run_query_and_return_df", "dataframe query", query, time.perf_counter() - started,
            rows=len(df), explain_runner=_run_explain,
        )
        return df
    except Exception as ex:
        logging.error(f"Error in run_query_and_return_df: {formatError(ex)}")
        logging.error(f"Query that caused error: {_redact_sql_for_log(query)}")
        return pd.DataFrame()


def validate_sql_dataframe_columns(df: pd.DataFrame, context: str):
    """Fail before SQL generation if a dataframe cannot map 1:1 to SQL columns."""
    duplicate_mask = df.columns.duplicated(keep=False)
    if duplicate_mask.any():
        duplicates = list(dict.fromkeys(df.columns[duplicate_mask].tolist()))
        raise ValueError(
            f"Duplicate dataframe columns for {context}: {duplicates}. "
            "SQL generation requires one value per unique target column."
        )


def assert_sql_value_alignment(context: str, columns, values):
    """Ensure generated SQL values cannot frame-shift against their target columns."""
    if len(columns) != len(values):
        raise ValueError(
            f"SQL column/value mismatch in {context}: "
            f"{len(columns)} target columns but {len(values)} values. "
            f"First columns: {list(columns)[:10]}"
        )


def generate_upsert_queries_and_create_table(table_name: str, df: pd.DataFrame):
    """Generate and execute UPSERT queries with automatic table/column creation and intelligent type detection."""
    if not engine or not sql or not PSYCOPG2_AVAILABLE:
        raise RuntimeError("Database engine and psycopg2 not initialized")

    if df.empty:
        return

    validate_sql_dataframe_columns(df, table_name)

    df = limit_key_length(df, CONFIDENTIAL_HASHED_KEYS)

    schema = 'derived'

    # Helper function to get column type
    def get_column_type(col_name: str) -> str:
        """Get PostgreSQL type for a column based on dtype and name."""
        dtype = str(df[col_name].dtype)
        return get_expected_sql_type(dtype, column_name=col_name, table_name=table_name)

    # Get raw psycopg2 connection for complex operations with psycopg2.sql
    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            # Step 1: Check if table exists
            cur.execute(
                sql.SQL("SELECT to_regclass(%s)"),
                [f"{schema}.{table_name}"]
            )
            result = cur.fetchone()
            if result[0] is None:
                # Create table with intelligent type detection for each column
                create_col_defs = []
                for col in df.columns:
                    col_type = get_column_type(col)
                    create_col_defs.append(f'"{col}" {col_type}')

                create_cols = ', '.join(create_col_defs)
                create_query = sql.SQL("CREATE TABLE {}.{} ({})").format(
                    sql.Identifier(schema),
                    sql.Identifier(table_name),
                    sql.SQL(create_cols)
                )
                cur.execute(create_query)
                logging.info(f"Created table {schema}.{table_name} with intelligent type detection")

                # Add unique constraint
                constraint_name = f"{table_name}_uid_form_created_facility_review_uq"
                constraint_query = sql.SQL("""
                        ALTER TABLE {schema}.{table}
                        ADD CONSTRAINT {constraint}
                        UNIQUE (uid, form_id, created_at, facility, review_number);
                    """).format(
                        schema=sql.Identifier(schema),
                        table=sql.Identifier(table_name),
                        constraint=sql.Identifier(constraint_name)
                    )
                cur.execute(constraint_query)

            # Step 2: Ensure all columns exist with intelligent type detection
            cur.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
            """, (schema, table_name))
            existing_cols = {row[0] for row in cur.fetchall()}

            # Widen legacy 32-bit INTEGER columns that now receive integers outside
            # the int4 range (fixes "integer out of range" on upsert).
            cur.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                  AND data_type IN ('integer', 'smallint')
            """, (schema, table_name))
            for (int_col,) in cur.fetchall():
                if int_col not in df.columns:
                    continue
                numeric = pd.to_numeric(df[int_col], errors='coerce')
                if numeric.notna().any() and (numeric.abs() > 2147483647).any():
                    cur.execute(sql.SQL("ALTER TABLE {}.{} ALTER COLUMN {} TYPE BIGINT").format(
                        sql.Identifier(schema), sql.Identifier(table_name), sql.Identifier(int_col)))
                    logging.info(f"Widened {schema}.{table_name}.{int_col} to BIGINT")

            for col in df.columns:
                if col not in existing_cols:
                    col_type = get_column_type(col)
                    alter_query = sql.SQL(
                        "ALTER TABLE {}.{} ADD COLUMN {} {} DEFAULT NULL"
                    ).format(
                        sql.Identifier(schema),
                        sql.Identifier(table_name),
                        sql.Identifier(col),
                        sql.SQL(col_type)
                    )
                    cur.execute(alter_query)
                    logging.info(f"Added column {col} as {col_type} to {schema}.{table_name}")

            # Step 3: Generate and execute UPSERTs
            for _, row in df.iterrows():
                columns = list(row.index)
                values = []
                for col in columns:
                    val = row[col]
                    # Use explicit scalar check to avoid Series[bool] type issues
                    if val is None or val is pd.NA or (isinstance(val, float) and np.isnan(val)):
                        values.append(None)
                    else:
                        values.append(val)
                assert_sql_value_alignment(
                    f"UPSERT {schema}.{table_name}",
                    columns,
                    values,
                )

                update_cols = [
                    col for col in columns
                    if col not in ["uid", "form_id", "created_at", "facility", "review_number"]
                ]

                insert_query = sql.SQL("""
                    INSERT INTO {}.{} ({})
                    VALUES ({})
                    ON CONFLICT (uid, form_id, created_at, facility, review_number)
                    DO UPDATE SET {}
                """).format(
                    sql.Identifier(schema),
                    sql.Identifier(table_name),
                    sql.SQL(', ').join(map(sql.Identifier, columns)),
                    sql.SQL(', ').join(sql.Placeholder() for _ in columns),
                    sql.SQL(', ').join([
                        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(col), sql.Identifier(col))
                        for col in update_cols
                    ])
                )

                cur.execute(insert_query, values)

            raw_conn.commit()  # type: ignore[union-attr]
        except Exception:
            raw_conn.rollback()  # type: ignore[union-attr]
            raise
        finally:
            cur.close()
    except Exception as ex:
        logging.error(f"Error upserting into '{schema}.{table_name}': {ex}")
        raise
    finally:
        raw_conn.close()  # type: ignore[union-attr]


def generateAndRunUpdateQuery(table: str, df: pd.DataFrame,disharge:bool=False):
    """Optimized bulk update using PostgreSQL UPDATE FROM VALUES syntax, 
    with handling for boolean and numeric types."""
    try:
        if table is None or df is None or df.empty:
            return

        validate_sql_dataframe_columns(df, table)

        # OPTIMIZATION 1: Batch fetch all column types in a single query
        column_types = {}
        existing_columns = set()
        if not df.columns.empty:
            # Extract table name from parameter (handles both "schema.table" and "table" formats)
            if '.' in table:
                schema, table_name = table.rsplit('.', 1)
                # Remove quotes if present
                table_name = table_name.strip('"')
            else:
                schema = 'derived'
                table_name = table.strip('"')

            columns_list = "','".join(df.columns)
            batch_type_query = f"""
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = '{schema}'
                AND table_name = '{table_name}'
                AND column_name IN ('{columns_list}')
            """
            results = inject_sql_with_return(batch_type_query)
            column_types = {row[0]: row[1] for row in results} if results else {}
            existing_columns = set(column_types.keys())

        # Columns that no longer exist on the target (e.g. dropped as all-null
        # earlier in the same run) cannot be updated: referencing them fails the
        # whole statement with UndefinedColumn. Skip them, keeping the key columns.
        key_columns = {'uid', 'facility', 'unique_key', 'unique_key_dis', 'facility_dis'}
        missing_columns = [
            col for col in df.columns
            if col not in existing_columns and col not in key_columns
        ]
        if missing_columns:
            logging.warning(
                "Skipping %s column(s) not present in %s during update: %s",
                len(missing_columns), table, missing_columns[:20],
            )
            df = df.drop(columns=missing_columns)
            if not [c for c in df.columns if c not in key_columns]:
                return

        # Add 'unknown' for columns not found in table
        for col in df.columns:
            if col not in column_types:
                column_types[col] = 'unknown'
        # Use a direct DB check to avoid referencing columns that don't exist
        has_unique_key_dis = (
            'unique_key_dis' in df.columns
            and column_exists(schema, table_name, 'unique_key_dis')
        )

        # Boolean mapping
        bool_map = {
            'y': True, 'yes': True, 'true': True, '1': True, True: True,
            'n': False, 'no': False, 'false': False, '0': False, False: False
        }

        # OPTIMIZATION 2: Use PostgreSQL UPDATE...FROM VALUES for bulk updates
        values_rows = []
        for _, row in df.iterrows():
            row_values = []

            # Always include WHERE clause columns first
            uid_val = escape_special_characters(str(row['uid']))
            facility_val = escape_special_characters(str(row['facility']))
            unique_key_val = escape_special_characters(str(row['unique_key']))
            unique_key_val_alternative = None
            if has_unique_key_dis:
                unique_key_val_alternative = escape_special_characters(str(row['unique_key_dis']))

            row_values.append(f"'{uid_val}'")
            row_values.append(f"'{facility_val}'")
            row_values.append(f"'{unique_key_val}'")
            if unique_key_val_alternative is not None:
                row_values.append(f"'{unique_key_val_alternative}'")

            # Add update columns
            for col in df.columns:
                if col in ['uid', 'facility', 'unique_key','unique_key_dis','facility_dis']:
                    continue

                val = row[col]
                col_type = column_types.get(col, 'unknown').lower()

                # NULL handling (universal)
                if pd.isna(val) or str(val).strip().lower() in {'nat', 'none', 'nan', '<na>', ''}:
                    row_values.append("NULL")
                    continue

                #  Boolean handling
                if 'bool' in col_type:
                    val_str = str(val).strip().lower()
                    mapped = bool_map.get(val_str, None)
                    if mapped is None:
                        # Try direct type check fallback
                        mapped = bool_map.get(val, None)
                    if mapped is None:
                        row_values.append("NULL")
                    else:
                        row_values.append('TRUE' if mapped else 'FALSE')
                    continue

                # Numeric handling
                elif any(t in col_type for t in ['int', 'numeric', 'double', 'real', 'float', 'decimal']):
                    try:
                        num_val = float(val)
                        if np.isnan(num_val):
                            row_values.append("NULL")
                        else:
                            row_values.append(str(num_val))
                    except Exception:
                        row_values.append("NULL")
                    continue

                # timestamp/date handling
                elif 'timestamp' in col_type or 'date' in col_type:
                    if isinstance(val, (datetime, pd.Timestamp)):
                        row_values.append(f"'{val.strftime('%Y-%m-%d %H:%M:%S')}'")
                    elif isinstance(val, str):
                        try:
                            parsed_date = pd.to_datetime(val, errors='coerce')
                            if pd.notna(parsed_date):
                                row_values.append(f"'{parsed_date.strftime('%Y-%m-%d %H:%M:%S')}'")
                            else:
                                row_values.append("NULL")
                        except Exception:
                            row_values.append("NULL")
                    else:
                        row_values.append("NULL")
                    continue

                # Existing text/unknown handling
                elif col_type == 'text' or col_type == 'unknown':
                    row_values.append(f"'{escape_special_characters(str(val))}'")
                    continue

                # Default fallback
                else:
                    row_values.append(f"'{escape_special_characters(str(val))}'")

            expected_value_columns = ['uid', 'facility', 'unique_key']
            if has_unique_key_dis:
                expected_value_columns.append('unique_key_dis')
            expected_value_columns.extend([
                col for col in df.columns
                if col not in ['uid', 'facility', 'unique_key', 'unique_key_dis', 'facility_dis']
            ])
            assert_sql_value_alignment(
                f"BULK UPDATE {table}",
                expected_value_columns,
                row_values,
            )
            values_rows.append(f"({', '.join(row_values)})")

        if not values_rows:
            return

        # Build SET clause for all columns except WHERE clause columns
        update_cols = [
            col for col in df.columns
            if col not in ['uid', 'facility', 'unique_key', 'unique_key_dis', 'facility_dis']
        ]

        set_clauses = []
        for col in update_cols:
            col_type = column_types.get(col, 'unknown').lower()
            if 'timestamp' in col_type or 'date' in col_type:
                set_clauses.append(f'"{col}" = v."{col}"::TIMESTAMP')
            elif 'bool' in col_type:
                set_clauses.append(f'"{col}" = v."{col}"::BOOLEAN')
            elif any(t in col_type for t in ['int', 'numeric', 'double', 'real', 'float', 'decimal']):
                set_clauses.append(f'"{col}" = v."{col}"::NUMERIC')
            else:
                set_clauses.append(f'"{col}" = v."{col}"')

        value_columns = ['uid', 'facility', 'unique_key']
        if has_unique_key_dis:
            value_columns.append('unique_key_dis')
        value_columns.extend(update_cols)
        columns_str = ', '.join([f'"{col}"' for col in value_columns])

        match_clauses = [
            '(t."unique_key" IS NOT NULL AND t."unique_key" = v."unique_key")'
        ]
        if has_unique_key_dis:
            match_clauses.append(
                '(t."unique_key_dis" IS NOT NULL AND v."unique_key_dis" IS NOT NULL '
                'AND t."unique_key_dis" = v."unique_key_dis")'
            )

        def update_query(rows):
            return f"""
                UPDATE {table} AS t
                SET {', '.join(set_clauses)}
                FROM (VALUES {', '.join(rows)}) AS v({columns_str})
                WHERE t.uid = v.uid
                AND t.facility = v.facility
                AND ({' OR '.join(match_clauses)});;
            """

        written_rows = 0
        failed_rows = 0
        row_ids = df['uid'].tolist()
        for start in range(0, len(values_rows), 1000):
            written, failed = execute_rows_with_fallback(
                values_rows[start:start + 1000], update_query,
                f'BULK UPDATE {table}', row_ids[start:start + 1000],
            )
            written_rows += written
            failed_rows += failed
        logging.info('Updated %s row(s) in %s; %s row(s) failed', written_rows, table, failed_rows)
        if failed_rows:
            raise RuntimeError(f'{failed_rows} row(s) failed updating {table}')

    except Exception as ex:
        logging.error("!!! An error occurred whilst JOINING DATA THAT WAS UNJOINED")
        logging.error(formatError(ex))
        raise

def is_date_prefix(s):
    if not isinstance(s, str):
        return False
    if re.match(r'^\d{4}-\d{2}-\d{2}.*', s):
        return True
        
    # Check for textual month format (DD Mon, YYYY)
    if re.match(r'^\d{1,2}\s+[A-Za-z]{3,},\s*\d{4}.*', s):
        try:
            # Try parsing to validate it's a real date
            datetime.strptime(s[:12], '%d %b, %Y')  # First 12 chars should be enough
            return True
        except ValueError:
            return False
            
    return False

def transform_dataframe_with_field_info(df, table_name):
    """
    Transform dataframe using field info for data type conversion and label correction.

    Args:
        df: DataFrame to transform
        table_name: Script name to load field info from

    Returns:
        Transformed DataFrame
    """

    # Load field info using table_name as script
    from data_pipeline.pipelines.data_engineering.utils.field_info import (
        get_script_field_schemas,
        load_json_for_comparison,
    )

    schema = load_json_for_comparison(table_name)
    if not schema:
        logging.info(f"No field info found for {table_name}, skipping transformation")
        return df

    # Create field lookup
    if isinstance(schema, list):
        field_info = {f['key']: f for f in schema}
    elif isinstance(schema, dict):
        script_schemas = get_script_field_schemas(schema)
        first_value = next(iter(script_schemas.values()), None)
        if isinstance(first_value, dict) and 'key' not in first_value:
            field_info = first_value
        else:
            field_info = script_schemas
    else:
        logging.info(f"Unexpected field info format for {table_name}, skipping transformation")
        return df

    # Create a copy for transformation
    transformed_df = df.copy()

    # ====================
    # 0. DROP CONFIDENTIAL cOLUMNS
    # ====================
    confidential_cols = [c for c in transformed_df.columns if field_info.get(c.split('.')[0], {}).get('confidential')]
    logging.info("IDENTIFIED CONFIDENTIAL COLUMNS ARE:-- %s", confidential_cols)
    transformed_df = transformed_df.drop(columns=confidential_cols, errors='ignore')
    
    # Columns to exclude from transformation
    exclude_cols = ['transformed', 'unique_key', 'uid']

    for value_col in [col for col in df.columns if col.endswith('.value')]:
        base_key = value_col[:-6]
        label_col = f"{base_key}.label"

        # Skip excluded columns
        if base_key in exclude_cols:
            continue

        # Skip if field not in schema
        if base_key not in field_info:
            continue

        # Skip if value column doesn't exist (defensive check)
        if value_col not in transformed_df.columns:
            continue

        try:
            field = field_info[base_key]
            data_type = field.get('dataType', field.get('type', ''))
            options = field.get('options', [])

            # ====================
            # 1. DATA TYPE CONVERSION
            # ====================

            # Convert dates
            if data_type in ['datetime', 'timestamp', 'date']:
                for idx in transformed_df.index:
                    val = transformed_df.at[idx, value_col]
                    if pd.notna(val) and str(val).strip() not in ['', 'NaT', 'None', 'nan']:
                        # Try multiple date conversion methods
                        converted = None
                        try:
                            # Method 1: pandas to_datetime
                            converted = pd.to_datetime(val, errors='coerce')
                        except:
                            pass

                        if pd.isna(converted):
                            try:
                                # Method 2: Try with different date formats
                                converted = pd.to_datetime(str(val).strip(), errors='coerce')
                            except:
                                pass

                        if pd.notna(converted):
                            transformed_df.at[idx, value_col] = converted
                        else:
                            # Set to None if conversion fails
                            transformed_df.at[idx, value_col] = None

            # Convert numbers
            elif data_type in ['number', 'integer', 'float', 'timer']:
                for idx in transformed_df.index:
                    val = transformed_df.at[idx, value_col]
                    if pd.notna(val) and str(val).strip() not in ['', 'NaT', 'None', 'nan']:
                        try:
                            # Try to convert to numeric
                            converted = pd.to_numeric(val, errors='coerce')
                            if pd.notna(converted):
                                transformed_df.at[idx, value_col] = converted
                            else:
                                transformed_df.at[idx, value_col] = None
                        except:
                            transformed_df.at[idx, value_col] = None

            # Handle booleans - maintain values, check against options
            elif data_type in ['boolean', 'yesno']:
                if options:
                    # Get valid values from options
                    valid_values = [str(opt.get('value', '')).strip() for opt in options]
                    for idx in transformed_df.index:
                        val = transformed_df.at[idx, value_col]
                        if pd.notna(val):
                            val_str = str(val).strip()
                            # Keep value if it's in valid options
                            if val_str not in valid_values:
                                # Try case-insensitive match
                                matched = False
                                for valid_val in valid_values:
                                    if val_str.lower() == valid_val.lower():
                                        transformed_df.at[idx, value_col] = valid_val
                                        matched = True
                                        break
                                if not matched:
                                    transformed_df.at[idx, value_col] = None

            # ====================
            # 2. LABEL CORRECTION
            # ====================

            # Only proceed if label column exists AND options are available
            if label_col in transformed_df.columns and options and len(options) > 0:
                try:
                    # Build value to label mapping
                    value_to_label = {str(opt.get('value', '')).strip(): str(opt.get('valueLabel', '')).strip()
                                    for opt in options if opt.get('value') is not None}

                    # Skip if no valid mappings
                    if not value_to_label:
                        continue

                    field_type = field.get('type', '')

                    # Fix inverted values first (where value and label are swapped)
                    inverted_mask = (
                        transformed_df[value_col].isin(value_to_label.values()) &
                        transformed_df[label_col].isin(value_to_label.keys())
                    )
                    if inverted_mask.any():
                        # Swap value and label
                        temp_values = transformed_df.loc[inverted_mask, value_col].copy()
                        transformed_df.loc[inverted_mask, value_col] = transformed_df.loc[inverted_mask, label_col]
                        transformed_df.loc[inverted_mask, label_col] = temp_values

                    # Set label to None where value is None
                    null_mask = transformed_df[value_col].isna()
                    transformed_df.loc[null_mask, label_col] = None

                    # Fix labels based on values
                    non_null_mask = transformed_df[value_col].notna()
                    if non_null_mask.any():
                        if field_type in ('multi_select', 'checklist'):
                            # Handle multi-select fields
                            transformed_df.loc[non_null_mask, label_col] = transformed_df.loc[non_null_mask, value_col].apply(
                                lambda x: ','.join([
                                    value_to_label.get(v.strip(), v.strip())
                                    for v in str(x).split(',') if v.strip()
                                ]) if pd.notna(x) else None
                            )
                        else:
                            # Single select fields
                            for idx in transformed_df[non_null_mask].index:
                                val_str = str(transformed_df.at[idx, value_col]).strip()
                                if val_str in value_to_label:
                                    transformed_df.at[idx, label_col] = value_to_label[val_str]
                except KeyError as e:
                    # Log and skip if column doesn't exist
                    logging.warning(f"Column not found during label correction for {base_key}: {str(e)}")
                    continue
                except Exception as e:
                    # Log other errors but continue processing
                    logging.warning(f"Error during label correction for {base_key}: {str(e)}")
                    continue

        except KeyError as e:
            # Column doesn't exist - skip this field entirely
            logging.warning(f"Column not found for {base_key}: {str(e)}")
            continue
        except Exception as e:
            # Any other error - log and continue
            logging.warning(f"Error processing field {base_key}: {str(e)}")
            continue

    # Mark as transformed
    transformed_df['transformed'] = True

    return transformed_df


def generate_postgres_insert(df, schema, table_name):
    """Optimized bulk insert with field-info-based data transformation.

    IMPORTANT: Column order is preserved to ensure data integrity.
    The INSERT statement columns and values are built in the same order from df.columns.
    """
    # Make a copy to avoid modifying the original dataframe
    df = df.copy()

    # STEP 1: Transform data using field info
    try:
        df = transform_dataframe_with_field_info(df, table_name)
    except Exception as e:
        logging.warning(f"Field info transformation failed for {table_name}: {str(e)}, proceeding without transformation")
        if 'transformed' not in df.columns:
            df['transformed'] = False

    # OPTIMIZATION 1: Vectorized filtering of invalid rows
    # Filter out rows with invalid uid or unique_key
    if 'uid' in df.columns:
        df = df[df['uid'].notna()]
        df = df[~df['uid'].astype(str).str.strip().str.lower().isin(['null', 'nan', 'nat', '<na>', ''])]

    if 'unique_key' in df.columns:
        df = df[df['unique_key'].notna()]
        df = df[~df['unique_key'].astype(str).str.strip().str.lower().isin(['null', 'nan', 'nat', '<na>', ''])]

    if df.empty:
        return

    df, _ = drop_all_null_dataframe_columns(
        df,
        f"{schema}.{table_name} insert",
    )
    if df.empty:
        logging.info("No non-null columns to insert into %s.%s", schema, table_name)
        return

    validate_sql_dataframe_columns(df, f"{schema}.{table_name}")

    logging.info("::::::::---ADMISSION DATA FRAME IS NOT NULL")

    # OPTIMIZATION 2: Build column list and ensure consistent ordering
    # Store the exact column order that will be used for both column names and values
    valid_columns = list(df.columns)
    columns_str = ', '.join([f'"{col}"' for col in valid_columns])

    logging.info(f"Inserting into {schema}.{table_name} with {len(valid_columns)} columns: {', '.join(valid_columns[:5])}..." if len(valid_columns) > 5 else f"Inserting with columns: {', '.join(valid_columns)}")

    # Verify table structure matches dataframe columns and create missing columns dynamically
    try:
        table_cols = get_table_column_names(table_name, schema)
        table_col_names = [col[0] for col in table_cols] if table_cols else []
        missing_in_table = set(valid_columns) - set(table_col_names)
        missing_in_df = set(table_col_names) - set(valid_columns)

        if missing_in_table:
            logging.warning(f"DataFrame has {len(missing_in_table)} columns not in table: {missing_in_table}")
            logging.info(f"Creating missing columns dynamically for table {schema}.{table_name}")
            # Create missing columns dynamically
            column_pairs = [(col, str(df[col].dtype)) for col in missing_in_table]
            if column_pairs:
                create_new_columns(table_name, schema, column_pairs)
                logging.info(f"Successfully created {len(column_pairs)} missing columns")
        if missing_in_df:
            logging.warning(f"Table has extra columns not in DataFrame: {missing_in_df}")
    except Exception as e:
        logging.warning(f"Could not verify/update table structure: {e}")

    # Fetch column types before building values so inserts can respect the
    # actual destination types instead of inferring from the raw values.
    # Get column types to detect potential type mismatches
    column_types = {}
    try:
        table_cols_with_types = get_table_columns(table_name, schema)
        column_types = {col[0]: col[1] for col in table_cols_with_types} if table_cols_with_types else {}
    except Exception as e:
        logging.warning(f"Could not fetch column types for insert preparation: {e}")

    # Build values rows - MUST iterate in the same order as valid_columns
    values_rows = []
    for idx in df.index:
        row_values = []
        # Iterate through columns in the EXACT same order as valid_columns
        for col in valid_columns:
            val = df.at[idx, col]
            row_values.append(format_insert_value_for_column(val, col, column_types.get(col, '')))

        assert_sql_value_alignment(
            f"INSERT {schema}.{table_name} row {idx}",
            valid_columns,
            row_values,
        )
        if row_values:
            values_rows.append(f"({', '.join(row_values)})")

    if not values_rows:
        return

    # A bad value in one row must not roll back every valid row in its batch.
    batch_size = 1000
    written_rows = 0
    failed_rows = 0
    row_ids = df['uid'].tolist() if 'uid' in df.columns else None
    for i in range(0, len(values_rows), batch_size):
        batch = values_rows[i:i + batch_size]
        written, failed = execute_rows_with_fallback(
            batch,
            lambda subset: f'INSERT INTO {schema}."{table_name}" ({columns_str}) VALUES\n{", ".join(subset)};;',
            f'INSERTING BATCH {i//batch_size + 1} INTO {table_name}',
            row_ids[i:i + batch_size] if row_ids is not None else None,
        )
        written_rows += written
        failed_rows += failed

    logging.info('Inserted %s row(s) into %s.%s; %s row(s) failed',
                 written_rows, schema, table_name, failed_rows)
    if failed_rows:
        logging.error('%s row(s) were not inserted into %s.%s; remaining table processing will continue',
                      failed_rows, schema, table_name)
    return failed_rows



def clean_datetime_string(s:str):
    try:
        dt = pd.to_datetime(s, errors='coerce')
        if pd.isna(dt):
            return s  # or return None

        # Handle timezone-aware datetime by converting to naive
        if hasattr(dt, 'tz') and dt.tz is not None:
            dt = dt.tz_localize(None)

        # If time component is zero or missing
        if dt.time() == pd.Timestamp.min.time():
            return dt.strftime('%Y-%m-%d')

        return dt.strftime('%Y-%m-%d %H:%M:%S')

    except Exception:
        return s


def is_nullish_value(val) -> bool:
    """Return True for pandas/Python null-like scalar values."""
    if isinstance(val, (list, dict)):
        return False
    try:
        if pd.isna(val):
            return True
    except (TypeError, ValueError):
        pass
    return str(val) in {'NaT', 'None', 'nan', '', '<NA>'}


def format_insert_value_for_column(val, col: str, col_type: str = '') -> str:
    """Format a dataframe value as a SQL literal compatible with the target column."""
    if is_nullish_value(val):
        return "NULL"

    col_type_lower = (col_type or '').lower()

    if col == 'unique_key' or col == 'unique_key_dis':
        return f"'{escape_special_characters(str(val))}'"

    if isinstance(val, (list, dict)):
        json_val = json.dumps(val)
        return f"'{escape_special_characters(json_val)}'"

    if 'double precision' in col_type_lower or 'numeric' in col_type_lower or 'real' in col_type_lower:
        numeric_val = pd.to_numeric(val, errors='coerce')
        return "NULL" if pd.isna(numeric_val) else str(float(numeric_val))

    if col_type_lower in {'integer', 'bigint', 'smallint'}:
        numeric_val = pd.to_numeric(val, errors='coerce')
        return "NULL" if pd.isna(numeric_val) else str(int(numeric_val))

    if 'bool' in col_type_lower:
        if isinstance(val, bool):
            return 'TRUE' if val else 'FALSE'
        val_str = str(val).strip().lower()
        if val_str in {'true', 't', 'yes', 'y', '1'}:
            return 'TRUE'
        if val_str in {'false', 'f', 'no', 'n', '0'}:
            return 'FALSE'
        return "NULL"

    if 'timestamp' in col_type_lower or col_type_lower == 'date':
        converted = clean_datetime_string(str(val))
        return "NULL" if converted in {'NaT', 'None', 'nan', '', '<NA>'} else f"'{escape_special_characters(converted)}'"

    if isinstance(val, (pd.Timestamp, pd.Timedelta)):
        if isinstance(val, pd.Timestamp) and val.tz is not None:
            val = val.tz_localize(None)
        converted = clean_datetime_string(str(val))
        return "NULL" if converted in {'NaT', 'None', 'nan', '', '<NA>'} else f"'{escape_special_characters(converted)}'"

    if is_date_prefix(str(val)) and col != 'unique_key':
        converted_date_like = clean_datetime_string(str(val))
        return "NULL" if converted_date_like in {'NaT', 'None', 'nan', '', '<NA>'} else f"'{escape_special_characters(converted_date_like)}'"

    if isinstance(val, str):
        return f"'{escape_special_characters(val)}'"

    return str(val)


def is_effectively_na(val):
    try:
        return pd.isna(val).any() 
    except AttributeError:
        return pd.isna(val) 
    
def format_value(col, value, col_type):
    if len(col)<=1:
        return None
    if str(value) in {'NaT', 'None', 'nan','<NA>'}:
        return f"\"{col}\" = NULL"
    
    col_type_lower = col_type.lower()
    
    if 'timestamp' in col_type_lower:
        try:
           
            if isinstance(value, (datetime, pd.Timestamp)):
                return f"\"{col}\" = '{value.strftime('%Y-%m-%d %H:%M:%S')}'"

            elif isinstance(value, str):
                clean_value = value.strip().rstrip(",")  # Remove trailing commas

                try:
                    dt = pd.to_datetime(clean_value, errors='raise')
                    return f"\"{col}\" = '{dt.strftime('%Y-%m-%d %H:%M:%S')}'"
                except ValueError:
                    timestamp_pattern = re.compile(
                        r'^('
                        r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}'                       
                        r'(?:\.\d+)?'                                                   
                        r'(?:Z|[+-]\d{2}:?\d{2})?'                                       
                        r'|'                                                             
                        r'\d{1,2}[ -](?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*[ ,]*\d{4}' 
                        r'|'                                                             
                        r'\d{1,2}[/-]\d{1,2}[/-]\d{4}'                                  
                        r')$',
                        re.IGNORECASE
                            )

                    if re.fullmatch(timestamp_pattern, clean_value):
                        if '.' in clean_value:
                            clean_value = clean_value.split('.')[0]
                        clean_value = clean_value.replace('T', ' ')
                        return f"\"{col}\" = '{clean_value}'"
                    logging.error(f"Unrecognized timestamp format for column '{col}' (value redacted, len={len(str(value))})")
                    return f"\"{col}\" = NULL"

            else:
                return f"\"{col}\" = NULL"

        except Exception:
            logging.info(f"Failed to parse timestamp for column '{col}' (value redacted, len={len(str(value))})")
            return f"\"{col}\" = NULL"
            
    elif 'date' in col_type_lower:
        try:
            if isinstance(value, (date, pd.Timestamp)):
                return f"\"{col}\" = '{value.strftime('%Y-%m-%d')}'"
            elif isinstance(value, str):
                try:
                    dt = pd.to_datetime(value, errors='raise', format='%Y-%m-%d').tz_localize(None)
                    return f"\"{col}\" = '{dt.strftime('%Y-%m-%d')}'"
                except:
                    clean_value = value.split('T')[0].strip()
                    if re.match(r'^\d{4}-\d{2}-\d{2}$', clean_value):
                        return f"\"{col}\" = '{clean_value}'"
                    return f"\"{col}\" = NULL"
            else:
                return f"\"{col}\" = NULL"
        except:
            return f"\"{col}\" = NULL"
            
    elif col_type == 'text' or col_type == 'unknown':
        return f"\"{col}\" = '{escape_special_characters(str(value))}'"
    else:
        return f"\"{col}\" = {value}"
    
def generate_create_insert_sql(df,schema, table_name):
    # Infer PostgreSQL types
    drop_keywords=["babysurname",'surname','firstname','dobtob','column_name','mothcell','dob.value',"dob.label","kinaddress","kincell","kinname","mothersurname"]

    try:
        original_columns = len(df.columns)

        # STEP 1: Filter columns BEFORE any table operations
        # Remove single-character columns
        single_char_cols = [col for col in df.columns if len(col) <= 1]
        if single_char_cols:
            logging.info(f"Removing {len(single_char_cols)} single-character columns: {single_char_cols}")
        df = df[[col for col in df.columns if len(col) > 1]].copy()

        # Remove confidential columns
        columns_to_drop = df.columns[
                df.columns.str.lower().str.contains('|'.join([kw.lower() for kw in drop_keywords]))
            ]
        if len(columns_to_drop) > 0:
            logging.info(f"Removing {len(columns_to_drop)} confidential columns: {list(columns_to_drop)}")
        df = df.drop(columns=columns_to_drop)

        df, _ = drop_all_null_dataframe_columns(
            df,
            f"{schema}.{table_name}",
        )
        if df.empty:
            logging.info("No non-null columns to write for %s.%s", schema, table_name)
            return

        logging.info(f"Column filtering: {original_columns} -> {len(df.columns)} columns for {table_name}")

        df = limit_key_length(df, CONFIDENTIAL_HASHED_KEYS)

        # STEP 2: Add 'transformed' column BEFORE table creation
        df['transformed'] = False

        # STEP 3: Ensure 'transformed' column exists in table (for existing tables from old runs)
        if table_exists(schema,table_name):
            drop_all_null_table_columns(table_name, schema)
            # Check if 'transformed' column exists in the existing table
            if not column_exists(schema, table_name, 'transformed'):
                logging.info(f"Adding missing 'transformed' column to existing table {schema}.{table_name}")
                alter_query = f'ALTER TABLE "{schema}"."{table_name}" ADD COLUMN "transformed" BOOLEAN DEFAULT FALSE;;'
                inject_sql(alter_query, f"ADD transformed TO {table_name}")

        # STEP 4: Create table only if it doesn't exist (using filtered columns INCLUDING 'transformed')
        if not table_exists(schema,table_name):
            create_cols = []
            if("twenty_8_day_follow_up" in table_name):
                df = reorder_dataframe_columns(df,script=table_name)
            if "neolab" in table_name:
                drop_table = f'DROP TABLE IF EXISTS {schema}."{table_name}";;'
                inject_sql(drop_table,f"DROPPING {table_name}")

            # Use intelligent type detection for each column
            for col in df.columns:
                dtype = str(df[col].dtype)
                # Use intelligent type detection with column name and table name
                pg_type = get_expected_sql_type(dtype, column_name=col, table_name=table_name)
                create_cols.append(f'"{col}" {pg_type}')

            create_stmt = f'CREATE TABLE IF NOT EXISTS {schema}."{table_name}" ({",".join(create_cols)});;'

            inject_sql(create_stmt,f"CREATING {table_name}")
            logging.info(f"Created table {schema}.{table_name} with intelligent date type detection")

        # STEP 4: Insert data
        return generate_postgres_insert(df,schema,table_name)
    except Exception as ex:
       logging.error("FAILED TO INSERT %s", formatError(ex))
       raise


def escape_special_characters(input_string): 
    return str(input_string).replace("\\","\\\\").replace("'","")


def table_exists(schema, table_name):
    query = f''' SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE  table_schema = '{schema}'
                AND    table_name   = '{table_name}'
                );'''
    query_result = inject_sql_with_return(query)
    
    if query_result and len(query_result) > 0:
       return query_result[0][0]
    return False
        

def reorder_dataframe_columns(df:pd.DataFrame, script:str):
    """
    Reorders DataFrame columns based on a case-insensitive match with desired_order,
    keeping unmatched columns at the end in their original order.
    
    Parameters:
        df (pd.DataFrame): Input DataFrame
        desired_order (list): List of base column names to match (case-insensitive)
        
    Returns:
        pd.DataFrame: DataFrame with reordered columns
    """
    # Get all DataFrame columns
    df_columns = df.columns.tolist()
    desired_order = columns_order(script)
    # Split columns into: (1) Matches desired order, (2) Others
    ordered_cols = []
    other_cols = []
    
    for col in df_columns:
        # Check if column matches any base in desired_order (case-insensitive)
        col_lower = col.lower()
        match_found = any(
            re.match(rf"^{base.lower()}(\.|$)", col_lower)
            for base in desired_order or []
        )
        
        if match_found:
            ordered_cols.append(col)
        else:
            other_cols.append(col)
    
    # Sort matched columns based on desired_order priority
    def get_sort_key(col_name):
        col_lower = col_name.lower()
        for i, base in enumerate(desired_order or []):
            if re.match(rf"^{base.lower()}(\.|$)", col_lower):
                return (i, col_name)  # Sort first by order priority, then by name
        return (len(desired_order or []), col_name)  # Shouldn't happen for matched cols
    
    ordered_cols_sorted = sorted(ordered_cols, key=get_sort_key)
    
    # Combine columns
    final_columns = ordered_cols_sorted + other_cols
    
    # Return reordered DataFrame
    return df[final_columns]


from collections import defaultdict

def generate_label_fix_updates(filtered_records, table_name: str):
    """Generate batched SQL UPDATE statements with proper quoting for complex column names."""
    if not filtered_records:
        return []

    groups = defaultdict(list)

    for row in filtered_records:
        update_keys = tuple(sorted(k for k in row if k not in ['uid', 'unique_key']))
        groups[update_keys].append(row)

    sql_batches = []

    for update_columns in groups:
        update_cols = list(update_columns)

        # Skip if there are no columns to update (only uid and unique_key present)
        if not update_cols:
            logging.warning(f"Skipping batch with no update columns for table '{table_name}'")
            continue

        value_columns = ['uid', 'unique_key'] + update_cols
        rows = groups[update_columns]
        values = [
            tuple(row.get(col) for col in value_columns)
            for row in rows
        ]

        alias = 'v'

        quoted_update_cols = [f'"{col}"' for col in update_cols]
        quoted_value_columns = [f'"{col}"' for col in value_columns]

        set_clause = ", ".join([
            f'{quoted_update_cols[i]} = {alias}.{quoted_update_cols[i]}'
            for i in range(len(update_cols))
        ])

        columns_str = ", ".join(quoted_value_columns)
        sql = f"""
            UPDATE derived."{table_name}" AS t
            SET {set_clause}
            FROM (
                VALUES %s
            ) AS {alias}({columns_str})
            WHERE t."uid" = {alias}."uid"
              AND t."unique_key" = {alias}."unique_key"
        """

        sql_batches.append((sql.strip(), values))

    return sql_batches


def run_bulky_query(table: str, filtered_records=None):
    """Execute bulk update queries using execute_values for performance."""
    if not engine or not execute_values or not PSYCOPG2_AVAILABLE:
        raise RuntimeError("Database engine and psycopg2 not initialized")

    if filtered_records is None:
        return

    # Convert DataFrame to list of records if needed (defensive check)
    if isinstance(filtered_records, pd.DataFrame):
        if filtered_records.empty:
            return
        filtered_records = filtered_records.to_dict('records')

    # Defensive check: ensure filtered_records is a list
    if not isinstance(filtered_records, list):
        logging.error(f"Error in run_bulky_query: filtered_records should be a list, got {type(filtered_records)}")
        return

    # Handle empty lists
    if not filtered_records:
        return

    # Defensive check: ensure all items in the list are dictionaries
    if not all(isinstance(item, dict) for item in filtered_records):
        logging.error(f"Error in run_bulky_query: filtered_records should contain only dictionaries")
        invalid_items = [type(item) for item in filtered_records if not isinstance(item, dict)]
        logging.error(f"Found invalid item types: {invalid_items}")
        return

    # Get raw psycopg2 connection for execute_values
    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            sql_batches = generate_label_fix_updates(filtered_records, table_name=table)

            for sql_query, values in sql_batches:
                execute_values(cur, sql_query, values)

            raw_conn.commit()  # type: ignore[union-attr]
        except Exception:
            raw_conn.rollback()  # type: ignore[union-attr]
            raise
        finally:
            cur.close()
    except Exception as ex:
        logging.error(f"Error in run_bulky_query for table '{table}': {ex}")
        raise
    finally:
        raw_conn.close()  # type: ignore[union-attr]
    

def columns_order (script: str):
    if "twenty_8_day_follow_up" in script:
        return [
    "Dobtob",
    "Feedasse",
    "CurrCond",
    "FeedAsse",
    "ReasAdmi",
    "ReceWeigKnow",
    "ReceWeig",
    "Anyilln",
    "NameIlln",
    "MediHelp",
    "MediHelpType",
    "MediHelpWher",
    "Hosp",
    "NameHosp",
    "MediGive",
    "MediGiveType",
    "TermPre",
    "PreTermClinAtte",
    "DatePreTermClinAtte",
    "AnySupp",
    "AnySuppType",
    "Day3Chec",
    "Day7Chec",
    "Day7WeigKno",
    "Day7Weig",
    "BabyPass",
    "ReasQuit",
    "OthReasQuit",
    "DatetimeDeath",
    "PlacOfDeat",
    "CauseofDeatKnow",
    "CauseDeath",
    "CauseDeathOther",
    "MediHelp",
    "MediHelpType",
    "MediHelpWher",
    "ReceWeigKnow",
    "ReceWeig",
    "MediGive",
    "MediGIveType",
    "Termpre"
]

def store_field_metadata(table_name: str, merged_data: Dict[str, Dict[str, str]]) -> None:
    """
    Store field metadata for a clean_* table to be used during SQL normalization.

    This metadata is used by normalize_clean_tables.sql to determine which fields
    should have _label columns (only dropdown, single_select_option, period).

    Args:
        table_name: Name of the clean_* table (e.g., 'clean_admissions')
        merged_data: Dictionary {field_key: {'key': key, 'dataType': type}}
    """
    if not engine:
        raise RuntimeError("Database engine not initialized")

    if not merged_data or not isinstance(merged_data, dict):
        logging.warning(f"No valid metadata to store for {table_name}")
        return

    # Create metadata table if it doesn't exist
    create_metadata_table_query = """
        CREATE TABLE IF NOT EXISTS derived.field_metadata (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            data_type TEXT NOT NULL,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (table_name, column_name)
        );;
    """
    inject_sql(create_metadata_table_query, "CREATE field_metadata table")

    # Delete existing metadata for this table
    delete_query = f"DELETE FROM derived.field_metadata WHERE table_name = '{table_name}';;"
    inject_sql(delete_query, f"DELETE old metadata for {table_name}")

    # Build insert values - deduplicate by lowercase column name
    values_dict = {}  # Use dict to automatically handle duplicates
    seen_columns = set()  # Track columns we've already processed

    for key, meta in merged_data.items():
        if not isinstance(meta, dict):
            continue

        # Handle None values for dataType - use empty string as default
        data_type_value = meta.get('dataType', '') or ''
        data_type = data_type_value.lower() if data_type_value else ''
        if not data_type:
            continue

        # Store lowercase column name
        column_name = key.lower() if key else ''
        if not column_name:
            continue

        # Skip if we've already seen this column name (case-insensitive)
        if column_name in seen_columns:
            logging.debug(f"Skipping duplicate column '{key}' (normalized to '{column_name}') for table {table_name}")
            continue

        seen_columns.add(column_name)

        escaped_table = escape_special_characters(table_name)
        escaped_column = escape_special_characters(column_name)
        escaped_type = escape_special_characters(data_type)

        # Use column name as key to ensure uniqueness
        values_dict[column_name] = f"('{escaped_table}', '{escaped_column}', '{escaped_type}', CURRENT_TIMESTAMP)"

    values_rows = list(values_dict.values())

    if not values_rows:
        logging.warning(f"No valid metadata rows to insert for {table_name}")
        return

    # Insert new metadata in batches
    batch_size = 500
    for i in range(0, len(values_rows), batch_size):
        batch = values_rows[i:i + batch_size]
        values_str = ',\n'.join(batch)
        insert_query = f"""
            INSERT INTO derived.field_metadata (table_name, column_name, data_type, updated_at)
            VALUES {values_str};;
        """
        inject_sql(insert_query, f"INSERT metadata batch {i//batch_size + 1} for {table_name}")

    logging.info(f"Stored metadata for {len(values_rows)} fields in {table_name}")


def update_has_admission_to_is_closed(
    table_name: str,
    schema: str = 'derived',
    admissions_incoming_df: Optional[pd.DataFrame] = None
) -> int:
    """
    Update records marked as has_admission to is_closed when a matching discharge is found.

    This function finds records in the database that have:
    - has_admission = True
    - has_discharge = False (or is_closed = False)

    Then checks if there's a matching discharge record in the incoming data and updates
    the database record to set is_closed = True and merge discharge fields.

    Args:
        table_name: Name of the table to update
        schema: Database schema (default: 'derived')
        admissions_incoming_df: Optional DataFrame with incoming discharge data to match against

    Returns:
        Number of records updated
    """
    try:
        if not engine or not text:
            raise RuntimeError("Database engine not initialized")

        # Build query to find records with has_admission but no discharge
        query = f"""
            SELECT uid, facility, unique_key
            FROM {schema}."{table_name}"
            WHERE has_admission = TRUE
            AND (has_discharge = FALSE OR is_closed = FALSE)
            LIMIT 10000
        ;;"""

        df = run_query_and_return_df(query)
        if df.empty:
            logging.info(f"No records to update in {schema}.{table_name} with has_admission and no discharge")
            return 0

        # If incoming admissions data provided, check for matches
        records_to_update = []
        if admissions_incoming_df is not None and not admissions_incoming_df.empty:
            for _, db_record in df.iterrows():
                # Find matching discharge in incoming data
                matching_dis = admissions_incoming_df[
                    (admissions_incoming_df['uid'] == db_record['uid']) &
                    (admissions_incoming_df['facility'] == db_record['facility'])
                ]

                if not matching_dis.empty:
                    # Build update record with discharge data
                    update_record = {'uid': db_record['uid'], 'facility': db_record['facility'],
                                    'unique_key': db_record['unique_key']}
                    # Add discharge fields from matching record
                    dis_record = matching_dis.iloc[0]
                    for col in dis_record.index:
                        if col not in ['uid', 'facility']:
                            update_record[col] = dis_record[col]

                    update_record['has_discharge'] = True
                    update_record['is_closed'] = True
                    records_to_update.append(update_record)

        if records_to_update:
            update_df = pd.DataFrame(records_to_update)
            generateAndRunUpdateQuery(f"{schema}.{table_name}", update_df)
            logging.info(f"Updated {len(records_to_update)} records in {schema}.{table_name} - set is_closed=True with discharge data")
            return len(records_to_update)

        logging.info(f"No matching discharge records found for has_admission records in {schema}.{table_name}")
        return 0

    except Exception as e:
        logging.error(f"Error updating has_admission to is_closed in {schema}.{table_name}: {e}")
        return 0


def update_has_discharge_with_admission(
    table_name: str,
    schema: str = 'derived',
    admissions_incoming_df: Optional[pd.DataFrame] = None
) -> int:
    """
    Update records marked as has_discharge with incoming admission data when a matching admission is found.

    This function finds records in the database that have:
    - has_discharge = True
    - has_admission = False (or is_closed = False)

    Then checks if there's a matching admission record in the incoming data and updates
    the database record to set is_closed = True and merge admission fields.

    Args:
        table_name: Name of the table to update
        schema: Database schema (default: 'derived')
        admissions_incoming_df: Optional DataFrame with incoming admission data to match against

    Returns:
        Number of records updated
    """
    try:
        if not engine or not text:
            raise RuntimeError("Database engine not initialized")

        # Build query to find records with has_discharge but no admission
        query = f"""
            SELECT uid, facility, unique_key
            FROM {schema}."{table_name}"
            WHERE has_discharge = TRUE
            AND (has_admission = FALSE OR is_closed = FALSE)
            LIMIT 10000
        ;;"""

        df = run_query_and_return_df(query)
        if df.empty:
            logging.info(f"No records to update in {schema}.{table_name} with has_discharge and no admission")
            return 0

        # If incoming admissions data provided, check for matches
        records_to_update = []
        if admissions_incoming_df is not None and not admissions_incoming_df.empty:
            for _, db_record in df.iterrows():
                # Find matching admission in incoming data
                matching_adm = admissions_incoming_df[
                    (admissions_incoming_df['uid'] == db_record['uid']) &
                    (admissions_incoming_df['facility'] == db_record['facility'])
                ]

                if not matching_adm.empty:
                    # Build update record with admission data
                    update_record = {'uid': db_record['uid'], 'facility': db_record['facility'],
                                    'unique_key': db_record['unique_key']}
                    # Add admission fields from matching record
                    adm_record = matching_adm.iloc[0]
                    for col in adm_record.index:
                        if col not in ['uid', 'facility']:
                            update_record[col] = adm_record[col]

                    update_record['has_admission'] = True
                    update_record['is_closed'] = True
                    records_to_update.append(update_record)

        if records_to_update:
            update_df = pd.DataFrame(records_to_update)
            generateAndRunUpdateQuery(f"{schema}.{table_name}", update_df)
            logging.info(f"Updated {len(records_to_update)} records in {schema}.{table_name} - set is_closed=True with admission data")
            return len(records_to_update)

        logging.info(f"No matching admission records found for has_discharge records in {schema}.{table_name}")
        return 0

    except Exception as e:
        logging.error(f"Error updating has_discharge with admission in {schema}.{table_name}: {e}")
        return 0


def reconcile_merged_records(
    table_name: str,
    schema: str = 'derived',
    admissions_df: Optional[pd.DataFrame] = None,
    discharges_df: Optional[pd.DataFrame] = None
) -> Dict[str, int]:
    """
    Reconcile merged records by updating database records with incoming data.

    This is a convenience function that performs both:
    1. Update has_admission records to is_closed with matching discharge data
    2. Update has_discharge records to is_closed with matching admission data

    Args:
        table_name: Name of the table to reconcile
        schema: Database schema (default: 'derived')
        admissions_df: DataFrame with incoming admission data
        discharges_df: DataFrame with incoming discharge data

    Returns:
        Dictionary with update counts: {'has_admission_updates': int, 'has_discharge_updates': int}
    """
    results = {}

    try:
        # Update records with has_admission using discharge data
        results['has_admission_updates'] = update_has_admission_to_is_closed(
            table_name, schema, discharges_df
        )

        # Update records with has_discharge using admission data
        results['has_discharge_updates'] = update_has_discharge_with_admission(
            table_name, schema, admissions_df
        )

        total_updates = results['has_admission_updates'] + results['has_discharge_updates']
        logging.info(f"Reconciliation complete for {schema}.{table_name}: {total_updates} total records updated")

        return results

    except Exception as e:
        logging.error(f"Error during reconciliation of {schema}.{table_name}: {e}")
        return {'has_admission_updates': 0, 'has_discharge_updates': 0}
