import sys
from unittest.mock import MagicMock, patch

if not any(arg.startswith("--env=") for arg in sys.argv):
    sys.argv.append("--env=dev")

import pandas as pd

from conf.common import sql_functions
from data_pipeline.pipelines.data_engineering.queries.create_convenience_views_sql import (
    create_convinience_views_query,
)


# --- integer overflow: ints map to BIGINT --------------------------------------

def test_integer_dtypes_map_to_bigint():
    for dtype in ("int64", "int32"):
        assert sql_functions.get_expected_sql_type(dtype, "some_col") == "BIGINT"


def test_other_types_unchanged():
    assert sql_functions.get_expected_sql_type("float64", "c") == "DOUBLE PRECISION"
    assert sql_functions.get_expected_sql_type("object", "c") == "TEXT"


def _run_upsert(existing_int_cols, df):
    cur = MagicMock()
    cur.fetchone.return_value = ("derived.t",)  # table exists
    cur.fetchall.side_effect = [
        [(c,) for c in df.columns],  # existing columns
        [(c,) for c in existing_int_cols],  # legacy 32-bit integer columns
    ]
    conn = MagicMock()
    conn.cursor.return_value = cur
    engine = MagicMock()
    engine.raw_connection.return_value = conn
    with patch.object(sql_functions, "engine", engine), \
            patch.object(sql_functions, "PSYCOPG2_AVAILABLE", True), \
            patch.object(sql_functions, "validate_sql_dataframe_columns"), \
            patch.object(sql_functions, "limit_key_length", side_effect=lambda d, k: d), \
            patch.object(sql_functions, "assert_sql_value_alignment"):
        sql_functions.generate_upsert_queries_and_create_table("t", df)
    return [repr(c.args[0]) for c in cur.execute.call_args_list]


def _frame(value):
    return pd.DataFrame({
        "uid": ["a"], "form_id": ["f"], "created_at": ["2026-01-01"],
        "facility": ["x"], "review_number": [1], "big": [value],
    })


def test_upsert_widens_integer_column_when_values_exceed_int32():
    statements = _run_upsert(["big"], _frame(3_000_000_000))
    assert any("BIGINT" in s and "ALTER" in s for s in statements)


def test_upsert_does_not_widen_when_values_fit_int32():
    statements = _run_upsert(["big"], _frame(5))
    assert not any("BIGINT" in s for s in statements)


# --- convenience views: derived columns guaranteed to exist ---------------------

def test_convenience_views_adds_missing_derived_columns_before_select():
    query = create_convinience_views_query()
    for column in ("TempThermia.value", "AWGroup.value"):
        alter = f'ADD COLUMN IF NOT EXISTS "{column}"'
        assert alter in query
        assert query.index(alter) < query.index("CREATE TABLE derived.summary_joined")


# --- email failure must not block the pipeline ----------------------------------

def test_email_failure_is_logged_and_does_not_block_finalize():
    from data_pipeline.pipelines.data_engineering.data_validation import validate

    with patch.object(validate, "get_status", return_value="running"), \
            patch.object(validate, "get_run_id", return_value="run1"), \
            patch.object(validate, "_is_validation_email_due", return_value=True), \
            patch.object(validate, "_write_validation_summary_logs",
                         return_value={"cat": "log.txt"}), \
            patch.object(validate, "VALIDATION_MAIL_RECEIVERS", {"cat": "key"}), \
            patch.dict(validate.params, {"key": ["a@example.org"]}), \
            patch.object(validate, "send_log_via_email",
                         side_effect=ConnectionRefusedError("[Errno 111]")), \
            patch.object(validate, "_complete_validation_run") as complete, \
            patch.object(validate, "set_status") as set_status, \
            patch.object(validate.logging, "error") as log_error:
        validate.finalize_validation()

    complete.assert_called_once_with("run1", email_sent=False)
    set_status.assert_called_with("done", run_id="run1")
    assert any("Failed to send" in str(c.args[0]) for c in log_error.call_args_list)
