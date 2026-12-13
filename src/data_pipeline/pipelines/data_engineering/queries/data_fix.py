"""
Data Fix Utilities for PostgreSQL Database Maintenance

Available Functions:
--------------------
1. deduplicate_table(table) - Remove duplicate rows
2. drop_confidential_columns(table) - Drop sensitive columns
3. drop_single_letter_columns(table) - Drop all single-letter column names
4. drop_single_letter_columns_all_tables(schema) - Drop single-letter columns from all tables in schema
5. update_mat_age(source, dest) - Fix maternal age values
6. datesfix(source, dest) - Fix null date values
7. date_data_type_fix(table, columns, schema) - Convert columns to TIMESTAMP type
8. count_table_columns(table, schema) - Count active/dropped columns
9. rebuild_table_dry_run(table, schema) - Preview rebuild without executing
10. rebuild_table_to_remove_dropped_columns(table, schema) - Reclaim dropped columns
11. fix_column_limit_error(table, schema, auto_rebuild) - Diagnose/fix 1600 column limit
12. purge_uid_records(uid, ...) - Scan/delete a test UID or NUID across database tables
13. backfill_renamed_keys(table, renames, schema) - Move already-processed data from a renamed key's old columns to its new columns
14. backfill_all_legacy_key_renames(schema) - Run backfill_renamed_keys() for every table in LEGACY_KEY_RENAMES
15. backfill_clean_table_renamed_keys(clean_table, base_table, renames, match_columns, schema) - Repair a clean_* table's lowercase columns from its base table
16. backfill_all_legacy_key_renames_in_clean_tables(schema) - Run backfill_clean_table_renamed_keys() for every table in CLEAN_TABLE_SOURCES
17. fix_discharge_death_date_conflict(table, schema) - Clear a conflicting DateTimeDischarge/DateTimeDeath pair based on NeotreeOutcome
18. fix_all_discharge_death_date_conflicts(schema) - Run fix_discharge_death_date_conflict() for every table in DISCHARGE_DEATH_DATE_CONFLICT_TABLES
19. backfill_hash_confidential_key_columns(table, value_col, label_col, schema) - Shared core: hash a confidential_label_only field's historic value data and null its label, tracked so a fully-migrated column is never rescanned
20. backfill_hash_confidential_key(table, key, schema) - Backfill a script derived table's raw "<key>.value"/"<key>.label" columns
21. backfill_clean_table_hash_confidential_key(clean_table, key, schema) - Backfill a clean_* table's lowercased "<key>"/"<key>_label" columns
22. backfill_all_confidential_hashed_keys(schema) - Run the confidential-hash backfill for every derived and clean_* table/key carrying a CONFIDENTIAL_HASHED_KEYS column
23. backfill_value_changes(table, column, mapping, schema) - Rewrite historic old->new values in one column
24. backfill_all_legacy_value_changes(schema) - Run backfill_value_changes() for every derived and clean_* table/column in LEGACY_VALUE_CHANGES
"""

import logging
from conf.common.sql_functions import (
    engine,
    execute_values,
    hash_confidential_value,
    inject_sql,
    execute_rows_with_fallback,
    inject_sql_procedure,
    inject_sql_with_return,
    text,
    CONFIDENTIAL_HASHED_KEYS,
)
from data_pipeline.constants import KNOWN_TEST_UIDS, SOURCE_UID_CLEANUP_TABLES
from data_pipeline.pipelines.data_engineering.queries.check_table_exists_sql import table_exists
from data_pipeline.pipelines.data_engineering.utils.field_info import get_script_field_schemas, load_json_for_comparison
from data_pipeline.pipelines.data_engineering.utils.key_change import LEGACY_KEY_RENAMES, LEGACY_VALUE_CHANGES
import re


DEFAULT_UID_MATCH_COLUMNS = ("uid", "nuid", "neotree_id", "neotreeid")
DEFAULT_UID_MATCH_SCHEMAS = ("public", "derived", "scratch")
DEFAULT_INCREMENTAL_COLUMNS = ("id", "ingested_at", "updated_at", "created_at")
DEFAULT_JSON_UID_KEYS = (
    "UID",
    "NeoTreeID",
    "NeoTreeIDBC",
    "NUID_BC",
    "NUID_M",
    "NUID_S",
)
UID_CLEANUP_TRACKING_TABLE = "uid_cleanup_scan_tracker"


def _quote_identifier(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def _escape_sql_literal(value: str) -> str:
    return str(value).replace("'", "''")


def _nullable_sql_literal(value) -> str:
    if value is None:
        return "NULL"
    return f"'{_escape_sql_literal(value)}'"


def _build_uid_filter(columns, uid: str) -> str:
    escaped_uid = _escape_sql_literal(uid)
    return " OR ".join(
        f"{_quote_identifier(column)} = '{escaped_uid}'" for column in columns
    )


def _build_json_uid_filter(data_column: str, uid: str) -> str:
    escaped_uid = _escape_sql_literal(uid)
    quoted_data_column = _quote_identifier(data_column)
    json_data_column = f"({quoted_data_column})::jsonb"
    object_entry_matches = " OR ".join(
        f"{json_data_column}->'entries'->'{json_key}'->'values'->'value'->>0 = '{escaped_uid}'"
        for json_key in DEFAULT_JSON_UID_KEYS
    )
    old_format_key_list = ", ".join(
        f"'{_escape_sql_literal(json_key)}'" for json_key in DEFAULT_JSON_UID_KEYS
    )

    return f"""(
        {json_data_column}->>'uid' = '{escaped_uid}'
        OR {object_entry_matches}
        OR EXISTS (
            SELECT 1
            FROM jsonb_array_elements(
                CASE
                    WHEN jsonb_typeof({json_data_column}->'entries') = 'array'
                    THEN {json_data_column}->'entries'
                    ELSE '[]'::jsonb
                END
            ) AS entry
            WHERE entry->>'key' IN ({old_format_key_list})
            AND (
                entry->'values'->0->>'value' = '{escaped_uid}'
                OR entry->'values'->'value'->>0 = '{escaped_uid}'
            )
        )
    )"""


def _get_uid_table_matches(schemas=None, candidate_columns=None):
    schemas = tuple(schemas or DEFAULT_UID_MATCH_SCHEMAS)
    candidate_columns = _normalize_candidate_columns(candidate_columns)

    schema_sql = ", ".join(f"'{_escape_sql_literal(schema)}'" for schema in schemas)
    column_sql = ", ".join(
        f"'{_escape_sql_literal(column.lower())}'" for column in candidate_columns
    )

    query = f"""
        SELECT DISTINCT
            c.table_schema,
            c.table_name,
            c.column_name,
            c.data_type
        FROM information_schema.columns c
        INNER JOIN information_schema.tables t
            ON c.table_schema = t.table_schema
            AND c.table_name = t.table_name
        WHERE t.table_type = 'BASE TABLE'
        AND c.table_schema IN ({schema_sql})
        AND (
            LOWER(c.column_name) IN ({column_sql})
            OR LOWER(c.column_name) = 'data'
            OR LOWER(c.column_name) IN ('id', 'ingested_at', 'updated_at', 'created_at')
        )
        AND NOT (
            c.table_schema = 'scratch'
            AND c.table_name = '{UID_CLEANUP_TRACKING_TABLE}'
        )
        ORDER BY c.table_schema, c.table_name, c.column_name;
    """

    grouped_matches = {}
    for schema_name, table_name, column_name, data_type in inject_sql_with_return(query):
        spec = grouped_matches.setdefault(
            (schema_name, table_name),
            {"columns": [], "json_columns": []},
        )
        if str(column_name).lower() in candidate_columns:
            spec["columns"].append(column_name)
        if (
            str(column_name).lower() == "data"
            and str(data_type).lower() in ("json", "jsonb")
        ):
            spec["json_columns"].append(column_name)
        if str(column_name).lower() in DEFAULT_INCREMENTAL_COLUMNS:
            spec.setdefault("incremental_candidates", []).append(
                {"column_name": column_name, "data_type": data_type}
            )

    return grouped_matches


def _normalize_candidate_columns(candidate_columns=None):
    columns = tuple(candidate_columns or DEFAULT_UID_MATCH_COLUMNS)
    normalized = []
    seen = set()
    for column in ("uid",) + columns:
        lowered = str(column).lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        normalized.append(lowered)
    return tuple(normalized)


def _ensure_uid_cleanup_tracking_table():
    inject_sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS scratch;;
        CREATE TABLE IF NOT EXISTS scratch.{UID_CLEANUP_TRACKING_TABLE} (
            uid TEXT NOT NULL,
            table_schema TEXT NOT NULL,
            table_name TEXT NOT NULL,
            affected_rows INTEGER NOT NULL DEFAULT 0,
            scanned BOOLEAN NOT NULL DEFAULT FALSE,
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            skipped BOOLEAN NOT NULL DEFAULT FALSE,
            last_scanned_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_deleted_at TIMESTAMP NULL,
            incremental_column TEXT NULL,
            last_incremental_value TEXT NULL,
            error_message TEXT NULL,
            PRIMARY KEY (uid, table_schema, table_name)
        );;
        ALTER TABLE scratch.{UID_CLEANUP_TRACKING_TABLE}
            ADD COLUMN IF NOT EXISTS skipped BOOLEAN NOT NULL DEFAULT FALSE;;
        ALTER TABLE scratch.{UID_CLEANUP_TRACKING_TABLE}
            ADD COLUMN IF NOT EXISTS incremental_column TEXT NULL;;
        ALTER TABLE scratch.{UID_CLEANUP_TRACKING_TABLE}
            ADD COLUMN IF NOT EXISTS last_incremental_value TEXT NULL;;
        """,
        "ENSURE UID CLEANUP TRACKING TABLE",
    )


def _record_uid_cleanup_scan(uid: str, table_results, deleted: bool = False):
    if not table_results:
        return

    values = []
    for result in table_results:
        deleted_sql = "TRUE" if deleted else "FALSE"
        deleted_at_sql = "CURRENT_TIMESTAMP" if deleted else "NULL"
        values.append(
            "("
            f"'{_escape_sql_literal(uid)}', "
            f"'{_escape_sql_literal(result['schema'])}', "
            f"'{_escape_sql_literal(result['table'])}', "
            f"{int(result['rows'])}, "
            "TRUE, "
            f"{deleted_sql}, "
            f"{'TRUE' if result.get('skipped') else 'FALSE'}, "
            "CURRENT_TIMESTAMP, "
            f"{deleted_at_sql}, "
            f"{_nullable_sql_literal(result.get('incremental_column'))}, "
            f"{_nullable_sql_literal(result.get('last_incremental_value'))}, "
            "NULL"
            ")"
        )

    inject_sql(
        f"""
        INSERT INTO scratch.{UID_CLEANUP_TRACKING_TABLE} (
            uid,
            table_schema,
            table_name,
            affected_rows,
            scanned,
            deleted,
            skipped,
            last_scanned_at,
            last_deleted_at,
            incremental_column,
            last_incremental_value,
            error_message
        )
        VALUES {", ".join(values)}
        ON CONFLICT (uid, table_schema, table_name)
        DO UPDATE SET
            affected_rows = EXCLUDED.affected_rows,
            scanned = TRUE,
            deleted = EXCLUDED.deleted,
            skipped = EXCLUDED.skipped,
            last_scanned_at = CURRENT_TIMESTAMP,
            last_deleted_at = EXCLUDED.last_deleted_at,
            incremental_column = EXCLUDED.incremental_column,
            last_incremental_value = EXCLUDED.last_incremental_value,
            error_message = NULL;;
        """,
        "RECORD UID CLEANUP SCAN",
    )


def _record_uid_cleanup_error(uid: str, error_message: str):
    _ensure_uid_cleanup_tracking_table()
    inject_sql(
        f"""
        INSERT INTO scratch.{UID_CLEANUP_TRACKING_TABLE} (
            uid,
            table_schema,
            table_name,
            affected_rows,
            scanned,
            deleted,
            skipped,
            last_scanned_at,
            last_deleted_at,
            incremental_column,
            last_incremental_value,
            error_message
        )
        VALUES (
            '{_escape_sql_literal(uid)}',
            '__error__',
            '__error__',
            0,
            FALSE,
            FALSE,
            FALSE,
            CURRENT_TIMESTAMP,
            NULL,
            NULL,
            NULL,
            '{_escape_sql_literal(error_message)}'
        )
        ON CONFLICT (uid, table_schema, table_name)
        DO UPDATE SET
            last_scanned_at = CURRENT_TIMESTAMP,
            error_message = EXCLUDED.error_message;;
        """,
        "RECORD UID CLEANUP ERROR",
    )


def _build_table_match_specs(uid: str, schemas=None, candidate_columns=None):
    schemas = tuple(schemas or DEFAULT_UID_MATCH_SCHEMAS)
    candidate_columns = _normalize_candidate_columns(candidate_columns)
    grouped_matches = _get_uid_table_matches(schemas, candidate_columns)
    table_specs = []

    for (schema_name, table_name), match_config in grouped_matches.items():
        filters = []
        if match_config["columns"]:
            filters.append(_build_uid_filter(match_config["columns"], uid))
        for json_column in match_config["json_columns"]:
            filters.append(_build_json_uid_filter(json_column, uid))

        if not filters:
            continue

        table_specs.append(
            {
                "schema": schema_name,
                "table": table_name,
                "columns": match_config["columns"],
                "json_columns": match_config["json_columns"],
                "incremental_column": _select_incremental_column(
                    match_config.get("incremental_candidates", [])
                ),
                "where_clause": " OR ".join(f"({where_filter})" for where_filter in filters),
            }
        )

    schema_priority = {"derived": 0, "public": 1}
    table_specs.sort(
        key=lambda spec: (
            schema_priority.get(spec["schema"], 99),
            spec["schema"],
            spec["table"],
        )
    )
    return table_specs


def _filter_table_specs(table_specs, allowed_tables=None):
    if not allowed_tables:
        return table_specs

    allowed_table_set = {
        (schema_name.lower(), table_name.lower())
        for schema_name, table_name in allowed_tables
    }
    return [
        spec
        for spec in table_specs
        if (spec["schema"].lower(), spec["table"].lower()) in allowed_table_set
    ]


def _select_incremental_column(incremental_candidates):
    if not incremental_candidates:
        return None
    priority = {name: index for index, name in enumerate(DEFAULT_INCREMENTAL_COLUMNS)}
    ordered = sorted(
        incremental_candidates,
        key=lambda item: priority.get(str(item["column_name"]).lower(), 99),
    )
    return ordered[0]


def _get_tracking_row(uid: str, schema: str, table: str):
    result = inject_sql_with_return(
        f"""
        SELECT last_incremental_value
        FROM scratch.{UID_CLEANUP_TRACKING_TABLE}
        WHERE uid = '{_escape_sql_literal(uid)}'
        AND table_schema = '{_escape_sql_literal(schema)}'
        AND table_name = '{_escape_sql_literal(table)}';;
        """
    )
    if not result:
        return None
    return result[0][0]


def _fetch_latest_incremental_value(spec) -> str:
    incremental = spec.get("incremental_column")
    if not incremental:
        return None

    qualified_table = (
        f"{_quote_identifier(spec['schema'])}.{_quote_identifier(spec['table'])}"
    )
    quoted_column = _quote_identifier(incremental["column_name"])
    result = inject_sql_with_return(
        f"""
        SELECT {quoted_column}::text
        FROM {qualified_table}
        WHERE {quoted_column} IS NOT NULL
        ORDER BY {quoted_column} DESC
        LIMIT 1;;
        """
    )
    if not result:
        return None
    return result[0][0]


def _build_incremental_filter(spec, last_incremental_value: str):
    incremental = spec.get("incremental_column")
    if not incremental or last_incremental_value is None:
        return None

    column_name = _quote_identifier(incremental["column_name"])
    data_type = str(incremental["data_type"]).lower()
    escaped_value = _escape_sql_literal(last_incremental_value)

    if "timestamp" in data_type or "date" in data_type or "time" in data_type:
        literal = f"'{escaped_value}'::timestamp"
    elif any(token in data_type for token in ("int", "numeric", "double", "real", "decimal")):
        literal = escaped_value
    else:
        literal = f"'{escaped_value}'"

    return f"{column_name} > {literal}"


def _execute_scalar_queries_in_transaction(query_specs):
    if not engine or not text:
        raise RuntimeError("Database engine not initialized")

    results = []
    with engine.begin() as connection:  # type: ignore[union-attr]
        for query_spec in query_specs:
            scalar_result = connection.execute(text(query_spec["sql"])).scalar()
            row_count = int(scalar_result) if scalar_result else 0
            results.append(
                {
                    "uid": query_spec["uid"],
                    "schema": query_spec["schema"],
                    "table": query_spec["table"],
                    "columns": query_spec["columns"],
                    "json_columns": query_spec["json_columns"],
                    "rows": row_count,
                }
            )

    return results


def _build_delete_sql(qualified_table: str, where_clause: str, limit_rows: int) -> str:
    return f"""
        WITH rows_to_delete AS (
            SELECT ctid
            FROM {qualified_table}
            WHERE {where_clause}
            LIMIT {limit_rows}
        ),
        deleted AS (
            DELETE FROM {qualified_table}
            WHERE ctid IN (SELECT ctid FROM rows_to_delete)
            RETURNING 1
        )
        SELECT COUNT(*) FROM deleted;
    """


def _build_match_result(result):
    match_sources = []
    if result["columns"]:
        match_sources.append(", ".join(result["columns"]))
    if result["json_columns"]:
        match_sources.append(f"json:{', '.join(result['json_columns'])}")

    return {
        "schema": result["schema"],
        "table": result["table"],
        "table_name": f"{result['schema']}.{result['table']}",
        "uid": result["uid"],
        "columns": result["columns"],
        "json_columns": result["json_columns"],
        "rows": result["rows"],
        "limit": result["rows"],
        "scanned": True,
        "skipped": result.get("skipped", False),
        "incremental_column": result.get("incremental_column"),
        "last_incremental_value": result.get("last_incremental_value"),
        "effective_where_clause": result.get("effective_where_clause"),
        "match_sources": match_sources,
    }


def _scan_uid_table_matches(uid: str, table_specs, use_tracking: bool = False):
    query_results = []
    for spec in table_specs:
        qualified_table = (
            f"{_quote_identifier(spec['schema'])}.{_quote_identifier(spec['table'])}"
        )
        effective_where_clause = spec["where_clause"]
        last_incremental_value = _fetch_latest_incremental_value(spec)
        skipped = False

        if use_tracking and spec.get("incremental_column"):
            previous_incremental_value = _get_tracking_row(
                uid, spec["schema"], spec["table"]
            )
            if (
                previous_incremental_value is not None
                and last_incremental_value == previous_incremental_value
            ):
                skipped = True
            else:
                incremental_filter = _build_incremental_filter(
                    spec, previous_incremental_value
                )
                if incremental_filter:
                    effective_where_clause = (
                        f"({spec['where_clause']}) AND ({incremental_filter})"
                    )

        if skipped:
            row_count = 0
        else:
            query = (
                f"SELECT COUNT(*) FROM {qualified_table} WHERE {effective_where_clause};"
            )
            result = inject_sql_with_return(query)
            row_count = (
                int(result[0][0]) if result and result[0] and result[0][0] else 0
            )
        query_results.append(
            {
                "schema": spec["schema"],
                "table": spec["table"],
                "uid": uid,
                "columns": spec["columns"],
                "json_columns": spec["json_columns"],
                "incremental_column": (
                    spec["incremental_column"]["column_name"]
                    if spec.get("incremental_column")
                    else None
                ),
                "last_incremental_value": last_incremental_value,
                "effective_where_clause": effective_where_clause,
                "skipped": skipped,
                "rows": row_count,
            }
        )
    return query_results


def purge_uid_records(
    uid: str,
    schemas=None,
    candidate_columns=None,
    dry_run: bool = True,
    table_matches=None,
    use_tracking: bool = False,
    allowed_tables=None,
):
    """
    Scan or delete a specific UID/NUID across database tables.

    This is intended for removing test records that were created in production
    or stage environments and have propagated into raw and derived tables.

    Args:
        uid: UID/NUID value to match exactly
        schemas: Schemas to inspect. Defaults to ('public', 'derived')
        candidate_columns: Candidate column names to match exactly. Defaults to
            uid/nuid/neotree id variants.
        dry_run: When True, only count matches. When False, delete them.
        table_matches: Optional dry-run matches to delete without rescanning.
        allowed_tables: Optional iterable of (schema, table) pairs to restrict scope.

    Returns:
        Dict with per-table matches and total rows affected.
    """
    if not uid or not str(uid).strip():
        raise ValueError("uid must be a non-empty string")

    try:
        _ensure_uid_cleanup_tracking_table()
        table_specs = _filter_table_specs(
            _build_table_match_specs(uid, schemas, candidate_columns),
            allowed_tables=allowed_tables,
        )
        matches = []
        total_rows = 0

        if dry_run:
            query_results = _scan_uid_table_matches(
                uid, table_specs, use_tracking=use_tracking
            )
            _record_uid_cleanup_scan(uid, query_results, deleted=False)
        else:
            delete_matches = list(table_matches or [])
            if not delete_matches:
                scan_summary = purge_uid_records(
                    uid=uid,
                    schemas=schemas,
                    candidate_columns=candidate_columns,
                    dry_run=True,
                    use_tracking=use_tracking,
                    allowed_tables=allowed_tables,
                )
                delete_matches = scan_summary["matches"]

            query_specs = []
            for match in delete_matches:
                qualified_table = (
                    f"{_quote_identifier(match['schema'])}.{_quote_identifier(match['table'])}"
                )
                table_specs_lookup = {
                    (spec["schema"], spec["table"]): spec for spec in table_specs
                }
                spec = table_specs_lookup.get((match["schema"], match["table"]))
                if not spec or not match.get("scanned"):
                    continue
                query_specs.append(
                    {
                        "uid": uid,
                        "schema": match["schema"],
                        "table": match["table"],
                        "columns": spec["columns"],
                        "json_columns": spec["json_columns"],
                        "incremental_column": match.get("incremental_column"),
                        "last_incremental_value": match.get("last_incremental_value"),
                        "skipped": False,
                        "effective_where_clause": match.get("effective_where_clause"),
                        "sql": _build_delete_sql(
                            qualified_table,
                            match.get("effective_where_clause", spec["where_clause"]),
                            int(match["limit"]),
                        ),
                    }
                )
            query_results = _execute_scalar_queries_in_transaction(query_specs)
            _record_uid_cleanup_scan(uid, query_results, deleted=True)

        for result in query_results:
            row_count = result["rows"]
            if row_count <= 0:
                continue
            match_result = _build_match_result(result)
            matches.append(match_result)
            total_rows += row_count

        action = "Found" if dry_run else "Deleted"
        logging.info(
            "%s %s matching row(s) for UID '%s' across %s table(s)",
            action,
            total_rows,
            uid,
            len(matches),
        )

        for match in matches:
            logging.info(
                "%s via %s -> %s row(s)",
                match["table_name"],
                ", ".join(match["match_sources"]),
                match["rows"],
            )

        return {
            "uid": uid,
            "dry_run": dry_run,
            "scanned_tables": len(table_specs),
            "affected_tables": len(matches),
            "affected_rows": total_rows,
            "affected_table_names": [match["table_name"] for match in matches],
            "tracking_enabled": use_tracking,
            "matches": matches,
        }
    except Exception as exc:
        logging.exception("UID cleanup failed for uid '%s'", uid)
        _record_uid_cleanup_error(uid, str(exc))
        return {
            "uid": uid,
            "dry_run": dry_run,
            "scanned_tables": 0,
            "affected_tables": 0,
            "affected_rows": 0,
            "affected_table_names": [],
            "tracking_enabled": use_tracking,
            "matches": [],
        }


def purge_known_test_uids(
    schemas=None,
    candidate_columns=None,
    max_rows_per_uid: int = 100,
):
    """
    Purge a fixed allowlist of known test UIDs.

    This is intended for scheduled maintenance jobs. Each UID is scanned first
    and only deleted when matches are present and under the configured safety
    threshold.

    Args:
        schemas: Schemas to inspect. Defaults to ('public', 'derived')
        candidate_columns: Candidate column names to match exactly.
        max_rows_per_uid: Abort deletion for a UID if dry run exceeds this count.

    Returns:
        Summary dict with per-UID outcomes.
    """
    if max_rows_per_uid <= 0:
        raise ValueError("max_rows_per_uid must be greater than zero")

    summary = {
        "uids_checked": len(KNOWN_TEST_UIDS),
        "uids_deleted": 0,
        "uids_skipped": 0,
        "total_rows_deleted": 0,
        "results": [],
    }

    for uid in KNOWN_TEST_UIDS:
        scan_result = purge_uid_records(
            uid=uid,
            schemas=schemas,
            candidate_columns=candidate_columns,
            dry_run=True,
            use_tracking=True,
        )

        if scan_result["affected_rows"] == 0:
            summary["results"].append(
                {
                    "uid": uid,
                    "status": "not_found",
                    "rows": 0,
                    "matches": [],
                }
            )
            continue

        if scan_result["affected_rows"] > max_rows_per_uid:
            logging.warning(
                "Skipping purge for UID '%s': dry run found %s row(s), above safeguard of %s",
                uid,
                scan_result["affected_rows"],
                max_rows_per_uid,
            )
            summary["uids_skipped"] += 1
            summary["results"].append(
                {
                    "uid": uid,
                    "status": "skipped_max_rows",
                    "rows": scan_result["affected_rows"],
                    "matches": scan_result["matches"],
                }
            )
            continue

        delete_result = purge_uid_records(
            uid=uid,
            schemas=schemas,
            candidate_columns=candidate_columns,
            dry_run=False,
            table_matches=scan_result["matches"],
            use_tracking=True,
        )
        summary["uids_deleted"] += 1
        summary["total_rows_deleted"] += delete_result["affected_rows"]
        summary["results"].append(
            {
                "uid": uid,
                "status": "deleted",
                "rows": delete_result["affected_rows"],
                "matches": delete_result["matches"],
            }
        )

    return summary


def purge_known_test_uids_source_only(
    candidate_columns=None,
    max_rows_per_uid: int = 100,
):
    """
    Purge fixed known test UIDs only from source session tables.

    This is intended as a lightweight preflight before the pipeline runs so
    test data is removed from `public.sessions` and `public.clean_sessions`
    before it spreads into downstream schemas and derived tables.
    """
    if max_rows_per_uid <= 0:
        raise ValueError("max_rows_per_uid must be greater than zero")

    summary = {
        "uids_checked": len(KNOWN_TEST_UIDS),
        "uids_deleted": 0,
        "uids_skipped": 0,
        "total_rows_deleted": 0,
        "results": [],
    }

    for uid in KNOWN_TEST_UIDS:
        scan_result = purge_uid_records(
            uid=uid,
            schemas=("public",),
            candidate_columns=candidate_columns,
            dry_run=True,
            use_tracking=False,
            allowed_tables=SOURCE_UID_CLEANUP_TABLES,
        )

        if scan_result["affected_rows"] == 0:
            summary["results"].append(
                {
                    "uid": uid,
                    "status": "not_found",
                    "rows": 0,
                    "matches": [],
                }
            )
            continue

        if scan_result["affected_rows"] > max_rows_per_uid:
            logging.warning(
                "Skipping source-only purge for UID '%s': dry run found %s row(s), above safeguard of %s",
                uid,
                scan_result["affected_rows"],
                max_rows_per_uid,
            )
            summary["uids_skipped"] += 1
            summary["results"].append(
                {
                    "uid": uid,
                    "status": "skipped_max_rows",
                    "rows": scan_result["affected_rows"],
                    "matches": scan_result["matches"],
                }
            )
            continue

        delete_result = purge_uid_records(
            uid=uid,
            schemas=("public",),
            candidate_columns=candidate_columns,
            dry_run=False,
            table_matches=scan_result["matches"],
            use_tracking=False,
            allowed_tables=SOURCE_UID_CLEANUP_TABLES,
        )
        summary["uids_deleted"] += 1
        summary["total_rows_deleted"] += delete_result["affected_rows"]
        summary["results"].append(
            {
                "uid": uid,
                "status": "deleted",
                "rows": delete_result["affected_rows"],
                "matches": delete_result["matches"],
            }
        )

    return summary



def deduplicate_table(table:str):  
    if (table_exists('derived',table)):
        deduplicate_derived_tables(table) 
        drop_confidential_columns(table)
        if table=='clean_admissions':
            update_mat_age('admissions','clean_admissions')
        if table=='clean_joined_adm_discharges':
            update_mat_age('joined_admissions_discharges','clean_joined_adm_discharges')
        if table=='clean_maternal_outcomes':
            update_mat_age('maternal_outcomes','clean_maternal_outcomes')
      
             
    

def deduplicate_derived_tables(table: str):
    query = f'''DO $$
        DECLARE
            rows_deleted INTEGER := 1;
            total_deleted INTEGER := 0;
            batch_size INTEGER := 10000;
        BEGIN
            WHILE rows_deleted > 0 LOOP
                WITH ranked_duplicates AS (
                    SELECT ctid,
                        ROW_NUMBER() OVER (
                            PARTITION BY LEFT(unique_key,10), uid
                            ORDER BY ctid
                        ) AS rn
                    FROM derived."{table}"
                    WHERE unique_key IS NOT NULL
                ),
                to_delete AS (
                    SELECT ctid
                    FROM ranked_duplicates
                    WHERE rn > 1
                    LIMIT batch_size
                )
                DELETE FROM derived."{table}" 
                WHERE ctid IN (SELECT ctid FROM to_delete);

                GET DIAGNOSTICS rows_deleted = ROW_COUNT;
                total_deleted := total_deleted + rows_deleted;
                
                RAISE NOTICE 'Deleted % rows in this batch, % total', rows_deleted, total_deleted;
                
                PERFORM pg_sleep(0.1);
            END LOOP;
        END $$;'''
    inject_sql_procedure(query,f"DEDUPLICATE DERIVED {table}")

def drop_confidential_columns(table_name):

    query = f'''DO $$
            DECLARE
                cols text;
                sql  text;
            BEGIN
                -- Step 1: find matching columns and build DROP clause dynamically
                SELECT string_agg(format('DROP COLUMN IF EXISTS %I', column_name), ', ')
                INTO cols
                FROM information_schema.columns
                WHERE table_schema = 'derived'
                AND table_name   = '{table_name}'
                AND (
                    column_name ILIKE '%dobtob%'
                    OR column_name ILIKE '%firstname%'
                    OR column_name ILIKE '%lastname%'
                );

                -- Only run if we found matching columns
                IF cols IS NOT NULL THEN
                    sql := format('ALTER TABLE %I.%I %s;', 'derived', '{table_name}', cols);
                    EXECUTE sql;
                END IF;
            END $$;
            '''
    inject_sql_procedure(query,f"DROP CONFIDENTIAL COLS {table_name}")


def drop_single_letter_columns(table_name: str, schema: str = 'derived'):
    """
    Drop all single-letter column names from a specific table.

    Single-letter columns are often artifacts or unintended columns
    that should not exist in production tables.

    Args:
        table_name: Name of the table to clean
        schema: Schema name (default: 'derived')

    Returns:
        Number of columns dropped
    """
    if not table_exists(schema, table_name):
        logging.error(f"Table {schema}.{table_name} does not exist")
        return 0

    # First, get the list of single-letter columns
    check_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = '{schema}'
        AND table_name = '{table_name}'
        AND LENGTH(column_name) = 1;
    """

    result = inject_sql_with_return(check_query)

    if not result or len(result) == 0:
        logging.info(f"No single-letter columns found in {schema}.{table_name}")
        return 0

    single_letter_cols = [row[0] for row in result]
    logging.info(f"Found {len(single_letter_cols)} single-letter columns in {schema}.{table_name}: {single_letter_cols}")

    # Build and execute DROP query
    query = f'''DO $$
            DECLARE
                cols text;
                sql  text;
            BEGIN
                -- Find all single-letter column names and build DROP clause
                SELECT string_agg(format('DROP COLUMN IF EXISTS %I', column_name), ', ')
                INTO cols
                FROM information_schema.columns
                WHERE table_schema = '{schema}'
                AND table_name = '{table_name}'
                AND LENGTH(column_name) = 1;

                -- Only run if we found matching columns
                IF cols IS NOT NULL THEN
                    sql := format('ALTER TABLE %I.%I %s;', '{schema}', '{table_name}', cols);
                    EXECUTE sql;
                    RAISE NOTICE 'Dropped single-letter columns: %', cols;
                END IF;
            END $$;
            '''

    inject_sql_procedure(query, f"DROP SINGLE-LETTER COLS {schema}.{table_name}")
    logging.info(f"✓ Dropped {len(single_letter_cols)} single-letter columns from {schema}.{table_name}")

    return len(single_letter_cols)


def drop_single_letter_columns_all_tables(schema: str = 'derived'):
    """
    Drop all single-letter column names from ALL tables in a schema.

    This is a cleanup procedure to remove unwanted single-letter columns
    that may have been inadvertently created across multiple tables.

    Args:
        schema: Schema name (default: 'derived')

    Returns:
        Dict with summary of columns dropped per table
    """
    logging.info(f"Starting cleanup of single-letter columns from all tables in schema '{schema}'")

    # Get all tables in the schema
    tables_query = f"""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = '{schema}'
        AND table_type = 'BASE TABLE'
        ORDER BY table_name;
    """

    tables_result = inject_sql_with_return(tables_query)

    if not tables_result or len(tables_result) == 0:
        logging.warning(f"No tables found in schema '{schema}'")
        return {}

    tables = [row[0] for row in tables_result]
    logging.info(f"Found {len(tables)} tables in schema '{schema}'")

    # Process each table
    summary = {}
    total_cols_dropped = 0
    tables_affected = 0

    for table_name in tables:
        try:
            cols_dropped = drop_single_letter_columns(table_name, schema)
            if cols_dropped > 0:
                summary[table_name] = cols_dropped
                total_cols_dropped += cols_dropped
                tables_affected += 1
        except Exception as e:
            logging.error(f"Error processing table {schema}.{table_name}: {e}")
            summary[table_name] = f"ERROR: {str(e)}"

    # Report summary
    logging.info("")
    logging.info("="*60)
    logging.info("CLEANUP SUMMARY:")
    logging.info("="*60)
    logging.info(f"Total tables scanned: {len(tables)}")
    logging.info(f"Tables with single-letter columns: {tables_affected}")
    logging.info(f"Total single-letter columns dropped: {total_cols_dropped}")

    if tables_affected > 0:
        logging.info("")
        logging.info("Tables affected:")
        for table, count in summary.items():
            if isinstance(count, int):
                logging.info(f"  - {table}: {count} columns dropped")
            else:
                logging.error(f"  - {table}: {count}")

    logging.info("="*60)

    return summary


def update_mat_age(source_table: str, dest_table: str):
    # Determine which column exists in source
    col_check_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'derived' AND table_name = '{source_table}'
        AND column_name IN ('matageyrs', 'MatAgeYrs.value')
        ORDER BY column_name='matageyrs' DESC  -- prefer matageyrs if present
        LIMIT 1;
    """

    source_col_result = inject_sql_with_return(col_check_query)

    if source_col_result and len(source_col_result) > 0:
        sc = source_col_result[0][0]
        sc_quoted = f'"{sc}"' if '.' in sc else sc

        query = f"""
            DO $$
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_schema = 'derived'
                    AND table_name = '{dest_table}'
                    AND column_name = 'matageyrs'
                )
                THEN
                    UPDATE derived.{dest_table} d
                    SET matageyrs = s_val.num_val
                    FROM (
                        SELECT
                            uid,
                            unique_key,
                            COALESCE(
                                FLOOR(
                                    CASE
                                        WHEN NULLIF(regexp_replace({sc_quoted}::text, '[^0-9.,]', '', 'g'), '') IS NOT NULL
                                        THEN
                                            CASE
                                                -- If number > 100000, assume it's hours → convert to years
                                                WHEN CAST(replace(regexp_replace({sc_quoted}::text, '[^0-9.,]', '', 'g'), ',', '') AS NUMERIC) > 100000
                                                THEN CAST(replace(regexp_replace({sc_quoted}::text, '[^0-9.,]', '', 'g'), ',', '') AS NUMERIC) / 8766
                                                ELSE CAST(replace(regexp_replace({sc_quoted}::text, '[^0-9.,]', '', 'g'), ',', '') AS NUMERIC)
                                            END
                                    END
                                ),
                                200
                            ) AS num_val
                        FROM derived.{source_table}
                    ) s_val
                    WHERE d.uid = s_val.uid
                    AND d.unique_key = s_val.unique_key
                    AND d.matageyrs IS NULL
                    AND (s_val.num_val <= 85);
                END IF;
            END $$;
            """
        inject_sql_procedure(query, f"FIX MATERNAL AGE {dest_table}")


def _is_actually_date_column(column_name: str, data_type: str, table_name: str) -> bool:
    """
    Intelligently determine if a column is actually a date column.

    Uses multiple heuristics:
    1. Check data_type (timestamp, date, time columns are always dates)
    2. For TEXT columns with "date" in name: sample actual data to verify
    3. Use field metadata if available to validate data type

    Args:
        column_name: Name of the column
        data_type: PostgreSQL data type
        table_name: Table name (for metadata lookup and sampling)

    Returns:
        True if column is a date column, False otherwise
    """
    # Priority 1: Check PostgreSQL data type (most reliable)
    data_type_lower = data_type.lower()
    if any(dt in data_type_lower for dt in ['timestamp', 'date']):
        return True

    if 'time' in data_type_lower and 'date' not in data_type_lower:
        # Could be 'time' type (time without date), which we might want
        return True

    # Priority 2: For TEXT columns that contain "date", sample actual data
    column_lower = column_name.lower()
    if 'text' in data_type_lower or 'character' in data_type_lower:
        if 'date' in column_lower:
            # Sample 3 non-null values from the actual data
            try:
                # Always quote column names to handle mixed-case and special characters
                column_quoted = f'"{column_name}"'
                sample_query = f"""
                    SELECT {column_quoted}
                    FROM derived."{table_name}"
                    WHERE {column_quoted} IS NOT NULL
                    AND {column_quoted} != ''
                    AND {column_quoted} != 'None'
                    LIMIT 3;
                """

                sample_result = inject_sql_with_return(sample_query)

                if sample_result and len(sample_result) > 0:
                    # Check if samples look like dates
                    date_like_count = 0
                    for row in sample_result:
                        value = str(row[0]).strip()
                        if _looks_like_date(value):
                            date_like_count += 1

                    # If at least 2 out of 3 samples look like dates, include it
                    if date_like_count >= min(2, len(sample_result)):
                        logging.debug(f"Including '{column_name}' - {date_like_count}/{len(sample_result)} samples are date-like")
                        return True
                    else:
                        logging.debug(f"Excluding '{column_name}' - only {date_like_count}/{len(sample_result)} samples are date-like")
                        return False
                else:
                    # No data to sample, check metadata or exclude
                    logging.debug(f"No data to sample for '{column_name}'")
            except Exception as e:
                logging.debug(f"Error sampling data for '{column_name}': {e}")
                # Fall through to metadata check

    # Priority 3: Use field metadata if available
    try:
        # Try to load metadata for this table
        metadata = load_json_for_comparison(table_name)
        if metadata:
            # Extract base field key from column name
            base_key = column_name
            if column_name.endswith('.value') or column_name.endswith('.label'):
                base_key = column_name.rsplit('.', 1)[0]

            # Handle both dict and list metadata formats
            field_info = {}
            if isinstance(metadata, dict):
                # Could be {scriptId: [fields]} or {fieldKey: field}
                script_schemas = get_script_field_schemas(metadata)
                first_value = next(iter(script_schemas.values()), None)
                if isinstance(first_value, list):
                    # scriptId format - use first script's fields
                    field_info = {f['key']: f for f in first_value}
                elif isinstance(first_value, dict) and 'key' not in first_value:
                    field_info = first_value
                elif isinstance(first_value, dict) and 'key' in first_value:
                    # Already a field dict
                    field_info = script_schemas
            else:
                # List format
                field_info = {f['key']: f for f in metadata}

            # Check if field exists in metadata
            if base_key in field_info:
                field = field_info[base_key]
                data_type_meta = field.get('dataType', field.get('type', ''))

                # If metadata says it's a date field, trust it
                if data_type_meta in ['datetime', 'timestamp', 'date']:
                    return True

                # If metadata says it's NOT a date field, trust it
                if data_type_meta and data_type_meta not in ['datetime', 'timestamp', 'date']:
                    logging.debug(f"Excluding '{column_name}' - metadata indicates type '{data_type_meta}', not a date")
                    return False
    except Exception as e:
        # Metadata not available or error loading - continue with other checks
        logging.debug(f"Could not load metadata for {table_name}: {e}")
        pass

    # If none of the above, exclude it
    logging.debug(f"Excluding '{column_name}' - insufficient evidence it's a date column")
    return False


def _looks_like_date(value: str) -> bool:
    """
    Check if a string value looks like a date.

    Checks for common date patterns:
    - ISO format: 2023-01-15, 2023-01-15 14:30:00
    - Slash format: 01/15/2023, 15/01/2023
    - Timestamps: 1673784000

    Args:
        value: String value to check

    Returns:
        True if value looks like a date, False otherwise
    """
    if not value or len(value) < 8:  # Minimum date length
        return False

    # Common date patterns
    date_patterns = [
        r'^\d{4}-\d{1,2}-\d{1,2}',           # YYYY-MM-DD or YYYY-M-D
        r'^\d{1,2}/\d{1,2}/\d{4}',           # MM/DD/YYYY or DD/MM/YYYY
        r'^\d{4}/\d{1,2}/\d{1,2}',           # YYYY/MM/DD
        r'^\d{1,2}-\d{1,2}-\d{4}',           # DD-MM-YYYY or MM-DD-YYYY
        r'^\d{1,2}\s+[A-Za-z]{3,9},?\s+\d{4}',  # 06 Aug, 2025 or 06 August 2025
        r'^\d{10,13}$',                      # Unix timestamp (10-13 digits)
        r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}',   # ISO 8601 with time
        r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}',   # YYYY-MM-DD HH:MM
    ]

    for pattern in date_patterns:
        if re.match(pattern, value):
            return True

    return False


def _date_parse_case_sql(raw_expr: str) -> str:
    """
    Build a PostgreSQL CASE expression for parsing date-like text consistently.

    The same source value can flow through several datesfix routes, so all routes
    should share one parser. Keep the most specific timestamp patterns before
    date-only patterns.
    """
    return f"""
                    CASE
                        WHEN {raw_expr} ~ '^\\d{{4}}[-/]\\d{{1,2}}[-/]\\d{{1,2}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'YYYY-MM-DD')
                        WHEN {raw_expr} ~ '^\\d{{4}}[-/]\\d{{1,2}}[-/]\\d{{1,2}}\\s+\\d{{1,2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'YYYY-MM-DD HH24:MI')
                        WHEN {raw_expr} ~ '^\\d{{4}}[-/]\\d{{1,2}}[-/]\\d{{1,2}}\\s+\\d{{1,2}}:\\d{{2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'YYYY-MM-DD HH24:MI:SS')
                        WHEN {raw_expr} ~ '^\\d{{4}}[-/]\\d{{1,2}}[-/]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'YYYY-MM-DD"T"HH24:MI')
                        WHEN {raw_expr} ~ '^\\d{{4}}[-/]\\d{{1,2}}[-/]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}:\\d{{2}}'
                            THEN TO_TIMESTAMP(SUBSTRING({raw_expr} FROM '^[^+Z]+'), 'YYYY-MM-DD"T"HH24:MI:SS')
                        WHEN {raw_expr} ~ '^\\d{{1,2}}\\s+[A-Za-z]{{3}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'DD Mon YYYY HH24:MI')
                        WHEN {raw_expr} ~ '^\\d{{1,2}}\\s+[A-Za-z]{{3}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'DD Mon YYYY HH24:MI:SS')
                        WHEN {raw_expr} ~ '^\\d{{1,2}}\\s+[A-Za-z]{{4,9}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'DD Month YYYY HH24:MI')
                        WHEN {raw_expr} ~ '^\\d{{1,2}}\\s+[A-Za-z]{{4,9}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}:\\d{{2}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'DD Month YYYY HH24:MI:SS')
                        WHEN {raw_expr} ~ '^\\d{{1,2}} [A-Za-z]+ \\d{{4}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'DD Month YYYY')
                        WHEN {raw_expr} ~ '^\\d{{1,2}} [A-Za-z]+, \\d{{4}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'DD Month YYYY')
                        WHEN {raw_expr} ~ '^\\d{{4}} [A-Za-z]+ \\d{{1,2}}$'
                            THEN TO_TIMESTAMP({raw_expr}, 'YYYY Month DD')
                        WHEN {raw_expr} ~ '^\\d{{4}} [A-Za-z]+,? ?\\d{{1,2}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, ',', ''), 'YYYY Month DD')
                        WHEN {raw_expr} ~ '^\\d{{1,2}}[- ]?[A-Za-z]{{3,9}}[- ]?\\d{{4}}$'
                            THEN TO_TIMESTAMP(REPLACE({raw_expr}, '-', ' '), 'DD Month YYYY')
                        ELSE NULL
                    END"""


def datesfix(source_table: str, dest_table: str):
    """
    Fix null date values in destination table by pulling data from source table.

    Efficiently updates all date columns in a single query per table.
    Handles different date formats and three different source scenarios:
    1. public.clean_sessions - extract from JSON structure
    2. derived tables without 'clean' in name - direct mapping
    3. destination with 'clean' in name - lowercase mapping

    Args:
        source_table: Source table name (with schema, e.g., 'public.clean_sessions' or 'derived.admissions')
        dest_table: Destination table name (without schema, in derived schema)
    """
    logging.info(f"Starting date fix from {source_table} to derived.{dest_table}")

    # Parse source schema and table
    if '.' in source_table:
        source_schema, source_name = source_table.split('.', 1)
    else:
        source_schema = 'derived'
        source_name = source_table

    # Check if destination table exists
    if not table_exists('derived', dest_table):
        logging.warning(f"Destination table derived.{dest_table} does not exist - skipping (this is expected in some environments)")
        return

    # Check source table existence
    source_exists_query = f"""
        SELECT EXISTS (
            SELECT FROM information_schema.tables
            WHERE table_schema = '{source_schema}'
            AND table_name = '{source_name}'
        );
    """
    source_exists_result = inject_sql_with_return(source_exists_query)
    if not source_exists_result or not source_exists_result[0][0]:
        logging.warning(f"Source table {source_schema}.{source_name} does not exist - skipping (this is expected in some environments)")
        return

    # Get all POTENTIAL date columns from destination table
    # Cast a wide net first, then filter intelligently
    date_columns_query = f"""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'derived'
        AND table_name = '{dest_table}'
        AND (
            data_type ILIKE '%date%'
            OR data_type ILIKE '%time%'
            OR column_name ILIKE '%date%'
        )
        ORDER BY column_name;
    """

    date_columns_result = inject_sql_with_return(date_columns_query)

    if not date_columns_result or len(date_columns_result) == 0:
        logging.info(f"No potential date columns found in derived.{dest_table}")
        return

    # Intelligently filter to actual date columns
    actual_date_columns = []
    excluded_columns = []

    for col_info in date_columns_result:
        column_name = col_info[0]
        data_type = col_info[1]

        if _is_actually_date_column(column_name, data_type, dest_table):
            actual_date_columns.append(col_info)
        else:
            excluded_columns.append(column_name)

    # Log what was excluded
    if excluded_columns:
        logging.info(f"Excluded {len(excluded_columns)} non-date columns: {', '.join(excluded_columns[:5])}" +
                    (f"... and {len(excluded_columns) - 5} more" if len(excluded_columns) > 5 else ""))

    if not actual_date_columns:
        logging.info(f"No actual date columns found in derived.{dest_table} (after filtering)")
        return

    logging.info(f"Found {len(actual_date_columns)} actual date columns in derived.{dest_table}")

    # Process based on source table type
    is_dest_clean = 'clean' in dest_table.lower()

    # Check for invalid mapping: public -> clean table
    if source_schema == 'public' and is_dest_clean:
        logging.error(f"Cannot map from public table ({source_table}) to clean table (derived.{dest_table})")
        logging.error("Public tables can only map to non-clean derived tables")
        return

    # Route to appropriate fix function based on source and destination types
    if source_schema == 'public' and 'clean_sessions' in source_name and not is_dest_clean:
        # Public clean_sessions -> Derived (not clean)
        _fix_dates_from_clean_sessions(source_table, dest_table, actual_date_columns)
    elif source_schema == 'derived' and 'clean' not in source_name and not is_dest_clean:
        # Derived (not clean) -> Derived (not clean)
        _fix_dates_from_derived_direct(source_table, dest_table, actual_date_columns)
    elif source_schema == 'derived' and is_dest_clean:
        # Derived -> Derived clean table
        _fix_dates_to_clean_table(source_table, dest_table, actual_date_columns)
    else:
        logging.warning(f"No matching strategy for source={source_table}, dest={dest_table}")


def datesfix_batch(table_pairs: list):
    """
    Fix dates for multiple tables efficiently.

    Args:
        table_pairs: List of tuples (source_table, dest_table)

    Example:
        datesfix_batch([
            ('public.clean_sessions', 'admissions'),
            ('derived.admissions', 'clean_admissions'),
            ('derived.baseline', 'discharges')
        ])
    """
    total_tables = len(table_pairs)
    logging.info(f"Starting batch date fix for {total_tables} tables")

    for idx, (source_table, dest_table) in enumerate(table_pairs, 1):
        logging.info(f"Processing table {idx}/{total_tables}: {dest_table}")
        try:
            datesfix(source_table, dest_table)
        except Exception as e:
            logging.warning(f"Could not fix dates for {dest_table}: {e} (this may be expected in some environments)")
            continue

    logging.info(f"Batch date fix completed for {total_tables} tables")


def date_data_type_fix(table_name: str, columns: list, schema: str = 'derived', min_valid_percent: float = 90.0):
    """
    Fix data types for date columns by converting them to TIMESTAMP.

    Intelligently handles multiple date formats to prevent data loss:
    - ISO formats: 2025-07-19, 2025/07/19, 2025.07.19, 20250719
    - With time: 2025-07-19 14:30:00, 2025-07-19T14:30:00
    - Text formats: 19 July 2025, July 19 2025, 19-Jul-2025
    - US/EU formats: 07/19/2025, 19/07/2025, 19.07.2025
    - Short formats: 19/07/25, 07/19/25
    - Unix timestamps: 1721395200

    IMPORTANT: Validates data before conversion
    - Samples data to check for valid dates
    - Skips columns with too many invalid values (< min_valid_percent)
    - Logs warnings instead of crashing

    Checks if table exists, then for each column in the list:
    1. Verifies the column exists
    2. Samples data to validate it contains dates
    3. Intelligently parses various date formats
    4. Alters the column type to TIMESTAMP

    Args:
        table_name: Name of the table
        columns: List of column names to convert to TIMESTAMP
        schema: Schema name (default: 'derived')
        min_valid_percent: Minimum percentage of valid date values required (default: 90.0)

    Returns:
        Number of columns successfully converted
    """
    logging.info(f"Starting date data type fix for {schema}.{table_name}")

    # Check if table exists
    if not table_exists(schema, table_name):
        logging.error(f"Table {schema}.{table_name} does not exist")
        return 0

    logging.info(f"Table {schema}.{table_name} exists")

    converted_count = 0
    skipped_count = 0

    for column_name in columns:
        # Check if column exists
        column_check_query = f"""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = '{schema}'
                AND table_name = '{table_name}'
                AND column_name = '{column_name}'
            );
        """

        try:
            result = inject_sql_with_return(column_check_query)

            if result and result[0][0]:
                logging.info(f"Column '{column_name}' exists, validating data...")

                # Preserve the exact case of the requested column.
                column_quoted = _quote_identifier(column_name)

                # VALIDATION: Sample data to check if it contains valid dates
                sample_query = f"""
                    WITH total_count AS (
                        SELECT COUNT(*) as total
                        FROM {schema}."{table_name}"
                        WHERE {column_quoted} IS NOT NULL
                        AND TRIM({column_quoted}::TEXT) != ''
                        AND LOWER(TRIM({column_quoted}::TEXT)) NOT IN ('nan', 'none', 'nat', '<na>')
                    ),
                    sample_data AS (
                        SELECT {column_quoted}::TEXT as value
                        FROM {schema}."{table_name}"
                        WHERE {column_quoted} IS NOT NULL
                        AND TRIM({column_quoted}::TEXT) != ''
                        AND LOWER(TRIM({column_quoted}::TEXT)) NOT IN ('nan', 'none', 'nat', '<na>')
                        LIMIT 100
                    )
                    SELECT
                        (SELECT total FROM total_count) as total_rows,
                        value
                    FROM sample_data;
                """

                sample_result = inject_sql_with_return(sample_query)

                if not sample_result or len(sample_result) == 0:
                    logging.warning(f"Column '{column_name}' has no non-null data - skipping")
                    skipped_count += 1
                    continue

                # Check if sampled values look like dates
                total_rows = sample_result[0][0] if sample_result[0][0] else 0
                sample_values = [row[1] for row in sample_result if len(row) > 1]

                if not sample_values:
                    logging.warning(f"Column '{column_name}' has no valid sample data - skipping")
                    skipped_count += 1
                    continue

                date_like_count = sum(1 for val in sample_values if _looks_like_date(str(val)))
                percent_valid = (date_like_count / len(sample_values)) * 100 if sample_values else 0

                logging.info(f"Column '{column_name}' validation: {date_like_count}/{len(sample_values)} samples look like dates ({percent_valid:.1f}%)")

                if percent_valid < min_valid_percent:
                    logging.warning(f"⚠ SKIPPING '{column_name}' - only {percent_valid:.1f}% of samples are valid dates (< {min_valid_percent}% threshold)")
                    logging.warning(f"  Sample invalid values: {[val for val in sample_values if not _looks_like_date(str(val))][:5]}")
                    skipped_count += 1
                    continue

                # Log sample values before conversion
                logging.info(f"Sample values from '{column_name}':")
                for i, val in enumerate(sample_values[:10], 1):
                    logging.info(f"  {i}. '{val}'")

                logging.info(f"✓ Column '{column_name}' passed validation, converting to TIMESTAMP")

                # Convert column to TIMESTAMP with intelligent date format parsing
                # IMPORTANT: Set to NULL for unrecognized formats instead of crashing
                alter_query = f"""
                    ALTER TABLE {schema}."{table_name}"
                    ALTER COLUMN {column_quoted} TYPE TIMESTAMP
                    USING (
                        CASE
                            -- Handle NULL, empty strings, 'nan', 'None', 'NaT' FIRST
                            WHEN {column_quoted} IS NULL
                                OR TRIM({column_quoted}::TEXT) = ''
                                OR LOWER(TRIM({column_quoted}::TEXT)) IN ('nan', 'none', 'nat', '<na>')
                                THEN NULL

                            -- Handle trailing dots with T separator (e.g., "2025-06-28T06:00:00.")
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T.*\\.$'
                                THEN TO_TIMESTAMP(RTRIM({column_quoted}::TEXT, '.'), 'YYYY-MM-DD"T"HH24:MI:SS')

                            -- Handle trailing dots with space separator (e.g., "2025-07-03 03:15:00.")
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+.*\\.$'
                                THEN TO_TIMESTAMP(RTRIM({column_quoted}::TEXT, '.'), 'YYYY-MM-DD HH24:MI:SS')

                            -- ISO-like formats: 2025-07-19 or 2025/07/19 or 2025.07.19
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'YYYY-MM-DD')

                            -- ISO with time: 2025-07-19 14:30:00
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}\\s+\\d{{1,2}}:\\d{{2}}(:\\d{{2}})?'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'YYYY-MM-DD HH24:MI:SS')

                            -- ISO 8601 with T separator: 2025-07-19T14:30
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'YYYY-MM-DD"T"HH24:MI')

                            -- ISO 8601 with T separator: 2025-07-19T14:30:00
                            WHEN {column_quoted}::text ~ '^\\d{{4}}[-/.]\\d{{1,2}}[-/.]\\d{{1,2}}T\\d{{1,2}}:\\d{{2}}'
                                THEN TO_TIMESTAMP(SUBSTRING({column_quoted}::text FROM '^[^+Z]+'), 'YYYY-MM-DD"T"HH24:MI:SS')

                            -- DD Month YYYY: 19 July 2025
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]+\\s+\\d{{4}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'DD Month YYYY')

                            -- DD Mon, YYYY HH:MI: 06 Aug, 2025 09:06
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]{{3}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'DD Mon YYYY HH24:MI')

                            -- DD Mon, YYYY HH:MI:SS: 06 Aug, 2025 09:06:30
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]{{3}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}:\\d{{2}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'DD Mon YYYY HH24:MI:SS')

                            -- DD Month, YYYY HH:MI: 06 August, 2025 09:06
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]{{4,9}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'DD Month YYYY HH24:MI')

                            -- DD Month, YYYY HH:MI:SS: 06 August, 2025 09:06:30
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]{{4,9}},?\\s+\\d{{4}}\\s+\\d{{1,2}}:\\d{{2}}:\\d{{2}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'DD Month YYYY HH24:MI:SS')

                            -- DD Month, YYYY: 19 July, 2025
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}\\s+[A-Za-z]+,\\s+\\d{{4}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'DD Month YYYY')

                            -- Month DD, YYYY: July 19, 2025
                            WHEN {column_quoted}::text ~ '^[A-Za-z]+\\s+\\d{{1,2}},?\\s+\\d{{4}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'Month DD YYYY')

                            -- YYYY Month DD: 2025 July 19
                            WHEN {column_quoted}::text ~ '^\\d{{4}}\\s+[A-Za-z]+\\s+\\d{{1,2}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'YYYY Month DD')

                            -- YYYY Month,DD or YYYY Month, DD: 2025 July,19
                            WHEN {column_quoted}::text ~ '^\\d{{4}}\\s+[A-Za-z]+,?\\s?\\d{{1,2}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, ',', ''), 'YYYY Month DD')

                            -- DD-Month-YYYY or DD Month YYYY: 19-Jul-2025, 19 Jul 2025
                            WHEN {column_quoted}::text ~ '^\\d{{1,2}}[- ]?[A-Za-z]{{3,9}}[- ]?\\d{{4}}$'
                                THEN TO_TIMESTAMP(REPLACE({column_quoted}::text, '-', ' '), 'DD Month YYYY')

                            -- US format MM/DD/YYYY: 07/19/2025
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{4}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'MM/DD/YYYY')

                            -- European DD/MM/YYYY: 19/07/2025
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{4}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'DD/MM/YYYY')

                            -- European DD.MM.YYYY: 19.07.2025
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|[12][0-9]|3[01])\\.(0?[1-9]|1[0-2])\\.\\d{{4}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'DD.MM.YYYY')

                            -- DD-MM-YYYY: 19-07-2025
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|[12][0-9]|3[01])-(0?[1-9]|1[0-2])-\\d{{4}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'DD-MM-YYYY')

                            -- Short format DD/MM/YY: 19/07/25 (assume 20xx for YY)
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/\\d{{2}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'DD/MM/YY')

                            -- Short format MM/DD/YY: 07/19/25 (assume 20xx for YY)
                            WHEN {column_quoted}::text ~ '^(0?[1-9]|1[0-2])/(0?[1-9]|[12][0-9]|3[01])/\\d{{2}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'MM/DD/YY')

                            -- Compact YYYYMMDD: 20250719
                            WHEN {column_quoted}::text ~ '^\\d{{8}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text, 'YYYYMMDD')

                            -- Unix timestamp (10 digits): 1721395200
                            WHEN {column_quoted}::text ~ '^\\d{{10}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text::bigint)

                            -- Unix timestamp milliseconds (13 digits): 1721395200000
                            WHEN {column_quoted}::text ~ '^\\d{{13}}$'
                                THEN TO_TIMESTAMP({column_quoted}::text::bigint / 1000.0)

                            -- Try to convert - will fail with error showing the problematic value
                            ELSE {column_quoted}::timestamp
                        END
                    );
                """

                try:
                    inject_sql_procedure(alter_query, f"CONVERT {table_name}.{column_name} TO TIMESTAMP")
                    logging.info(f"✓ Converted {schema}.{table_name}.{column_name} to TIMESTAMP")
                    converted_count += 1
                except Exception as conversion_error:
                    # Conversion failed - now query and log ALL unique values to understand the format
                    logging.error(f"")
                    logging.error(f"{'='*70}")
                    logging.error(f"❌ CONVERSION FAILED FOR COLUMN: {column_name}")
                    logging.error(f"{'='*70}")
                    logging.error(f"Error: {conversion_error}")
                    logging.error(f"")
                    logging.error(f"Querying column to analyze all unique values...")

                    try:
                        # Get ALL unique values to understand the data format
                        problem_values_query = f"""
                            SELECT DISTINCT {column_quoted}::TEXT as value, COUNT(*) as count
                            FROM {schema}."{table_name}"
                            WHERE {column_quoted} IS NOT NULL
                            AND TRIM({column_quoted}::TEXT) != ''
                            AND LOWER(TRIM({column_quoted}::TEXT)) NOT IN ('nan', 'none', 'nat', '<na>')
                            GROUP BY {column_quoted}::TEXT
                            ORDER BY count DESC
                            LIMIT 50;
                        """

                        problem_result = inject_sql_with_return(problem_values_query)

                        if problem_result:
                            logging.error(f"UNIQUE VALUES IN COLUMN '{column_name}' (by frequency):")
                            logging.error(f"{'='*70}")
                            logging.error(f"{'Rank':<6} {'Value':<40} {'Count':<10}")
                            logging.error(f"{'-'*70}")

                            total_rows = sum(row[1] for row in problem_result if len(row) > 1)

                            for idx, row in enumerate(problem_result, 1):
                                value = row[0] if row[0] else 'NULL'
                                count = row[1] if len(row) > 1 else 0

                                # Show value, truncate if too long
                                display_value = value if len(str(value)) <= 38 else str(value)[:35] + '...'

                                # Show percentage
                                percent = (count / total_rows * 100) if total_rows > 0 else 0

                                logging.error(f"#{idx:<5} '{display_value:<38}' {count:<6} ({percent:.1f}%)")

                            logging.error(f"{'='*70}")
                            logging.error(f"Total unique values shown: {len(problem_result)} (showing up to 50)")
                            logging.error(f"Total non-null rows: {total_rows}")
                            logging.error(f"")
                            logging.error(f"ACTION REQUIRED:")
                            logging.error(f"  1. Analyze these values to understand the date format")
                            logging.error(f"  2. Add a new WHEN clause to handle this format")
                            logging.error(f"  3. Or determine if these are invalid dates that should be NULL")
                            logging.error(f"")
                            logging.error(f"EXAMPLE: If 'T0' means 'Time 0' or baseline measurement:")
                            logging.error(f"  Add: WHEN {column_quoted}::text ~ '^T\\d+$' THEN NULL")
                            logging.error(f"")
                            logging.error(f"{'='*70}")

                    except Exception as query_error:
                        logging.error(f"Could not query problem values: {query_error}")

                    logging.error(f"Skipping column '{column_name}' - requires manual investigation")
                    logging.error(f"")
                    skipped_count += 1
                    continue
            else:
                logging.warning(f"Column '{column_name}' does not exist in {schema}.{table_name}")
        except Exception as e:
            logging.error(f"Error processing column '{column_name}': {e}")
            skipped_count += 1
            # Continue with next column

    # Final summary
    logging.info("")
    logging.info("="*60)
    logging.info(f"DATE TYPE FIX SUMMARY for {schema}.{table_name}")
    logging.info("="*60)
    logging.info(f"Total columns requested: {len(columns)}")
    logging.info(f"✓ Successfully converted: {converted_count}")
    logging.info(f"⚠ Skipped (invalid data): {skipped_count}")
    logging.info(f"✗ Errors: {len(columns) - converted_count - skipped_count}")
    logging.info("="*60)

    return converted_count


def _ensure_label_columns_are_text(dest_table: str, date_columns):
    """
    Ensure that .label columns are of type TEXT before updating them.

    When fixing dates, we update both .value (timestamp) and .label (text) columns.
    If .label column is not text type, we need to convert it first to avoid type errors.

    Args:
        dest_table: Destination table name
        date_columns: List of date column info tuples (column_name, data_type)
    """
    # Find all .value columns that need .label conversion
    value_columns = [col[0] for col in date_columns if col[0].endswith('.value')]

    if not value_columns:
        return  # No .value columns to process

    # Check each corresponding .label column
    for value_col in value_columns:
        variable_name = value_col.rsplit('.', 1)[0]
        label_col = f"{variable_name}.label"

        # Check if .label column exists and its type
        type_check_query = f"""
            SELECT data_type
            FROM information_schema.columns
            WHERE table_schema = 'derived'
            AND table_name = '{dest_table}'
            AND column_name = '{label_col}';
        """

        try:
            result = inject_sql_with_return(type_check_query)
            if result and result[0]:
                current_type = result[0][0].lower()

                # If not text/character type, convert it
                if 'text' not in current_type and 'character' not in current_type:
                    logging.info(f"Converting {dest_table}.{label_col} from {current_type} to TEXT")

                    convert_query = f"""
                        ALTER TABLE derived."{dest_table}"
                        ALTER COLUMN "{label_col}" TYPE TEXT USING "{label_col}"::TEXT;
                    """

                    inject_sql_procedure(convert_query, f"CONVERT {dest_table}.{label_col} TO TEXT")
                    logging.info(f"✓ Converted {dest_table}.{label_col} to TEXT")
        except Exception as e:
            logging.warning(f"Could not check/convert {label_col}: {e}")
            # Continue - the column might not exist, which is okay


def _fix_dates_from_clean_sessions(source_table: str, dest_table: str, date_columns):
    """
    Fix dates when source is public.clean_sessions
    Extract from: data -> 'entries' -> 'VariableName' -> 'values' -> 'value' ->> 0
    Format: timestamps as 'YYYY-MM-DD HH:MI', dates as 'YYYY-MM-DD'
    Processes each column separately for easier error isolation.
    """
    logging.info(f"Fixing dates from clean_sessions to derived.{dest_table}")

    # Ensure .label columns are TEXT type before we start fixing
    _ensure_label_columns_are_text(dest_table, date_columns)

    # Validate that source table has the 'data' column (required for clean_sessions)
    source_schema, source_name = source_table.split('.', 1) if '.' in source_table else ('public', source_table)

    data_column_check = f"""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = '{source_schema}'
            AND table_name = '{source_name}'
            AND column_name = 'data'
        );
    """

    data_column_exists_result = inject_sql_with_return(data_column_check)
    if not data_column_exists_result or not data_column_exists_result[0][0]:
        logging.warning(f"Source table {source_table} does not have a 'data' column - cannot extract from clean_sessions format")
        logging.info(f"Skipping date fix for {dest_table} from {source_table} (this is expected in some environments)")
        return

    destination_columns_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'derived'
          AND table_name = '{dest_table}';
    """
    destination_columns_result = inject_sql_with_return(destination_columns_query)
    destination_columns = {
        row[0] for row in destination_columns_result
    } if destination_columns_result else set()

    # Process each date column separately
    for col_info in date_columns:
        dest_col = col_info[0]
        data_type = col_info[1].lower()

        # Determine date format
        if 'timestamp' in data_type or ('time' in data_type and 'date' not in data_type):
            date_format = 'YYYY-MM-DD HH24:MI'
        else:
            date_format = 'YYYY-MM-DD'

        # Extract variable name from destination column
        # For "VariableName.value" or "VariableName.label", extract "VariableName"
        # For "variablename" (clean tables), use as-is
        if dest_col.endswith('.value') or dest_col.endswith('.label'):
            variable_name = dest_col.rsplit('.', 1)[0]
        else:
            variable_name = dest_col

        # Skip .label columns, they will be handled with their .value counterparts
        if dest_col.endswith('.label'):
            continue

        # Build update query for this specific column
        # For .value columns, also update the corresponding .label column
        if dest_col.endswith('.value'):
            label_col = f"{variable_name}.label"
            label_assignment = ""
            if label_col in destination_columns:
                label_assignment = f', "{label_col}" = f.label_val'

            update_query = f"""
                WITH cleaned AS (
                    SELECT
                        s.uid,
                        s.data ->> 'unique_key' AS unique_key,
                        TRIM(s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value') AS raw_val
                    FROM {source_table} s
                    WHERE s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value' IS NOT NULL
                    AND s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value' NOT IN ('', 'None')
                    AND LOWER(s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value') != 'nan'
                ),
                parsed AS (
                    SELECT
                        uid,
                        unique_key,
                        raw_val,
                        {_date_parse_case_sql('raw_val')} AS date_val
                    FROM cleaned
                ),
                formatted AS (
                    SELECT
                        uid,
                        unique_key,
                        date_val,
                        TO_CHAR(date_val, '{date_format}') AS label_val
                    FROM parsed
                    WHERE date_val IS NOT NULL
                ),
                updated AS (
                    UPDATE derived."{dest_table}" d
                    SET "{dest_col}" = f.date_val
                        {label_assignment}
                    FROM formatted f
                    WHERE d.uid = f.uid
                    AND d.unique_key = f.unique_key
                    AND d."{dest_col}" IS NULL
                    RETURNING d.uid
                )
                SELECT (SELECT COUNT(*) FROM updated) AS updated_count,
                    (SELECT ARRAY_AGG(DISTINCT uid ORDER BY uid) FROM (SELECT uid FROM updated LIMIT 5) sampled
                     WHERE uid IS NOT NULL) AS sample_uids;
            """
        else:
                # Standalone column (no .value suffix)
                update_query = f"""
                    WITH cleaned AS (
                        SELECT
                            s.uid,
                            s.data ->> 'unique_key' AS unique_key,
                            TRIM(s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value') AS raw_val
                        FROM {source_table} s
                        WHERE s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value' IS NOT NULL
                        AND s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value' NOT IN ('', 'None')
                        AND LOWER(s.data -> 'entries' -> '{variable_name}' -> 'values' ->> 'value') != 'nan'
                    ),
                    parsed AS (
                        SELECT
                            uid,
                            unique_key,
                            raw_val,
                            {_date_parse_case_sql('raw_val')} AS date_val
                        FROM cleaned
                    ),
                    updated AS (
                        UPDATE derived."{dest_table}" d
                        SET "{dest_col}" = p.date_val
                        FROM parsed p
                        WHERE d.uid = p.uid
                        AND d.unique_key = p.unique_key
                        AND d."{dest_col}" IS NULL
                        AND p.date_val IS NOT NULL
                        RETURNING d.uid
                    )
                    SELECT (SELECT COUNT(*) FROM updated) AS updated_count,
                    (SELECT ARRAY_AGG(DISTINCT uid ORDER BY uid) FROM (SELECT uid FROM updated LIMIT 5) sampled
                     WHERE uid IS NOT NULL) AS sample_uids;
                """

        try:
            result = inject_sql_with_return(update_query)
            if result and result[0]:
                count = result[0][0] if result[0][0] else 0
                sample_uids = result[0][1] if len(result[0]) > 1 and result[0][1] else []

                if count > 0:
                    logging.info(f"✓ Fixed {count} records in {dest_table}.{dest_col}")
                    logging.info(f"  Variable: {variable_name}")
                    logging.info(f"  Sample UIDs: {sample_uids[:5] if sample_uids else 'None'}")
                else:
                    logging.debug(f"No null dates found for {dest_table}.{dest_col}")
        except Exception as e:
            logging.warning(f"Could not fix {dest_col} (variable: {variable_name}): {e} - may have invalid date values")
            # Continue with next column even if this one fails


def _fix_dates_from_derived_direct(source_table: str, dest_table: str, date_columns):
    """
    Fix dates when source is a derived table without 'clean' in name
    Direct column mapping - EXACT match only
    Format: timestamps as 'YYYY-MM-DD HH:MI', dates as 'YYYY-MM-DD'
    Processes each column separately for easier error isolation.
    """
    logging.info(f"Fixing dates from {source_table} to derived.{dest_table} using direct mapping")

    source_schema, source_name = source_table.split('.', 1) if '.' in source_table else ('derived', source_table)

    # Get columns from source table
    source_cols_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = '{source_schema}'
        AND table_name = '{source_name}';
    """

    source_cols_result = inject_sql_with_return(source_cols_query)
    source_cols = {row[0] for row in source_cols_result} if source_cols_result else set()

    # Process each date column separately
    columns_processed = 0
    columns_fixed = 0

    for col_info in date_columns:
        dest_col = col_info[0]
        data_type = col_info[1].lower()

        # Determine date format
        if 'timestamp' in data_type or ('time' in data_type and 'date' not in data_type):
            date_format = 'YYYY-MM-DD HH24:MI'
        else:
            date_format = 'YYYY-MM-DD'

        # For derived to derived (non-clean): ONLY exact match
        # e.g., "DateField.value" in dest -> "DateField.value" in source
        if dest_col not in source_cols:
            logging.debug(f"No exact match found for '{dest_col}' in source table")
            continue

        source_col = dest_col
        logging.debug(f"Exact match: '{dest_col}' -> '{source_col}'")

        dest_col_quoted = _quote_identifier(dest_col)
        source_col_quoted = _quote_identifier(source_col)

        # Build individual update query
        update_query = f"""
            WITH cleaned AS (
                SELECT
                    s.uid,
                    s.unique_key,
                    TRIM(s.{source_col_quoted}::text) AS raw_val
                FROM {source_schema}."{source_name}" s
                WHERE s.{source_col_quoted} IS NOT NULL
                AND s.{source_col_quoted}::text NOT IN ('', 'None')
                AND LOWER(s.{source_col_quoted}::text) != 'nan'
            ),
            parsed AS (
                SELECT
                    uid,
                    unique_key,
                    raw_val,
                    {_date_parse_case_sql('raw_val')} AS date_val
                FROM cleaned
            ),
            updated AS (
                UPDATE derived."{dest_table}" d
                SET {dest_col_quoted} = TO_CHAR(p.date_val, '{date_format}')::timestamp
                FROM parsed p
                WHERE d.uid = p.uid
                AND d.unique_key = p.unique_key
                AND d.{dest_col_quoted} IS NULL
                AND p.date_val IS NOT NULL
                RETURNING d.uid
            )
            SELECT (SELECT COUNT(*) FROM updated) AS updated_count,
                    (SELECT ARRAY_AGG(DISTINCT uid ORDER BY uid) FROM (SELECT uid FROM updated LIMIT 5) sampled
                     WHERE uid IS NOT NULL) AS sample_uids;
        """


        try:
            result = inject_sql_with_return(update_query)
            if result and result[0]:
                count = result[0][0] if result[0][0] else 0
                sample_uids = result[0][1] if len(result[0]) > 1 and result[0][1] else []

                columns_processed += 1
                if count > 0:
                    columns_fixed += 1
                    logging.info(f"✓ Fixed {count} records in {dest_table}.{dest_col}")
                    logging.info(f"  Sample UIDs: {sample_uids[:5] if sample_uids else 'None'}")
                else:
                    logging.debug(f"No null dates found for {dest_table}.{dest_col}")
        except Exception as e:
            logging.warning(f"Could not fix {dest_col}: {e} - may have invalid date values")
            # Continue with next column

    if columns_processed == 0:
        logging.warning(f"No matching columns found between {source_table} and {dest_table}")
    else:
        logging.info(f"Processed {columns_processed} columns, fixed {columns_fixed} columns with data")


def _fix_dates_to_clean_table(source_table: str, dest_table: str, date_columns):
    """
    Fix dates when destination table has 'clean' in name
    Priority 1: VariableName.value -> variablename (case-insensitive)
    Priority 2: VariableName -> variablename (case-insensitive)
    Format: timestamps as 'YYYY-MM-DD HH:MI', dates as 'YYYY-MM-DD'
    Processes each column separately for easier error isolation.
    """
    logging.info(f"Fixing dates from {source_table} to clean table derived.{dest_table}")

    source_schema, source_name = source_table.split('.', 1) if '.' in source_table else ('derived', source_table)

    # Get columns from source table
    source_cols_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = '{source_schema}'
        AND table_name = '{source_name}';
    """

    source_cols_result = inject_sql_with_return(source_cols_query)
    source_cols = [row[0] for row in source_cols_result] if source_cols_result else []

    # Create mappings for source columns:
    # 1. Map columns with .value suffix: "VariableName.value" -> {"variablename": "VariableName.value"}
    # 2. Map columns without .value suffix: "VariableName" -> {"variablename": "VariableName"}
    source_cols_with_value = {}  # Priority 1: columns with .value
    source_cols_without_value = {}  # Priority 2: columns without .value

    for col in source_cols:
        if col.endswith('.value'):
            base_col = col[:-6]  # Remove '.value'
            source_cols_with_value[base_col.lower()] = col
        else:
            source_cols_without_value[col.lower()] = col

    # Process each date column separately
    columns_processed = 0
    columns_fixed = 0

    for col_info in date_columns:
        dest_col = col_info[0]
        data_type = col_info[1].lower()

        # Determine date format
        if 'timestamp' in data_type or ('time' in data_type and 'date' not in data_type):
            date_format = 'YYYY-MM-DD HH24:MI'
        else:
            date_format = 'YYYY-MM-DD'

        # Find matching source column with correct priority
        source_col = None
        dest_col_lower = dest_col.lower()

        # Priority 1: Look for "VariableName.value" in source (case-insensitive)
        if dest_col_lower in source_cols_with_value:
            source_col = source_cols_with_value[dest_col_lower]
            logging.debug(f"Priority 1 match: '{dest_col}' <- '{source_col}' (with .value)")
        # Priority 2: Look for exact match "VariableName" (case-insensitive, no .value)
        elif dest_col_lower in source_cols_without_value:
            source_col = source_cols_without_value[dest_col_lower]
            logging.debug(f"Priority 2 match: '{dest_col}' <- '{source_col}' (exact match)")
        else:
            logging.debug(f"No matching column found for '{dest_col}' in source table")
            continue

        dest_col_quoted = _quote_identifier(dest_col)
        source_col_quoted = _quote_identifier(source_col)

        # Build individual update query
        update_query = f"""
                WITH cleaned AS (
                    SELECT
                        s.uid,
                        s.unique_key,
                        TRIM(s.{source_col_quoted}::text) AS raw_val
                    FROM {source_schema}."{source_name}" s
                    WHERE s.{source_col_quoted} IS NOT NULL
                    AND s.{source_col_quoted}::text NOT IN ('', 'None')
                    AND LOWER(s.{source_col_quoted}::text) != 'nan'
                ),
                parsed AS (
                    SELECT
                        uid,
                        unique_key,
                        raw_val,
                        {_date_parse_case_sql('raw_val')} AS date_val
                    FROM cleaned
                ),
                updated AS (
                    UPDATE derived."{dest_table}" d
                    SET {dest_col_quoted} = TO_CHAR(p.date_val, '{date_format}')::timestamp
                    FROM parsed p
                    WHERE d.uid = p.uid
                    AND d.unique_key = p.unique_key
                    AND d.{dest_col_quoted} IS NULL
                    AND p.date_val IS NOT NULL
                    RETURNING d.uid
                )
                SELECT (SELECT COUNT(*) FROM updated) AS updated_count,
                    (SELECT ARRAY_AGG(DISTINCT uid ORDER BY uid) FROM (SELECT uid FROM updated LIMIT 5) sampled
                     WHERE uid IS NOT NULL) AS sample_uids;
            """
        try:
            result = inject_sql_with_return(update_query)
            if result and result[0]:
                count = result[0][0] if result[0][0] else 0
                sample_uids = result[0][1] if len(result[0]) > 1 and result[0][1] else []

                columns_processed += 1
                if count > 0:
                    columns_fixed += 1
                    logging.info(f"✓ Fixed {count} records in {dest_table}.{dest_col}")
                    logging.info(f"  Mapping: {dest_col} <- {source_col}")
                    logging.info(f"  Sample UIDs: {sample_uids[:5] if sample_uids else 'None'}")
                else:
                    logging.debug(f"No null dates found for {dest_table}.{dest_col}")
        except Exception as e:
            logging.warning(f"Could not fix {dest_col} <- {source_col}: {e} - may have invalid date values")
            # Continue with next column

    if columns_processed == 0:
        logging.warning(f"No matching columns found between {source_table} and {dest_table}")
    else:
        logging.info(f"Processed {columns_processed} columns, fixed {columns_fixed} columns with data")


def count_table_columns(table_name: str, schema: str = 'derived') -> dict:
    """
    Count total columns in a table, including dropped (ghost) columns.

    Args:
        table_name: Name of the table
        schema: Schema name (default: 'derived')

    Returns:
        Dict with 'active', 'dropped', and 'total' column counts
    """
    query = f"""
        SELECT
            COUNT(*) FILTER (WHERE NOT attisdropped) AS active_columns,
            COUNT(*) FILTER (WHERE attisdropped) AS dropped_columns,
            COUNT(*) AS total_columns
        FROM pg_attribute
        WHERE attrelid = '{schema}."{table_name}"'::regclass
        AND attnum > 0;
    """

    try:
        result = inject_sql_with_return(query)
        if result and result[0]:
            active, dropped, total = result[0]
            logging.info(f"Table {schema}.{table_name}: {active} active, {dropped} dropped, {total} total columns")

            if total >= 1500:
                logging.warning(f"⚠ Table {schema}.{table_name} is approaching the 1600 column limit!")

            return {
                'active': active,
                'dropped': dropped,
                'total': total
            }
    except Exception as e:
        logging.error(f"Error counting columns for {schema}.{table_name}: {e}")

    return {'active': 0, 'dropped': 0, 'total': 0}


def rebuild_table_dry_run(table_name: str, schema: str = 'derived'):
    """
    Dry run: Report what would happen during a rebuild WITHOUT actually rebuilding.

    Shows:
    - Current column counts (active, dropped, total)
    - Row count
    - Estimated space savings
    - What actions would be taken

    Args:
        table_name: Name of the table to analyze
        schema: Schema name (default: 'derived')

    Returns:
        Dict with analysis results
    """
    logging.info(f"=== DRY RUN: Rebuild Analysis for {schema}.{table_name} ===")

    # Check if table exists
    if not table_exists(schema, table_name):
        logging.error(f"Table {schema}.{table_name} does not exist")
        return {'error': 'Table not found', 'can_rebuild': False}

    # Get column counts
    col_info = count_table_columns(table_name, schema)

    # Get row count
    row_count_query = f'SELECT COUNT(*) FROM {schema}."{table_name}";'
    row_count_result = inject_sql_with_return(row_count_query)
    row_count = row_count_result[0][0] if row_count_result else 0

    # Calculate potential savings
    percent_used = (col_info['total'] / 1600) * 100
    slots_after_rebuild = col_info['active']
    slots_reclaimed = col_info['dropped']
    slots_available_after = 1600 - col_info['active']

    # Build report
    logging.info("")
    logging.info("="*60)
    logging.info("CURRENT STATE:")
    logging.info("="*60)
    logging.info(f"Table: {schema}.{table_name}")
    logging.info(f"Rows: {row_count:,}")
    logging.info(f"Active columns: {col_info['active']}")
    logging.info(f"Dropped (ghost) columns: {col_info['dropped']}")
    logging.info(f"Total columns: {col_info['total']}/1600 ({percent_used:.1f}%)")

    if col_info['dropped'] == 0:
        logging.info("")
        logging.info("No dropped columns found - rebuild not necessary")
        return {
            'can_rebuild': False,
            'reason': 'No dropped columns',
            'current': col_info,
            'row_count': row_count
        }

    logging.info("")
    logging.info("="*60)
    logging.info("AFTER REBUILD (PROJECTED):")
    logging.info("="*60)
    logging.info(f"Active columns: {slots_after_rebuild}")
    logging.info(f"Dropped columns: 0")
    logging.info(f"Total columns: {slots_after_rebuild}/1600 ({(slots_after_rebuild/1600)*100:.1f}%)")
    logging.info(f"Available slots: {slots_available_after}")

    logging.info("")
    logging.info("="*60)
    logging.info("ACTIONS THAT WOULD BE TAKEN:")
    logging.info("="*60)
    logging.info(f"1. Count original rows: {row_count:,}")
    logging.info(f"2. Create table {schema}.{table_name}_rebuild with {col_info['active']} columns")
    logging.info(f"3. Copy all {row_count:,} rows to rebuild table")
    logging.info(f"4. Verify row count matches ({row_count:,} rows)")
    logging.info(f"5. Rename {table_name} to {table_name}_backup")
    logging.info(f"6. Rename {table_name}_rebuild to {table_name}")
    logging.info(f"7. Drop {table_name}_backup")
    logging.info(f"8. Verify final state")

    logging.info("")
    logging.info("="*60)
    logging.info("BENEFITS:")
    logging.info("="*60)
    logging.info(f"Reclaim {slots_reclaimed} column slots")
    logging.info(f"Free up space from dropped columns")
    logging.info(f"Available capacity: {slots_available_after}/1600 slots")

    if col_info['total'] >= 1500:
        logging.warning("")
        logging.warning(" WARNING: Table is approaching 1600 column limit!")
        logging.warning("   Rebuild is STRONGLY recommended")

    logging.info("")
    logging.info("="*60)
    logging.info("TO EXECUTE ACTUAL REBUILD:")
    logging.info("="*60)
    logging.info(f"rebuild_table_to_remove_dropped_columns('{table_name}', '{schema}')")
    logging.info("")
    logging.info("OR with auto-rebuild:")
    logging.info(f"fix_column_limit_error('{table_name}', '{schema}', auto_rebuild=True)")
    logging.info("="*60)

    return {
        'can_rebuild': True,
        'reason': f'{slots_reclaimed} dropped columns to reclaim',
        'current': col_info,
        'row_count': row_count,
        'after_rebuild': {
            'active': slots_after_rebuild,
            'dropped': 0,
            'total': slots_after_rebuild,
            'available': slots_available_after
        },
        'slots_reclaimed': slots_reclaimed,
        'recommended': col_info['total'] >= 1500
    }


def rebuild_table_to_remove_dropped_columns(table_name: str, schema: str = 'derived'):
    """
    Rebuild a table to physically remove dropped (ghost) columns and reclaim space.

    This is necessary when approaching the 1600 column limit in PostgreSQL.
    Dropped columns still count toward the limit until the table is rebuilt.

    SECURITY FEATURES:
    - Transaction-based with automatic rollback on failure
    - Validates row count before and after
    - Keeps backup table if validation fails
    - Verifies column counts after rebuild

    Args:
        table_name: Name of the table to rebuild
        schema: Schema name (default: 'derived')

    Returns:
        True if rebuild successful, False otherwise
    """
    logging.info(f"Starting rebuild of {schema}.{table_name} to remove dropped columns")

    # Check if table exists
    if not table_exists(schema, table_name):
        logging.error(f"Table {schema}.{table_name} does not exist")
        return False

    # Get column counts BEFORE rebuild
    col_info_before = count_table_columns(table_name, schema)

    if col_info_before['dropped'] == 0:
        logging.info(f"No dropped columns found in {schema}.{table_name} - rebuild not necessary")
        return True

    logging.info(f"Found {col_info_before['dropped']} dropped columns to remove from {schema}.{table_name}")

    # Get row count BEFORE rebuild for validation
    row_count_query = f'SELECT COUNT(*) FROM {schema}."{table_name}";'
    row_count_result = inject_sql_with_return(row_count_query)
    original_row_count = row_count_result[0][0] if row_count_result else 0
    logging.info(f"Original table has {original_row_count} rows")

    # Rebuild with comprehensive safety measures
    rebuild_query = f'''
        DO $$
        DECLARE
            original_row_count BIGINT;
            rebuild_row_count BIGINT;
            backup_exists BOOLEAN := FALSE;
        BEGIN
            -- Step 1: Count original rows
            SELECT COUNT(*) INTO original_row_count FROM "{schema}"."{table_name}";
            RAISE NOTICE 'Original table has % rows', original_row_count;

            -- Step 2: Check if backup already exists (safety check)
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = '{schema}'
                AND table_name = '{table_name}_backup'
            ) INTO backup_exists;

            IF backup_exists THEN
                RAISE EXCEPTION 'Backup table "{schema}"."{table_name}_backup" already exists. Please remove it first.';
            END IF;

            -- Step 3: Create rebuild table with only active columns
            RAISE NOTICE 'Creating rebuild table...';
            CREATE TABLE "{schema}"."{table_name}_rebuild" AS
            SELECT * FROM "{schema}"."{table_name}";

            -- Step 4: Verify row count in rebuild table
            SELECT COUNT(*) INTO rebuild_row_count FROM "{schema}"."{table_name}_rebuild";
            RAISE NOTICE 'Rebuild table has % rows', rebuild_row_count;

            IF rebuild_row_count != original_row_count THEN
                RAISE EXCEPTION 'Row count mismatch! Original: %, Rebuild: %', original_row_count, rebuild_row_count;
            END IF;

            -- Step 5: Rename original to backup (safety measure)
            RAISE NOTICE 'Renaming original to backup...';
            ALTER TABLE "{schema}"."{table_name}"
            RENAME TO "{table_name}_backup";

            -- Step 6: Rename rebuild to original name
            RAISE NOTICE 'Activating rebuild table...';
            ALTER TABLE "{schema}"."{table_name}_rebuild"
            RENAME TO "{table_name}";

            -- Step 7: Drop backup (only after successful rename)
            RAISE NOTICE 'Dropping backup table...';
            DROP TABLE "{schema}"."{table_name}_backup";

            RAISE NOTICE '✓ Successfully rebuilt table "{schema}"."{table_name}"';

        EXCEPTION
            WHEN OTHERS THEN
                -- Comprehensive rollback
                RAISE WARNING 'Error during rebuild: %', SQLERRM;

                -- Try to restore from backup if it exists
                IF EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE table_schema = '{schema}'
                    AND table_name = '{table_name}_backup'
                ) THEN
                    -- If new table exists, drop it
                    DROP TABLE IF EXISTS "{schema}"."{table_name}";

                    -- Restore from backup
                    ALTER TABLE "{schema}"."{table_name}_backup"
                    RENAME TO "{table_name}";

                    RAISE NOTICE 'Restored original table from backup';
                END IF;

                -- Clean up rebuild table if it exists
                DROP TABLE IF EXISTS "{schema}"."{table_name}_rebuild";

                -- Re-raise the exception
                RAISE EXCEPTION 'Failed to rebuild table: %', SQLERRM;
        END $$;
    '''

    try:
        logging.info("Executing rebuild with transaction safety...")
        inject_sql_procedure(rebuild_query, f"REBUILD TABLE {schema}.{table_name}")

        # Verify the rebuild
        logging.info("Verifying rebuild...")

        # Check row count AFTER rebuild
        row_count_after_result = inject_sql_with_return(row_count_query)
        new_row_count = row_count_after_result[0][0] if row_count_after_result else 0

        if new_row_count != original_row_count:
            logging.error(f"❌ Row count mismatch! Before: {original_row_count}, After: {new_row_count}")
            return False

        # Check column counts AFTER rebuild
        col_info_after = count_table_columns(table_name, schema)

        logging.info(f"✓ Rebuild complete and verified")
        logging.info(f"  Rows: {new_row_count} (unchanged)")
        logging.info(f"  Active columns: {col_info_after['active']}")
        logging.info(f"  Dropped columns: {col_info_after['dropped']}")
        logging.info(f"  Reclaimed {col_info_before['dropped']} column slots")

        if col_info_after['dropped'] > 0:
            logging.warning(f"⚠ Still have {col_info_after['dropped']} dropped columns after rebuild")

        return True

    except Exception as e:
        logging.error(f"❌ Error rebuilding table {schema}.{table_name}: {e}")
        logging.error(f"   Original table should be intact")
        return False


def fix_column_limit_error(table_name: str, schema: str = 'derived', auto_rebuild: bool = False):
    """
    Diagnose and optionally fix PostgreSQL's 1600 column limit error.

    When you see: "tables can have at most 1600 columns"
    This function:
    1. Checks current column usage
    2. Identifies dropped columns taking up space
    3. Optionally rebuilds the table to reclaim space

    Args:
        table_name: Name of the table
        schema: Schema name (default: 'derived')
        auto_rebuild: If True, automatically rebuild if dropped columns exist

    Returns:
        True if issue resolved, False otherwise
    """
    logging.info(f"Diagnosing column limit issue for {schema}.{table_name}")

    col_info = count_table_columns(table_name, schema)

    if col_info['total'] == 0:
        logging.error(f"Table {schema}.{table_name} not found or has no columns")
        return False

    # Report status
    percent_used = (col_info['total'] / 1600) * 100
    logging.info(f"Column usage: {col_info['total']}/1600 ({percent_used:.1f}%)")
    logging.info(f"  - Active columns: {col_info['active']}")
    logging.info(f"  - Dropped columns (ghost): {col_info['dropped']}")

    if col_info['total'] < 1600:
        logging.info("✓ Table is below the 1600 column limit")
        if col_info['dropped'] > 0:
            logging.info(f"  However, {col_info['dropped']} dropped columns can be reclaimed")

    # Provide recommendations
    if col_info['dropped'] > 0:
        logging.info("\n" + "="*60)
        logging.info("RECOMMENDATIONS:")
        logging.info("="*60)
        logging.info(f"1. You have {col_info['dropped']} dropped columns counting toward the limit")
        logging.info(f"2. Rebuilding the table will reclaim {col_info['dropped']} column slots")
        logging.info(f"3. After rebuild, you'll have {1600 - col_info['active']} slots available")

        if auto_rebuild:
            logging.info("\nAuto-rebuild enabled - proceeding with table rebuild...")
            return rebuild_table_to_remove_dropped_columns(table_name, schema)
        else:
            logging.info(f"\nTo see detailed analysis WITHOUT rebuilding:")
            logging.info(f"  rebuild_table_dry_run('{table_name}', '{schema}')")
            logging.info(f"\nTo fix manually:")
            logging.info(f"  rebuild_table_to_remove_dropped_columns('{table_name}', '{schema}')")
            logging.info("\nOr enable auto-rebuild:")
            logging.info(f"  fix_column_limit_error('{table_name}', '{schema}', auto_rebuild=True)")
    else:
        logging.warning("No dropped columns found - the table genuinely has too many columns")
        logging.warning("Consider:")
        logging.warning("  1. Normalizing the schema (split into multiple related tables)")
        logging.warning("  2. Moving rarely-used columns to a separate table")
        logging.warning("  3. Using JSONB for semi-structured data")

    return col_info['dropped'] > 0


def backfill_renamed_keys(table_name: str, renames: list, schema: str = 'derived') -> int:
    """
    Move already-processed raw field data from a renamed key's old .value/.label
    columns into the new key's columns, wherever the new key is still empty.

    This is the historical counterpart to coalesce_renamed_keys(): that function
    fixes up a dataframe as it's being ingested, but rows written to `table_name`
    in earlier pipeline runs (before a rename existed, or before the new key's
    column was even created) never went through it and are left with the value
    sitting only under the old key. This walks `table_name` directly and moves it.

    Idempotent and safe to call on every pipeline run: it only fills rows where
    the new key is NULL, so re-running it after the data has already moved (or
    before the new column exists at all) is a no-op. Once a table is fully
    migrated, each rename/suffix costs one cheap EXISTS check (no write, no
    lock escalation) instead of an unconditional UPDATE every run.

    Args:
        table_name: Table to fix, e.g. 'discharges'
        renames: list of (old_key, new_key) base-key pairs (without .value/.label)
        schema: Schema name (default: 'derived')

    Returns:
        Number of (old_key, new_key, suffix) columns actually backfilled
    """
    if not table_exists(schema, table_name):
        return 0

    backfilled = 0

    for old_key, new_key in renames:
        for suffix in ('value', 'label'):
            old_col = f'{old_key}.{suffix}'
            new_col = f'{new_key}.{suffix}'

            column_check_query = f"""
                SELECT
                    bool_or(column_name = '{_escape_sql_literal(old_col)}') AS has_old,
                    bool_or(column_name = '{_escape_sql_literal(new_col)}') AS has_new,
                    max(data_type) FILTER (WHERE column_name = '{_escape_sql_literal(old_col)}') AS old_type,
                    max(data_type) FILTER (WHERE column_name = '{_escape_sql_literal(new_col)}') AS new_type
                FROM information_schema.columns
                WHERE table_schema = '{_escape_sql_literal(schema)}'
                AND table_name = '{_escape_sql_literal(table_name)}'
                AND column_name IN ('{_escape_sql_literal(old_col)}', '{_escape_sql_literal(new_col)}');
            """
            try:
                result = inject_sql_with_return(column_check_query)
            except Exception as ex:
                logging.warning(
                    "Could not check columns for %s -> %s on %s.%s: %s",
                    old_col, new_col, schema, table_name, ex,
                )
                continue

            has_old, has_new, old_type, new_type = result[0] if result else (False, False, None, None)
            if not (has_old and has_new):
                continue

            needs_backfill_query = f'''
                SELECT EXISTS (
                    SELECT 1
                    FROM {schema}.{_quote_identifier(table_name)}
                    WHERE {_quote_identifier(new_col)} IS NULL
                      AND {_quote_identifier(old_col)} IS NOT NULL
                );
            '''
            try:
                needs_result = inject_sql_with_return(needs_backfill_query)
            except Exception as ex:
                logging.warning(
                    "Could not check whether %s.%s needs backfilling %s -> %s: %s",
                    schema, table_name, old_col, new_col, ex,
                )
                continue

            if not (needs_result and needs_result[0][0]):
                continue

            source_expr = _quote_identifier(old_col)
            if old_type == 'text' and new_type in ('timestamp without time zone', 'timestamp with time zone', 'date'):
                source_expr += f'::{new_type}'

            update_query = f'''
                UPDATE {schema}.{_quote_identifier(table_name)}
                SET {_quote_identifier(new_col)} = {source_expr}
                WHERE {_quote_identifier(new_col)} IS NULL
                  AND {_quote_identifier(old_col)} IS NOT NULL;;
            '''
            try:
                inject_sql(update_query, f'backfill-renamed-key-{table_name}-{new_key}-{suffix}')
                backfilled += 1
                logging.info(
                    "Backfilled %s.%s.\"%s\" from \"%s\" for already-processed rows",
                    schema, table_name, new_col, old_col,
                )
            except Exception as ex:
                if old_type == 'text' and new_type in ('timestamp without time zone', 'timestamp with time zone', 'date'):
                    try:
                        pending_rows = inject_sql_with_return(f'''
                            SELECT ctid::text FROM {schema}.{_quote_identifier(table_name)}
                            WHERE {_quote_identifier(new_col)} IS NULL
                              AND {_quote_identifier(old_col)} IS NOT NULL;
                        ''')
                        row_ids = [row[0] for row in pending_rows if re.fullmatch(r'\(\d+,\d+\)', row[0])]

                        def update_rows(subset):
                            tids = ', '.join(f"'{tid}'::tid" for tid in subset)
                            return f'''
                                UPDATE {schema}.{_quote_identifier(table_name)}
                                SET {_quote_identifier(new_col)} = {source_expr}
                                WHERE ctid IN ({tids})
                                  AND {_quote_identifier(new_col)} IS NULL
                                  AND {_quote_identifier(old_col)} IS NOT NULL;;
                            '''

                        written = failed = 0
                        for start in range(0, len(row_ids), 1000):
                            batch_written, batch_failed = execute_rows_with_fallback(
                                row_ids[start:start + 1000], update_rows,
                                f'backfill-renamed-key-{table_name}-{new_key}-{suffix}',
                                row_ids[start:start + 1000],
                            )
                            written += batch_written
                            failed += batch_failed
                        if written:
                            backfilled += 1
                        logging.warning('Backfill %s.%s.%s: %s row(s) updated, %s row(s) skipped',
                                        schema, table_name, new_col, written, failed)
                        continue
                    except Exception as retry_error:
                        logging.warning('Row-level backfill retry failed for %s.%s.%s: %s (SQLSTATE %s)',
                                        schema, table_name, new_col, type(retry_error).__name__,
                                        getattr(retry_error, 'pgcode', None))
                logging.warning(
                    "Failed to backfill \"%s\" -> \"%s\" on %s.%s: %s (SQLSTATE %s)",
                    old_col, new_col, schema, table_name, type(ex).__name__,
                    getattr(ex, 'pgcode', None),
                )

    return backfilled


def backfill_all_legacy_key_renames(schema: str = 'derived') -> int:
    """
    Run backfill_renamed_keys() for every table registered in LEGACY_KEY_RENAMES.

    Intended to run once per pipeline invocation, as early as possible (before
    tidy_data/join/clean steps read these tables), so that legacy-keyed data
    from prior runs is uniformly available under the current key by the time
    everything downstream reads it.

    Returns:
        Total number of (table, old_key, new_key, suffix) columns backfilled
    """
    total_backfilled = 0
    for table_name, renames in LEGACY_KEY_RENAMES.items():
        try:
            total_backfilled += backfill_renamed_keys(table_name, renames, schema)
        except Exception as ex:
            logging.warning("Legacy key backfill failed for %s.%s: %s", schema, table_name, ex)

    if total_backfilled:
        logging.info("Legacy key backfill: %s column(s) updated across %s table(s)",
                      total_backfilled, len(LEGACY_KEY_RENAMES))

    return total_backfilled


# clean_* table -> the base derived table process_dataframe_with_types() built it from.
CLEAN_TABLE_SOURCES = {
    'clean_discharges': 'discharges',
    'clean_baseline': 'baseline',
    'clean_maternal_outcomes': 'maternal_outcomes',
}


def backfill_clean_table_renamed_keys(
    clean_table: str,
    base_table: str,
    renames: list,
    match_columns=('uid', 'facility', 'unique_key'),
    schema: str = 'derived',
) -> int:
    """
    Move already-processed data into a clean_* table's lowercase columns,
    sourced from its base derived table, for rows a prior run left NULL.

    process_dataframe_with_types() (conf/common/scripts.py) builds clean_*
    tables by lowercasing raw base keys, so two differently-cased raw keys for
    the same field (e.g. "NeoTreeOutcome"/"NeotreeOutcome") land on the same
    clean column. Before that function was fixed to coalesce instead of
    overwrite, whichever key was processed last silently clobbered the other's
    data -- and because clean_* tables are only ever appended to incrementally
    (never reprocessed), those rows are stuck with a wrong/NULL value forever
    unless repaired directly. This does that repair, matching rows between the
    two tables on `match_columns`.

    For each (old_key, new_key) rename, the source value is
    COALESCE(base."<new_key>.<suffix>", base."<old_key>.<suffix>"), so this is
    correct whether or not backfill_renamed_keys() has already filled the base
    table's new-key column. The clean column is only touched where it is
    currently NULL, so this is idempotent and safe to run every pipeline run.
    Once fully migrated, each rename/suffix costs one cheap EXISTS check
    instead of an unconditional UPDATE every run.

    The source subquery is deduplicated (DISTINCT ON match_columns, tie-broken
    by ctid) before the join: match_columns isn't a DB-enforced unique key on
    the base table, only a best-effort periodic dedup, so without this an
    UPDATE...FROM join could match a clean row to more than one base row and
    silently pick an arbitrary one.

    Args:
        clean_table: e.g. 'clean_discharges'
        base_table: e.g. 'discharges'
        renames: list of (old_key, new_key) base-key pairs (without .value/.label)
        match_columns: columns identifying the same record in both tables
        schema: Schema name (default: 'derived')

    Returns:
        Number of clean columns actually backfilled
    """
    if not (table_exists(schema, clean_table) and table_exists(schema, base_table)):
        return 0

    backfilled = 0

    for old_key, new_key in renames:
        for suffix, clean_suffix in (('value', ''), ('label', '_label')):
            old_col = f'{old_key}.{suffix}'
            new_col = f'{new_key}.{suffix}'
            clean_col = f'{new_key.lower()}{clean_suffix}'

            column_check_query = f"""
                SELECT
                    bool_or(table_name = '{_escape_sql_literal(base_table)}' AND column_name = '{_escape_sql_literal(old_col)}') AS has_old,
                    bool_or(table_name = '{_escape_sql_literal(base_table)}' AND column_name = '{_escape_sql_literal(new_col)}') AS has_new,
                    bool_or(table_name = '{_escape_sql_literal(clean_table)}' AND column_name = '{_escape_sql_literal(clean_col)}') AS has_clean
                FROM information_schema.columns
                WHERE table_schema = '{_escape_sql_literal(schema)}'
                AND table_name IN ('{_escape_sql_literal(base_table)}', '{_escape_sql_literal(clean_table)}')
                AND column_name IN ('{_escape_sql_literal(old_col)}', '{_escape_sql_literal(new_col)}', '{_escape_sql_literal(clean_col)}');
            """
            try:
                result = inject_sql_with_return(column_check_query)
            except Exception as ex:
                logging.warning(
                    "Could not check columns for %s.%s -> %s.%s: %s",
                    base_table, old_key, clean_table, clean_col, ex,
                )
                continue

            has_old, has_new, has_clean = result[0] if result else (False, False, False)
            if not has_clean or not (has_old or has_new):
                continue

            source_cols = [col for col, present in ((new_col, has_new), (old_col, has_old)) if present]
            if len(source_cols) == 1:
                source_expr = f'b.{_quote_identifier(source_cols[0])}'
            else:
                # The renamed pair can have different types on the base table
                # (e.g. timestamp vs text), and COALESCE refuses to mix them
                # ("COALESCE types timestamp without time zone and text cannot be
                # matched"). Compare as text in that case; the UPDATE casts the
                # result back to the clean column's type.
                try:
                    type_rows = inject_sql_with_return(f"""
                        SELECT column_name, data_type FROM information_schema.columns
                        WHERE table_schema = '{_escape_sql_literal(schema)}'
                        AND table_name = '{_escape_sql_literal(base_table)}'
                        AND column_name IN ({', '.join("'" + _escape_sql_literal(c) + "'" for c in source_cols)});
                    """)
                except Exception as ex:
                    logging.warning("Could not read source column types for %s.%s: %s", base_table, clean_col, ex)
                    continue
                source_types = {row[0]: row[1] for row in (type_rows or [])}
                mixed_types = len(set(source_types.values())) > 1
                source_expr = 'COALESCE(' + ', '.join(
                    f'b.{_quote_identifier(c)}::text' if mixed_types else f'b.{_quote_identifier(c)}'
                    for c in source_cols
                ) + ')'

            target_type_query = f"""
                SELECT data_type FROM information_schema.columns
                WHERE table_schema = '{_escape_sql_literal(schema)}' AND table_name = '{_escape_sql_literal(clean_table)}'
                AND column_name = '{_escape_sql_literal(clean_col)}' LIMIT 1;
            """
            try:
                type_result = inject_sql_with_return(target_type_query)
            except Exception as ex:
                logging.warning("Could not determine type of %s.%s: %s", clean_table, clean_col, ex)
                continue
            target_type = type_result[0][0] if type_result else 'text'

            match_clause = ' AND '.join(
                f'c.{_quote_identifier(col)} = s.{_quote_identifier(col)}' for col in match_columns
            )
            select_match_cols = ', '.join(f'b.{_quote_identifier(col)}' for col in match_columns)
            distinct_on_cols = ', '.join(f'b.{_quote_identifier(col)}' for col in match_columns)
            join_clause = ' AND '.join(
                f'c.{_quote_identifier(col)} = b.{_quote_identifier(col)}' for col in match_columns
            )

            needs_backfill_query = f'''
                SELECT EXISTS (
                    SELECT 1
                    FROM {schema}.{_quote_identifier(clean_table)} c
                    JOIN {schema}.{_quote_identifier(base_table)} b ON {join_clause}
                    WHERE c.{_quote_identifier(clean_col)} IS NULL
                      AND {source_expr} IS NOT NULL
                );
            '''
            try:
                needs_result = inject_sql_with_return(needs_backfill_query)
            except Exception as ex:
                logging.warning(
                    "Could not check whether %s.%s needs backfilling from %s: %s",
                    clean_table, clean_col, base_table, ex,
                )
                continue

            if not (needs_result and needs_result[0][0]):
                continue

            update_query = f'''
                UPDATE {schema}.{_quote_identifier(clean_table)} c
                SET {_quote_identifier(clean_col)} = s.src_val::{target_type}
                FROM (
                    SELECT DISTINCT ON ({distinct_on_cols})
                        {select_match_cols}, {source_expr} AS src_val
                    FROM {schema}.{_quote_identifier(base_table)} b
                    WHERE {source_expr} IS NOT NULL
                    ORDER BY {distinct_on_cols}, b.ctid DESC
                ) s
                WHERE {match_clause}
                  AND c.{_quote_identifier(clean_col)} IS NULL
                  AND s.src_val IS NOT NULL;;
            '''
            try:
                inject_sql(update_query, f'backfill-clean-{clean_table}-{clean_col}')
                backfilled += 1
                logging.info(
                    "Backfilled %s.%s.%s from %s.%s (already-processed rows)",
                    schema, clean_table, clean_col, base_table, source_cols,
                )
            except Exception as ex:
                logging.warning(
                    "Failed to backfill %s.%s from %s.%s: %s",
                    clean_table, clean_col, base_table, source_cols, ex,
                )

    return backfilled


def backfill_all_legacy_key_renames_in_clean_tables(schema: str = 'derived') -> int:
    """
    Run backfill_clean_table_renamed_keys() for every clean_* table registered
    in CLEAN_TABLE_SOURCES, using the renames registered for its base table in
    LEGACY_KEY_RENAMES.

    Returns:
        Total number of clean columns backfilled across all clean_* tables
    """
    total_backfilled = 0
    for clean_table, base_table in CLEAN_TABLE_SOURCES.items():
        renames = LEGACY_KEY_RENAMES.get(base_table, [])
        if not renames:
            continue
        try:
            total_backfilled += backfill_clean_table_renamed_keys(clean_table, base_table, renames, schema=schema)
        except Exception as ex:
            logging.warning("Legacy key backfill failed for %s.%s: %s", schema, clean_table, ex)

    if total_backfilled:
        logging.info("Legacy key backfill (clean tables): %s column(s) updated across %s table(s)",
                      total_backfilled, len(CLEAN_TABLE_SOURCES))

    return total_backfilled


def backfill_value_changes(table_name: str, column: str, mapping: dict, schema: str = 'derived') -> int:
    """
    Rewrite already-persisted values in one column from their old to their new
    form (mapping = {old: new}), matching on the column's text form.

    Historical counterpart to apply_value_changes(): rows written in earlier
    runs never went through it. Naturally idempotent -- once rewritten, no row
    holds an old value any more -- and gated on a cheap EXISTS so a fully
    migrated column costs one read, not a write. Missing tables/columns are
    skipped.

    Returns:
        Number of rows' worth of columns backfilled (1 if an UPDATE ran, else 0)
    """
    if not mapping or not table_exists(schema, table_name):
        return 0

    try:
        type_result = inject_sql_with_return(f"""
            SELECT data_type FROM information_schema.columns
            WHERE table_schema = '{_escape_sql_literal(schema)}'
            AND table_name = '{_escape_sql_literal(table_name)}'
            AND column_name = '{_escape_sql_literal(column)}' LIMIT 1;
        """)
    except Exception as ex:
        logging.warning("Could not check column %s.%s.%s: %s", schema, table_name, column, ex)
        return 0
    if not type_result:
        return 0
    target_type = type_result[0][0]

    col = _quote_identifier(column)
    qualified = f'{schema}.{_quote_identifier(table_name)}'
    old_list = ', '.join(f"'{_escape_sql_literal(str(old))}'" for old in mapping)
    case_expr = 'CASE ' + ' '.join(
        f"WHEN {col}::text = '{_escape_sql_literal(str(old))}' THEN '{_escape_sql_literal(str(new))}'"
        for old, new in mapping.items()
    ) + f' END::{target_type}'

    try:
        needs_result = inject_sql_with_return(
            f"SELECT EXISTS (SELECT 1 FROM {qualified} WHERE {col}::text IN ({old_list}));"
        )
    except Exception as ex:
        logging.warning("Could not check whether %s.%s.%s needs value changes: %s", schema, table_name, column, ex)
        return 0
    if not (needs_result and needs_result[0][0]):
        return 0

    try:
        inject_sql(
            f"UPDATE {qualified} SET {col} = {case_expr} WHERE {col}::text IN ({old_list});;",
            f'backfill-value-changes-{table_name}-{column}',
        )
        logging.info("Backfilled value changes on %s.%s.\"%s\"", schema, table_name, column)
        return 1
    except Exception as ex:
        logging.warning("Failed to backfill value changes on %s.%s.%s: %s", schema, table_name, column, ex)
        return 0


def backfill_all_legacy_value_changes(schema: str = 'derived') -> int:
    """
    Run backfill_value_changes() for every table/key registered in
    LEGACY_VALUE_CHANGES: the base table's "<key>.value"/"<key>.label" columns
    and the matching lowercase "<key>"/"<key>_label" columns of any clean_*
    table built from it (CLEAN_TABLE_SOURCES).

    Returns:
        Total number of columns backfilled
    """
    total = 0
    clean_tables_by_base = {}
    for clean_table, base_table in CLEAN_TABLE_SOURCES.items():
        clean_tables_by_base.setdefault(base_table, []).append(clean_table)

    for table_name, keys in LEGACY_VALUE_CHANGES.items():
        for key, by_suffix in keys.items():
            for suffix, mapping in by_suffix.items():
                targets = [(table_name, f'{key}.{suffix}')]
                clean_col = key.lower() + ('_label' if suffix == 'label' else '')
                targets += [(clean, clean_col) for clean in clean_tables_by_base.get(table_name, [])]
                for target_table, target_col in targets:
                    try:
                        total += backfill_value_changes(target_table, target_col, mapping, schema)
                    except Exception as ex:
                        logging.warning("Value change backfill failed for %s.%s.%s: %s",
                                        schema, target_table, target_col, ex)

    if total:
        logging.info("Legacy value change backfill: %s column(s) updated", total)
    return total


def _run_values_update(update_sql: str, mapping: list) -> None:
    """Run an `UPDATE ... FROM (VALUES %s) AS v(...)` statement via execute_values."""
    if not engine or not execute_values:
        raise RuntimeError("Database engine and psycopg2 not initialized")

    raw_conn = engine.raw_connection()  # type: ignore[union-attr]
    try:
        cur = raw_conn.cursor()  # type: ignore[union-attr]
        try:
            execute_values(cur, update_sql, mapping)
            raw_conn.commit()  # type: ignore[union-attr]
        except Exception:
            raw_conn.rollback()  # type: ignore[union-attr]
            raise
        finally:
            cur.close()
    finally:
        raw_conn.close()  # type: ignore[union-attr]


CONFIDENTIAL_HASH_BACKFILL_TRACKING_TABLE = "confidential_hash_backfill_tracker"


def _ensure_confidential_hash_backfill_tracking_table():
    inject_sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS scratch;;
        CREATE TABLE IF NOT EXISTS scratch.{CONFIDENTIAL_HASH_BACKFILL_TRACKING_TABLE} (
            table_schema TEXT NOT NULL,
            table_name TEXT NOT NULL,
            value_column TEXT NOT NULL,
            done_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (table_schema, table_name, value_column)
        );;
        """,
        "ENSURE CONFIDENTIAL HASH BACKFILL TRACKING TABLE",
    )


def _is_confidential_hash_backfill_done(schema: str, table_name: str, value_col: str) -> bool:
    try:
        result = inject_sql_with_return(
            f"""
            SELECT EXISTS (
                SELECT 1 FROM scratch.{CONFIDENTIAL_HASH_BACKFILL_TRACKING_TABLE}
                WHERE table_schema = '{_escape_sql_literal(schema)}'
                AND table_name = '{_escape_sql_literal(table_name)}'
                AND value_column = '{_escape_sql_literal(value_col)}'
            );
            """
        )
        return bool(result and result[0][0])
    except Exception:
        # Tracking table doesn't exist yet (fresh database) -- nothing is done.
        return False


def _mark_confidential_hash_backfill_done(schema: str, table_name: str, value_col: str) -> None:
    _ensure_confidential_hash_backfill_tracking_table()
    inject_sql(
        f"""
        INSERT INTO scratch.{CONFIDENTIAL_HASH_BACKFILL_TRACKING_TABLE}
            (table_schema, table_name, value_column, done_at)
        VALUES (
            '{_escape_sql_literal(schema)}',
            '{_escape_sql_literal(table_name)}',
            '{_escape_sql_literal(value_col)}',
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (table_schema, table_name, value_column)
        DO UPDATE SET done_at = CURRENT_TIMESTAMP;;
        """,
        f'mark-confidential-hash-backfill-done-{table_name}-{value_col}',
    )


def backfill_hash_confidential_key_columns(
    table_name: str,
    value_col: str,
    label_col: str,
    schema: str = 'derived',
) -> int:
    """
    Migrate one confidential_label_only field's already-persisted data to the
    representation hash_confidential_value() (conf/common/sql_functions.py)
    produces on ingest: `value_col` hashed with SHA256, `label_col` NULL.

    Shared core for both the raw exploded "<Key>.value"/"<Key>.label" columns
    on a script's derived table (see backfill_hash_confidential_key()) and
    the lowercased "<key>"/"<key>_label" columns process_dataframe_with_types()
    (conf/common/scripts.py) copies them into on that script's clean_* table
    (see backfill_clean_table_hash_confidential_key()) -- clean_* tables are
    only ever appended to incrementally (read_derived_data_query()'s NOT
    EXISTS condition skips rows already present), so a row copied in before
    hash_confidential_value() existed is never revisited by the normal
    pipeline flow and needs this same fix applied directly to it too.

    Idempotent and safe to call on every pipeline run: the value is re-hashed
    only where it isn't already a 64-character SHA256 hex digest (whether the
    mobile app hashed it itself or a prior run of this backfill already did),
    and the label is only touched while still non-NULL.

    Once a (schema, table_name, value_col) is confirmed to need no more work,
    it's recorded in scratch.confidential_hash_backfill_tracker and every
    later call returns immediately without issuing a single query against the
    (potentially huge) target table -- without this, even after every row is
    hashed, each pipeline run would still pay for a full scan of `value_col`
    forever just to confirm there's nothing left to do.

    The value backfill re-hashes each *distinct* not-yet-hashed value once
    (via hash_confidential_value(), so the same input always produces the
    same digest) and joins that mapping back on the value itself, rather than
    hashing per row -- these keys are heavily duplicated (repeat clinician
    IDs/signatures), so this is typically a small mapping applied to a much
    larger set of rows.

    Args:
        table_name: Table to fix, e.g. 'discharges' or 'clean_discharges'
        value_col: Column holding the confidential value, e.g. 'HCWID.value' or 'hcwid'
        label_col: Column holding its label, e.g. 'HCWID.label' or 'hcwid_label'
        schema: Schema name (default: 'derived')

    Returns:
        Number of columns actually backfilled (0, 1, or 2)
    """
    if _is_confidential_hash_backfill_done(schema, table_name, value_col):
        return 0

    if not table_exists(schema, table_name):
        return 0

    qualified_table_name = f'{schema}.{_quote_identifier(table_name)}'
    backfilled = 0

    column_check_query = f"""
        SELECT
            bool_or(column_name = '{_escape_sql_literal(value_col)}') AS has_value,
            bool_or(column_name = '{_escape_sql_literal(label_col)}') AS has_label
        FROM information_schema.columns
        WHERE table_schema = '{_escape_sql_literal(schema)}'
        AND table_name = '{_escape_sql_literal(table_name)}'
        AND column_name IN ('{_escape_sql_literal(value_col)}', '{_escape_sql_literal(label_col)}');
    """
    try:
        result = inject_sql_with_return(column_check_query)
    except Exception as ex:
        logging.warning(
            "Could not check columns \"%s\"/\"%s\" on %s.%s: %s",
            value_col, label_col, schema, table_name, ex,
        )
        return 0

    has_value, has_label = result[0] if result else (False, False)

    # Tracked so a fully-clean table/column gets marked done below even when
    # this run found nothing to fix -- not just when it successfully fixed something.
    value_clean = True
    if has_value:
        value_clean = False
        needs_hash_query = f'''
            SELECT EXISTS (
                SELECT 1 FROM {qualified_table_name}
                WHERE {_quote_identifier(value_col)} IS NOT NULL
                  AND {_quote_identifier(value_col)} !~* '^[0-9a-f]{{64}}$'
            );
        '''
        try:
            needs_result = inject_sql_with_return(needs_hash_query)
        except Exception as ex:
            logging.warning(
                "Could not check whether %s.%s.\"%s\" needs hashing: %s",
                schema, table_name, value_col, ex,
            )
            needs_result = None

        if not (needs_result and needs_result[0][0]):
            value_clean = True
        else:
            unhashed_values_query = f'''
                SELECT DISTINCT {_quote_identifier(value_col)}
                FROM {qualified_table_name}
                WHERE {_quote_identifier(value_col)} IS NOT NULL
                  AND {_quote_identifier(value_col)} !~* '^[0-9a-f]{{64}}$';
            '''
            try:
                unhashed_rows = inject_sql_with_return(unhashed_values_query)
            except Exception as ex:
                logging.warning(
                    "Could not scan %s.%s.\"%s\" for confidential hash backfill: %s",
                    schema, table_name, value_col, ex,
                )
                unhashed_rows = None

            if unhashed_rows:
                mapping = [
                    (str(raw_value), hash_confidential_value(raw_value))
                    for (raw_value,) in unhashed_rows
                ]
                update_query = f'''
                    UPDATE {qualified_table_name} AS t
                    SET {_quote_identifier(value_col)} = v.new_val
                    FROM (VALUES %s) AS v(old_val, new_val)
                    WHERE t.{_quote_identifier(value_col)} = v.old_val;
                '''
                try:
                    _run_values_update(update_query, mapping)
                    backfilled += 1
                    value_clean = True
                    logging.info(
                        "Re-hashed %s distinct value(s) for %s.%s.\"%s\"",
                        len(mapping), schema, table_name, value_col,
                    )
                except Exception as ex:
                    logging.warning(
                        "Failed to re-hash \"%s\" on %s.%s: %s",
                        value_col, schema, table_name, ex,
                    )

    label_clean = True
    if has_label:
        label_clean = False
        needs_null_query = f'''
            SELECT EXISTS (
                SELECT 1 FROM {qualified_table_name}
                WHERE {_quote_identifier(label_col)} IS NOT NULL
            );
        '''
        try:
            needs_result = inject_sql_with_return(needs_null_query)
        except Exception as ex:
            logging.warning(
                "Could not check whether %s.%s.\"%s\" needs nulling: %s",
                schema, table_name, label_col, ex,
            )
            needs_result = None

        if not (needs_result and needs_result[0][0]):
            label_clean = True
        else:
            null_query = f'''
                UPDATE {qualified_table_name}
                SET {_quote_identifier(label_col)} = NULL
                WHERE {_quote_identifier(label_col)} IS NOT NULL;;
            '''
            try:
                inject_sql(null_query, f'backfill-hash-null-label-{table_name}-{label_col}')
                backfilled += 1
                label_clean = True
                logging.info(
                    "Nulled confidential_label_only label %s.%s.\"%s\"",
                    schema, table_name, label_col,
                )
            except Exception as ex:
                logging.warning(
                    "Failed to null \"%s\" on %s.%s: %s",
                    label_col, schema, table_name, ex,
                )

    if value_clean and label_clean:
        try:
            _mark_confidential_hash_backfill_done(schema, table_name, value_col)
        except Exception as ex:
            logging.warning(
                "Could not record confidential hash backfill completion for %s.%s.\"%s\": %s",
                schema, table_name, value_col, ex,
            )

    return backfilled


def backfill_hash_confidential_key(table_name: str, key: str, schema: str = 'derived') -> int:
    """
    Backfill a script derived table's raw exploded "<key>.value"/"<key>.label"
    columns for one confidential_label_only key. See
    backfill_hash_confidential_key_columns() for the shared implementation,
    idempotency and completion-tracking details.

    Args:
        table_name: Table to fix, e.g. 'discharges'
        key: Base field key (without .value/.label), e.g. 'HCWID'
        schema: Schema name (default: 'derived')
    """
    return backfill_hash_confidential_key_columns(table_name, f'{key}.value', f'{key}.label', schema)


def backfill_clean_table_hash_confidential_key(clean_table: str, key: str, schema: str = 'derived') -> int:
    """
    Backfill a clean_* table's lowercased "<key>"/"<key>_label" columns for
    one confidential_label_only key -- the columns
    process_dataframe_with_types() (conf/common/scripts.py) copies a script
    derived table's "<Key>.value"/"<Key>.label" into. Rows already copied
    into a clean_* table are never reprocessed by the normal pipeline flow
    (see backfill_hash_confidential_key_columns()'s docstring), so this
    dedicated backfill is what fixes them up. See
    backfill_hash_confidential_key_columns() for the shared implementation.

    Args:
        clean_table: Table to fix, e.g. 'clean_discharges'
        key: Base field key (without .value/.label), e.g. 'HCWID'
        schema: Schema name (default: 'derived')
    """
    lower_key = key.lower()
    return backfill_hash_confidential_key_columns(clean_table, lower_key, f'{lower_key}_label', schema)


def _find_confidential_hashed_key_columns(schema: str = 'derived'):
    """
    Discover every (table_name, key) pair in `schema` carrying a raw
    CONFIDENTIAL_HASHED_KEYS "<Key>.value" column on a script derived table.

    Unlike LEGACY_KEY_RENAMES, these confidential keys (HCWID/HCWSig/
    HCWIDDIS) aren't tied to a fixed set of tables -- they can appear on any
    script's derived table -- so the backfill discovers its targets from the
    database instead of a hardcoded registry.

    Matched case-insensitively: `column_name IN (...)` is an exact match in
    Postgres, and different script versions have persisted these keys under
    different casings (e.g. "HCWIDDis.value" vs. the "HCWIDDIS.value" listed
    in CONFIDENTIAL_HASHED_KEYS) -- same as limit_key_length() (conf/common/
    sql_functions.py) already handles on ingest via its lowercased column
    lookup. The actual on-disk column_name (not the CONFIDENTIAL_HASHED_KEYS
    casing) is returned so the backfill targets the real column.
    """
    value_columns = [f"{key}.value".lower() for key in CONFIDENTIAL_HASHED_KEYS]
    column_sql = ", ".join(f"'{_escape_sql_literal(col)}'" for col in value_columns)
    query = f"""
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE table_schema = '{_escape_sql_literal(schema)}'
        AND lower(column_name) IN ({column_sql});
    """
    try:
        rows = inject_sql_with_return(query)
    except Exception as ex:
        logging.warning("Could not discover confidential hashed key columns in %s: %s", schema, ex)
        return []

    return [(table_name, column_name.rsplit('.', 1)[0]) for table_name, column_name in rows]


def _find_clean_table_confidential_hashed_key_columns(schema: str = 'derived'):
    """
    Discover every (clean_table_name, key) pair in `schema` carrying a
    lowercased CONFIDENTIAL_HASHED_KEYS "<key>" column on a clean_* table --
    the column process_dataframe_with_types() copies "<Key>.value" into.

    Like _find_confidential_hashed_key_columns(), these confidential keys
    aren't tied to a fixed set of clean_* tables the way CLEAN_TABLE_SOURCES
    is for renamed keys, so targets are discovered from the database instead
    of a hardcoded registry.
    """
    lower_key_to_key = {key.lower(): key for key in CONFIDENTIAL_HASHED_KEYS}
    column_sql = ", ".join(f"'{_escape_sql_literal(col)}'" for col in lower_key_to_key)
    query = f"""
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE table_schema = '{_escape_sql_literal(schema)}'
        AND table_name LIKE 'clean\\_%'
        AND column_name IN ({column_sql});
    """
    try:
        rows = inject_sql_with_return(query)
    except Exception as ex:
        logging.warning("Could not discover clean-table confidential hashed key columns in %s: %s", schema, ex)
        return []

    return [(table_name, lower_key_to_key[column_name]) for table_name, column_name in rows]


def backfill_all_confidential_hashed_keys(schema: str = 'derived') -> int:
    """
    Run the confidential-hash backfill for every column CONFIDENTIAL_HASHED_KEYS
    can appear under in `schema`: the raw "<Key>.value"/"<Key>.label" columns
    on script derived tables, and the lowercased "<key>"/"<key>_label" columns
    on their clean_* tables.

    Intended to run once per pipeline invocation, alongside
    backfill_all_legacy_key_renames()/backfill_all_legacy_key_renames_in_clean_tables(),
    so historic rows written before hash_confidential_value() existed end up
    in the same representation as freshly ingested rows before anything
    downstream reads these tables. See
    backfill_hash_confidential_key_columns() for how this stays cheap once a
    table/column is fully migrated.

    Returns:
        Total number of (table, column) updates actually applied
    """
    total_backfilled = 0

    for table_name, key in _find_confidential_hashed_key_columns(schema):
        try:
            total_backfilled += backfill_hash_confidential_key(table_name, key, schema)
        except Exception as ex:
            logging.warning("Confidential hash backfill failed for %s.%s.%s: %s", schema, table_name, key, ex)

    for table_name, key in _find_clean_table_confidential_hashed_key_columns(schema):
        try:
            total_backfilled += backfill_clean_table_hash_confidential_key(table_name, key, schema)
        except Exception as ex:
            logging.warning(
                "Confidential hash backfill (clean table) failed for %s.%s.%s: %s",
                schema, table_name, key, ex,
            )

    if total_backfilled:
        logging.info("Confidential hash backfill: %s column(s) updated", total_backfilled)

    return total_backfilled


# Tables carrying both DateTimeDischarge and DateTimeDeath columns that a missed
# conditional could have let both get set on. Run fix_all_discharge_death_date_conflicts()
# after backfill_all_legacy_key_renames[_in_clean_tables]() so "NeotreeOutcome.value"
# reflects the coalesced outcome for every record, not just whichever raw key it was
# originally submitted under.
DISCHARGE_DEATH_DATE_CONFLICT_TABLES = ['discharges', 'joined_admissions_discharges']


def fix_discharge_death_date_conflict(table_name: str, schema: str = 'derived') -> int:
    """
    Clear a conflicting DateTimeDischarge/DateTimeDeath pair: a missed
    conditional upstream let some records end up with both a discharge date
    and a death date set, which shouldn't be possible for the same record.

    Only touches rows where "NeotreeOutcome.value" is not null and BOTH
    "DateTimeDischarge.value" and "DateTimeDeath.value" are not null:
      - Outcome starts with "Died" or "NND" (case-insensitive): the death is
        the real outcome, so DateTimeDischarge.value/.label are cleared.
      - Any other outcome: the discharge is the real outcome, so
        DateTimeDeath.value/.label are cleared.

    Counts affected rows first and skips entirely when the count is zero, so
    a table with no conflicts costs one read-only COUNT per run, not two
    UPDATEs.

    Args:
        table_name: Table to fix, e.g. 'discharges' or 'joined_admissions_discharges'
        schema: Schema name (default: 'derived')

    Returns:
        Number of affected rows found (0 if none, or if the table/columns don't exist)
    """
    if not table_exists(schema, table_name):
        return 0

    discharge_value_col = 'DateTimeDischarge.value'
    discharge_label_col = 'DateTimeDischarge.label'
    death_value_col = 'DateTimeDeath.value'
    death_label_col = 'DateTimeDeath.label'
    outcome_value_col = 'NeotreeOutcome.value'

    column_check_query = f"""
        SELECT
            bool_or(column_name = '{_escape_sql_literal(discharge_value_col)}') AS has_discharge_value,
            bool_or(column_name = '{_escape_sql_literal(discharge_label_col)}') AS has_discharge_label,
            bool_or(column_name = '{_escape_sql_literal(death_value_col)}') AS has_death_value,
            bool_or(column_name = '{_escape_sql_literal(death_label_col)}') AS has_death_label,
            bool_or(column_name = '{_escape_sql_literal(outcome_value_col)}') AS has_outcome_value
        FROM information_schema.columns
        WHERE table_schema = '{_escape_sql_literal(schema)}'
        AND table_name = '{_escape_sql_literal(table_name)}'
        AND column_name IN (
            '{_escape_sql_literal(discharge_value_col)}',
            '{_escape_sql_literal(discharge_label_col)}',
            '{_escape_sql_literal(death_value_col)}',
            '{_escape_sql_literal(death_label_col)}',
            '{_escape_sql_literal(outcome_value_col)}'
        );
    """
    try:
        column_result = inject_sql_with_return(column_check_query)
    except Exception as ex:
        logging.warning(
            "Could not check discharge/death date columns on %s.%s: %s",
            schema, table_name, ex,
        )
        return 0

    flags = column_result[0] if column_result else (False, False, False, False, False)
    if not all(flags):
        return 0

    table_ref = f'{schema}.{_quote_identifier(table_name)}'
    discharge_value = _quote_identifier(discharge_value_col)
    discharge_label = _quote_identifier(discharge_label_col)
    death_value = _quote_identifier(death_value_col)
    death_label = _quote_identifier(death_label_col)
    outcome_value = _quote_identifier(outcome_value_col)

    conflict_where = f'''
        {discharge_value} IS NOT NULL
        AND {death_value} IS NOT NULL
        AND {outcome_value} IS NOT NULL
    '''

    count_query = f'SELECT COUNT(*) FROM {table_ref} WHERE {conflict_where};'
    try:
        count_result = inject_sql_with_return(count_query)
    except Exception as ex:
        logging.warning("Could not count discharge/death date conflicts on %s: %s", table_ref, ex)
        return 0

    affected = count_result[0][0] if count_result else 0
    if not affected:
        return 0

    logging.info("Found %s row(s) with conflicting discharge/death dates on %s", affected, table_ref)

    death_outcome_clause = f"({outcome_value} ILIKE 'Died%' OR {outcome_value} ILIKE 'NND%')"

    clear_discharge_query = f'''
        UPDATE {table_ref}
        SET {discharge_value} = NULL,
            {discharge_label} = NULL
        WHERE {conflict_where}
          AND {death_outcome_clause};;
    '''
    clear_death_query = f'''
        UPDATE {table_ref}
        SET {death_value} = NULL,
            {death_label} = NULL
        WHERE {conflict_where}
          AND NOT {death_outcome_clause};;
    '''

    try:
        inject_sql(clear_discharge_query, f'fix-discharge-death-conflict-discharge-{table_name}')
        inject_sql(clear_death_query, f'fix-discharge-death-conflict-death-{table_name}')
        logging.info("Resolved %s discharge/death date conflict(s) on %s", affected, table_ref)
    except Exception as ex:
        logging.warning("Failed to resolve discharge/death date conflicts on %s: %s", table_ref, ex)

    return affected


def fix_all_discharge_death_date_conflicts(schema: str = 'derived') -> int:
    """
    Run fix_discharge_death_date_conflict() for every table registered in
    DISCHARGE_DEATH_DATE_CONFLICT_TABLES.

    Must run after backfill_all_legacy_key_renames()/
    backfill_all_legacy_key_renames_in_clean_tables() so "NeotreeOutcome.value"
    is already coalesced for every record.

    Returns:
        Total number of affected rows found/fixed across all registered tables
    """
    total_affected = 0
    for table_name in DISCHARGE_DEATH_DATE_CONFLICT_TABLES:
        try:
            total_affected += fix_discharge_death_date_conflict(table_name, schema)
        except Exception as ex:
            logging.warning("Discharge/death date conflict fix failed for %s.%s: %s", schema, table_name, ex)

    return total_affected
