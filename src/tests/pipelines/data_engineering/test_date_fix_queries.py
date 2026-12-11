import ast
import logging
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[4]
DATA_FIX = (
    PROJECT_ROOT
    / "src"
    / "data_pipeline"
    / "pipelines"
    / "data_engineering"
    / "queries"
    / "data_fix.py"
)


def test_clean_session_date_fix_checks_for_label_column_before_updating():
    source = DATA_FIX.read_text()

    assert "destination_columns_query" in source
    assert "if label_col in destination_columns:" in source
    assert "label_assignment" in source
    assert 'SET "{dest_col}" = f.date_val' in source


def _load_date_fix_function(name, namespace):
    tree = ast.parse(DATA_FIX.read_text())
    function = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == name
    )
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(DATA_FIX), "exec"), namespace)
    return namespace[name]


class DerivedDateFixQuotingTests(unittest.TestCase):
    def test_quotes_mixed_case_columns_in_both_routes(self):
        cases = [
            ("_fix_dates_from_derived_direct", "DateTimeAdmission__value", "DateTimeAdmission__value"),
            ("_fix_dates_to_clean_table", "EndScriptDatetime__label", "endscriptdatetime__label"),
        ]
        for function_name, source_column, destination_column in cases:
            with self.subTest(function_name=function_name):
                queries = []

                def inject(query):
                    queries.append(query)
                    if "SELECT column_name" in query:
                        return [(source_column,)]
                    return [(0, [])]

                namespace = {
                    "logging": logging,
                    "inject_sql_with_return": inject,
                    "_date_parse_case_sql": lambda column: f"{column}::timestamp",
                }
                _load_date_fix_function("_quote_identifier", namespace)
                fix_dates = _load_date_fix_function(function_name, namespace)

                fix_dates("derived.source", "destination", [(destination_column, "timestamp without time zone")])

                self.assertEqual(len(queries), 2)
                update = queries[1]
                self.assertIn(f's."{source_column}"', update)
                self.assertIn(f'd."{destination_column}" IS NULL', update)
                self.assertIn(f'SET "{destination_column}" =', update)
