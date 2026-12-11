import ast
import logging
import unittest
from collections import defaultdict
from pathlib import Path
from typing import Iterable, List, Optional, Tuple


ROOT = Path(__file__).resolve().parents[4]
SQL_FUNCTIONS = ROOT / "conf/common/sql_functions.py"


class DependentColumnDropTests(unittest.TestCase):
    def test_dependent_all_null_column_is_kept_and_cleanup_continues(self):
        class DependentObjectsStillExist(Exception):
            pgcode = "2BP01"

        dropped = []

        def inject(sql, _description):
            if '"birthdatedis"' in sql:
                raise DependentObjectsStillExist()
            dropped.append(sql)

        namespace = {
            "Optional": Optional,
            "Iterable": Iterable,
            "List": List,
            "Tuple": Tuple,
            "defaultdict": defaultdict,
            "logging": logging,
            "DEFAULT_PROTECTED_COLUMNS": set(),
            "table_exists": lambda *_: True,
            "get_table_column_names": lambda *_: [("birthdatedis",), ("unused",)],
            "first_column_values": lambda rows: [row[0] for row in rows],
            "normalize_column_name_for_safety": str,
            "quote_identifier": lambda name: f'"{name}"',
            "qualified_table": lambda schema, table: f'"{schema}"."{table}"',
            "inject_sql_with_return": lambda sql: [
                ("birthdatedis" in sql,)
            ] if "FROM pg_depend" in sql else [(1, 1)],
            "inject_sql": inject,
        }
        tree = ast.parse(SQL_FUNCTIONS.read_text())
        function = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "drop_all_null_table_columns"
        )
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(SQL_FUNCTIONS), "exec"), namespace)

        result = namespace["drop_all_null_table_columns"](
            "clean_maternal_outcomes", compact_after_drop=False
        )

        self.assertEqual(result, ["unused"])
        self.assertEqual(len(dropped), 1)
        self.assertIn('"unused"', dropped[0])


if __name__ == "__main__":
    unittest.main()
