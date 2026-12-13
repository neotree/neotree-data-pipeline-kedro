"""drop_all_null_table_columns against a real PostgreSQL: correctness, a bounded
number of scans, protection of view-dependent/key columns, and idempotency."""
import logging
import re
import unittest
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple

import pandas as pd

from tests.integration.pg_helpers import PgTestCase, load_functions


class DropAllNullIntegration(PgTestCase):
    def setUp(self):
        super().setUp()
        self.statements = []
        test = self

        def run(sql):
            test.statements.append(sql)
            test.cur.execute(sql.replace(";;", ";"))
            return test.cur.fetchall() if test.cur.description else None

        def column_names(table, schema):
            return test.q(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                (schema, table))

        ns = {
            "pd": pd, "re": re, "logging": logging, "defaultdict": defaultdict, "Optional": Optional,
            "Iterable": Iterable, "List": List, "Tuple": Tuple, "Dict": Dict,
            "table_exists": lambda schema, table: bool(test.q(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name=%s",
                (schema, table))),
            "get_table_column_names": column_names,
            "first_column_values": lambda rows: [r[0] for r in rows],
            "inject_sql_with_return": run,
            "inject_sql": lambda sql, _d: run(sql),
        }
        load_functions({"quote_identifier", "qualified_table", "sql_literal",
                        "normalize_column_name_for_safety", "DEFAULT_PROTECTED_COLUMNS",
                        "drop_all_null_table_columns"}, ns)
        self.drop_nulls = lambda table, **kw: ns["drop_all_null_table_columns"](
            table, schema=self.schema, compact_after_drop=False, **kw)

    def make_wide_table(self, n_cols=450, populated=("c10", "c299", "c449")):
        cols = ", ".join(f'"c{i}" text' for i in range(n_cols))
        self.q(f'CREATE TABLE "{self.schema}".wide (uid text, facility text, unique_key text, {cols})')
        sets = "".join(f', "{c}"' for c in populated)
        for i in range(5):
            vals = "".join(", 'v%d'" % i for _ in populated)
            self.q(f"INSERT INTO \"{self.schema}\".wide (uid, facility, unique_key{sets}) "
                   f"VALUES ('u{i}','f','k{i}'{vals})")

    def remaining(self, table="wide"):
        return {r[0] for r in column_rows(self, table)}

    def test_drops_exactly_the_all_null_columns(self):
        self.make_wide_table()
        dropped = self.drop_nulls("wide")
        self.assertEqual(len(dropped), 450 - 3)
        self.assertEqual(self.remaining() - {"uid", "facility", "unique_key"}, {"c10", "c299", "c449"})
        self.assertEqual(self.q(f'SELECT count(*) FROM "{self.schema}".wide'), [(5,)])

    def test_number_of_scans_is_batched_not_per_column(self):
        self.make_wide_table()
        self.drop_nulls("wide")
        scans = [s for s in self.statements if "COUNT(*)" in s]
        # 447 candidate columns -> ceil(450/200)=3 batched scans (not ~450)
        self.assertLessEqual(len(scans), 3, scans[:1])

    def test_is_idempotent(self):
        self.make_wide_table()
        self.drop_nulls("wide")
        before = self.remaining()
        self.assertEqual(self.drop_nulls("wide"), [])
        self.assertEqual(self.remaining(), before)

    def test_view_dependent_and_protected_columns_are_kept(self):
        self.make_wide_table()
        self.q(f'CREATE VIEW "{self.schema}".v AS SELECT uid, "c5" FROM "{self.schema}".wide')
        dropped = self.drop_nulls("wide")
        self.assertNotIn("c5", dropped)
        self.assertIn("c5", self.remaining())
        for protected in ("uid", "facility", "unique_key"):
            self.assertIn(protected, self.remaining())

    def test_empty_table_drops_nothing(self):
        self.make_wide_table()
        self.q(f'TRUNCATE "{self.schema}".wide')
        self.assertEqual(self.drop_nulls("wide"), [])
        self.assertEqual(len(self.remaining()), 453)

    def test_missing_table_is_a_noop(self):
        self.assertEqual(self.drop_nulls("does_not_exist"), [])

    def test_empty_string_is_not_null(self):
        self.make_wide_table(n_cols=3, populated=())
        self.q(f"UPDATE \"{self.schema}\".wide SET c1 = ''")
        dropped = self.drop_nulls("wide")
        self.assertEqual(sorted(dropped), ["c0", "c2"])


def column_rows(test, table):
    return test.q("SELECT column_name FROM information_schema.columns "
                  "WHERE table_schema=%s AND table_name=%s", (test.schema, table))


if __name__ == "__main__":
    unittest.main()
