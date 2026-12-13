"""generateAndRunUpdateQuery must tolerate dataframe columns that no longer exist
on the target table (dropped as all-null earlier in the same run) instead of
failing with UndefinedColumn and aborting the whole merge."""
import hashlib
import logging
import unittest
from datetime import datetime

import numpy as np
import pandas as pd

from tests.integration.pg_helpers import PgTestCase, load_functions


class BulkUpdateTests(PgTestCase):
    def setUp(self):
        super().setUp()
        test = self

        def inject_sql(sql, _name):
            for command in str(sql).split(";;"):
                if command.strip():
                    test.cur.execute(command)

        def with_return(sql, *a, **k):
            test.cur.execute(sql)
            return test.cur.fetchall() if test.cur.description else None

        ns = {
            "pd": pd, "np": np, "logging": logging, "hashlib": hashlib, "datetime": datetime,
            "inject_sql": inject_sql, "inject_sql_with_return": with_return,
            "formatError": str, "_redact_sql_for_log": str,
            "column_exists": lambda s, t, c: bool(test.q(
                "SELECT 1 FROM information_schema.columns WHERE table_schema=%s "
                "AND table_name=%s AND column_name=%s", (s, t, c))),
        }
        load_functions({"generateAndRunUpdateQuery", "execute_rows_with_fallback",
                        "validate_sql_dataframe_columns", "assert_sql_value_alignment",
                        "escape_special_characters"}, ns)
        self.update = ns["generateAndRunUpdateQuery"]
        s = self.schema
        self.table = f'{s}."ALL_ZIM"'
        self.q(f'''CREATE TABLE {self.table} (
            uid text, facility text, unique_key text, unique_key_dis text,
            "Weight.value" numeric, "Name.value" text, "DateX.value" timestamp, "Flag.value" boolean)''')
        self.q(f"""INSERT INTO {self.table} VALUES
            ('u1','f1','k1',NULL, 1.0,'old1', '2020-01-01 00:00:00', false),
            ('u2','f1','k2',NULL, 2.0,'old2', NULL, NULL)""")

    def rows(self):
        return self.q(f'SELECT uid, "Weight.value", "Name.value", "DateX.value", "Flag.value" '
                      f'FROM {self.table} ORDER BY uid')

    def frame(self, **extra):
        data = {"uid": ["u1", "u2"], "facility": ["f1", "f1"], "unique_key": ["k1", "k2"],
                "Weight.value": [10.5, np.nan], "Name.value": ["new1", None],
                "DateX.value": ["2021-02-03 04:05:06", None], "Flag.value": ["yes", "no"]}
        data.update(extra)
        return pd.DataFrame(data)

    def test_updates_existing_columns(self):
        self.update(self.table, self.frame())
        r = self.rows()
        self.assertEqual(float(r[0][1]), 10.5)
        self.assertEqual(r[0][2], "new1")
        self.assertEqual(str(r[0][3]), "2021-02-03 04:05:06")
        self.assertIs(r[0][4], True)
        self.assertIsNone(r[1][1])       # NaN -> NULL
        self.assertIsNone(r[1][2])
        self.assertIs(r[1][4], False)

    def test_columns_missing_from_table_are_skipped_not_fatal(self):
        """Regression: UndefinedColumn "DurVanc.value" of relation "ALL_ZIM"."""
        df = self.frame(**{"DurVanc.value": [1.0, 2.0], "DurProc.value": ["a", "b"]})
        self.update(self.table, df)  # must not raise
        self.assertEqual(self.rows()[0][2], "new1")
        self.assertEqual(
            self.q("SELECT count(*) FROM information_schema.columns WHERE table_schema=%s "
                   "AND table_name='ALL_ZIM'", (self.schema,)), [(8,)])  # none were created

    def test_frame_with_only_missing_columns_is_a_noop(self):
        before = self.rows()
        df = pd.DataFrame({"uid": ["u1"], "facility": ["f1"], "unique_key": ["k1"],
                           "DurVanc.value": [1.0]})
        self.update(self.table, df)
        self.assertEqual(self.rows(), before)

    def test_update_is_idempotent(self):
        df = self.frame(**{"DurVanc.value": [1.0, 2.0]})
        self.update(self.table, df)
        once = self.rows()
        self.update(self.table, df)
        self.assertEqual(self.rows(), once)
        self.assertEqual(self.q(f"SELECT count(*) FROM {self.table}"), [(2,)])

    def test_rows_not_in_frame_are_untouched_and_no_rows_inserted(self):
        df = self.frame().iloc[[0]]
        self.update(self.table, df)
        self.assertEqual(self.rows()[1][2], "old2")
        df2 = pd.DataFrame({"uid": ["u9"], "facility": ["f9"], "unique_key": ["k9"],
                            "Name.value": ["ghost"]})
        self.update(self.table, df2)
        self.assertEqual(self.q(f"SELECT count(*) FROM {self.table}"), [(2,)])

    def test_value_with_quote_is_stored_safely(self):
        df = self.frame()
        df.loc[0, "Name.value"] = "O'Neil"
        self.update(self.table, df)
        self.assertEqual(self.rows()[0][2], "ONeil")  # escape_special_characters strips quotes


if __name__ == "__main__":
    unittest.main()
