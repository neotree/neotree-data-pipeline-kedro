"""Reconciliation only reads the one-sided joined rows that can match newly
arrived records. The SQL key filter must select exactly what the pandas merge in
createJoinedDataSet would have matched (uid trimmed + upper-cased, facility exact)."""
import logging
import unittest
from typing import List, Optional

import pandas as pd

from tests.integration.pg_helpers import PgTestCase, ROOT, load_functions

MODULE = ROOT / "src/data_pipeline/pipelines/data_engineering/derive_data/create_joined_table_and_derived_columns.py"


class OneSidedReconciliationTests(PgTestCase):
    def setUp(self):
        super().setUp()
        test = self
        ns = {
            "pd": pd, "logging": logging, "List": List, "Optional": Optional,
            "table_exists": lambda s, t: True,
            "column_exists": lambda s, t, c: True,
        }
        load_functions({"quote_identifier", "qualified_table", "sql_literal", "MAX_RECONCILIATION_KEYS",
                        "reconciliation_key_filter_sql", "read_one_sided_joined_records"}, ns, path=MODULE)
        self.ns = ns
        self.read_sql = ns["read_one_sided_joined_records"]
        s = self.schema
        self.q(f'''CREATE TABLE "{s}".joined (uid text, facility text, unique_key text, unique_key_discharge text)''')
        rows = [  # admission-only rows (waiting for a discharge)
            ("AB-1", "F1", "a1", None), (" ab-1 ", "F1", "a2", None), ("ab-1", "F2", "a3", ""),
            ("CD-2", "F1", "a4", None), ("EF-3", "F1", "a5", None),
            # discharge-only rows
            ("AB-1", "F1", None, "d1"), ("ZZ-9", "F1", "", "d2"),
            # fully joined: never one-sided
            ("AB-1", "F1", "a6", "d6"),
        ]
        for r in rows:
            self.q(f'INSERT INTO "{s}".joined VALUES (%s,%s,%s,%s)', r)

    def keys(self, sql):
        return sorted(r[0] for r in self.q(sql.replace('"derived".', f'"{self.schema}".'))) if sql else None

    def read(self, restrict_to=None, present="unique_key", missing="unique_key_discharge"):
        return self.read_sql("joined", present, missing, schema=self.schema,
                             restrict_to=restrict_to, join_columns=["uid", "facility"])

    def sql_ids(self, sql, col):
        rows = self.q(sql.replace("SELECT *", f'SELECT "{col}"', 1))
        return sorted(r[0] for r in rows)

    def test_without_restriction_reads_all_admission_only_rows(self):
        self.assertEqual(self.sql_ids(self.read(), "unique_key"), ["a1", "a2", "a3", "a4", "a5"])

    def test_restricted_read_matches_pandas_merge_semantics(self):
        incoming = pd.DataFrame({"uid": ["ab-1", "Cd-2"], "facility": ["F1", "F1"]})
        sql = self.read(restrict_to=incoming)
        got = self.sql_ids(sql, "unique_key")

        all_rows = pd.DataFrame(self.q(self.read().replace("SELECT *", "SELECT *")),
                                columns=["uid", "facility", "unique_key", "unique_key_discharge"])
        for frame in (all_rows, incoming):
            frame["_k"] = frame["uid"].astype(str).str.strip().str.upper()
        expected = sorted(all_rows.merge(incoming, on=["_k", "facility"])["unique_key"])
        self.assertEqual(got, expected)
        self.assertEqual(got, ["a1", "a2", "a4"])       # F2 row and EF-3 excluded

    def test_discharge_only_side(self):
        incoming = pd.DataFrame({"uid": ["ab-1"], "facility": ["F1"]})
        sql = self.read(restrict_to=incoming, present="unique_key_discharge", missing="unique_key")
        self.assertEqual(self.sql_ids(sql, "unique_key_discharge"), ["d1"])

    def test_no_counterpart_records_means_no_query_at_all(self):
        self.assertIsNone(self.read(restrict_to=pd.DataFrame(columns=["uid", "facility"])))
        self.assertIsNone(self.read(restrict_to=pd.DataFrame({"uid": [None], "facility": [None]})))

    def test_quotes_in_keys_are_escaped(self):
        incoming = pd.DataFrame({"uid": ["x'; DROP TABLE joined; --"], "facility": ["F1"]})
        sql = self.read(restrict_to=incoming)
        self.assertEqual(self.sql_ids(sql, "unique_key"), [])
        self.assertEqual(self.q(f'SELECT count(*) FROM "{self.schema}".joined'), [(8,)])

    def test_too_many_keys_falls_back_to_reading_everything(self):
        self.ns["MAX_RECONCILIATION_KEYS"] = 2
        incoming = pd.DataFrame({"uid": ["a", "b", "c"], "facility": ["F1"] * 3})
        self.assertEqual(self.sql_ids(self.read(restrict_to=incoming), "unique_key"),
                         ["a1", "a2", "a3", "a4", "a5"])

    def test_repeated_reads_are_stable(self):
        incoming = pd.DataFrame({"uid": ["ab-1"], "facility": ["F1"]})
        self.assertEqual(self.read(restrict_to=incoming), self.read(restrict_to=incoming))


if __name__ == "__main__":
    unittest.main()
