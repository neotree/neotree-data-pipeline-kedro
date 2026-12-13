"""_fix_dates_from_clean_sessions: fills only NULL dates, never overwrites, is
idempotent, and reports the real number of rows fixed (not capped at 5)."""
import json
import logging
import re
import unittest

from tests.integration.pg_helpers import ROOT, connect, database_available, load_functions

DATA_FIX = ROOT / "src/data_pipeline/pipelines/data_engineering/queries/data_fix.py"


@unittest.skipUnless(database_available(), "local test database not available")
class DateFixTests(unittest.TestCase):
    def setUp(self):
        self.conn = connect()
        self.conn.autocommit = False   # everything is rolled back on cleanup
        self.addCleanup(self.conn.close)
        self.addCleanup(self.conn.rollback)
        self.cur = self.conn.cursor()
        self.messages = []

        def with_return(sql, *a, **k):
            self.cur.execute(sql)
            return self.cur.fetchall() if self.cur.description else None

        class Capture(logging.Handler):
            def emit(handler, record):
                self.messages.append(record.getMessage())

        self.handler = Capture()
        logging.getLogger().addHandler(self.handler)
        logging.getLogger().setLevel(logging.INFO)
        ns = {"logging": logging, "re": re, "inject_sql_with_return": with_return,
              "inject_sql_procedure": lambda sql, name: self.cur.execute(sql)}
        load_functions({"_date_parse_case_sql", "_ensure_label_columns_are_text",
                        "_fix_dates_from_clean_sessions"}, ns, path=DATA_FIX)
        self.fix = ns["_fix_dates_from_clean_sessions"]

        self.cur.execute("CREATE SCHEMA zz_src")
        self.cur.execute("CREATE TABLE zz_src.clean_sessions (uid text, data jsonb)")
        self.cur.execute("CREATE TABLE derived.zz_dest (uid text, unique_key text, "
                         '"DateX.value" timestamp, "DateX.label" text)')
        for i in range(8):
            doc = {"unique_key": f"k{i}",
                   "entries": {"DateX": {"values": {"value": f"2024-03-{i + 1:02d} 10:30"}}}}
            self.cur.execute("INSERT INTO zz_src.clean_sessions VALUES (%s, %s::jsonb)",
                             (f"u{i}", json.dumps(doc)))
            self.cur.execute("INSERT INTO derived.zz_dest (uid, unique_key) VALUES (%s,%s)",
                             (f"u{i}", f"k{i}"))
        # one row already has a value that must not be overwritten
        self.cur.execute("UPDATE derived.zz_dest SET \"DateX.value\"='1999-01-01 00:00:00' WHERE uid='u0'")

    def tearDown(self):
        logging.getLogger().removeHandler(self.handler)
        pass

    def state(self):
        self.cur.execute('SELECT uid, "DateX.value", "DateX.label" FROM derived.zz_dest ORDER BY uid')
        return self.cur.fetchall()

    def run_fix(self):
        self.fix("zz_src.clean_sessions", "zz_dest", [("DateX.value", "timestamp without time zone")])

    def test_fills_nulls_and_keeps_existing_values(self):
        self.run_fix()
        rows = self.state()
        self.assertEqual(str(rows[0][1]), "1999-01-01 00:00:00")      # untouched
        self.assertEqual(str(rows[3][1]), "2024-03-04 10:30:00")
        self.assertEqual(rows[3][2], "2024-03-04 10:30")             # label set from value
        self.assertTrue(all(r[1] is not None for r in rows))

    def test_reports_real_count_not_capped_at_five(self):
        self.run_fix()
        fixed = [m for m in self.messages if "Fixed" in m and "zz_dest.DateX.value" in m]
        self.assertEqual(len(fixed), 1)
        self.assertIn("Fixed 7 records", fixed[0])

    def test_second_run_changes_nothing_and_reports_nothing(self):
        self.run_fix()
        first = self.state()
        self.messages.clear()
        self.run_fix()
        self.assertEqual(self.state(), first)
        self.assertFalse([m for m in self.messages if "Fixed" in m])


if __name__ == "__main__":
    unittest.main()
