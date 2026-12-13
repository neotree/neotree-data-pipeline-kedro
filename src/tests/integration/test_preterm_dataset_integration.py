"""derived.preterm_neonatal_dataset as a rebuilt table, end to end on the real
derived.admissions / derived.discharges schema (copied, empty, into the throwaway
test database). Everything runs in one transaction that is rolled back."""
import unittest

import importlib.util

import pandas as pd

from tests.integration.pg_helpers import ROOT, connect, database_available, load_functions

# Loaded by path: importing the data_pipeline package would build the live catalog.
_spec = importlib.util.spec_from_file_location(
    "preterm_sql", ROOT / "src/data_pipeline/pipelines/data_engineering/queries/"
                          "create_preterm_neonatal_dataset_sql.py")
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)
preterm_neonatal_dataset_query = _module.preterm_neonatal_dataset_query


@unittest.skipUnless(database_available(), "local test database not available")
class PretermDatasetTests(unittest.TestCase):
    def setUp(self):
        self.conn = connect()
        self.conn.autocommit = False
        self.cur = self.conn.cursor()
        ns = {"pd": pd}
        load_functions({"quote_identifier", "qualified_table", "sql_literal",
                        "build_table_rebuild_sql"}, ns)
        self.build_rebuild = ns["build_table_rebuild_sql"]
        self.cur.execute("SELECT count(*) FROM derived.admissions")
        self.assertEqual(self.cur.fetchone()[0], 0, "test DB admissions must start empty")
        self.cur.execute("""
            INSERT INTO derived.admissions (facility, uid, unique_key, "DateTimeAdmission.value", "Gestation.value", "Gender.value")
            VALUES ('SMCH','u-pre','k1', now() - interval '3 days', 30, 'F'),
                   ('SMCH','u-term','k2', now() - interval '3 days', 39, 'M')""")
        self.cur.execute("""
            INSERT INTO derived.discharges (facility, uid, unique_key, "DateTimeDischarge.value", "NeoTreeOutcome.value")
            VALUES ('SMCH','u-pre','kd1', now() - interval '1 day', 'DC')""")

    def tearDown(self):
        self.conn.rollback()
        self.conn.close()

    def q(self, sql, params=None):
        self.cur.execute(sql, params)
        return self.cur.fetchall() if self.cur.description else None

    def columns(self, table):
        return [r[0] for r in self.q(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='derived' "
            "AND table_name=%s", (table,))]

    def build_dataset(self):
        sql = preterm_neonatal_dataset_query(self.columns("admissions"), self.columns("discharges"))
        for statement in sql.split(";;"):
            if statement.strip():
                self.cur.execute(statement)

    def kind(self):
        return self.q("SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                      "WHERE n.nspname='derived' AND c.relname='preterm_neonatal_dataset'")

    def snapshot(self):
        return self.q('SELECT "Facility","UID","Gestational Age","Gender","Neonatal Outcome" '
                      "FROM derived.preterm_neonatal_dataset ORDER BY \"UID\"")

    def test_builds_a_table_with_only_preterm_admissions(self):
        self.build_dataset()
        self.assertEqual(self.kind(), [("r",)])
        rows = self.snapshot()
        self.assertEqual([r[1] for r in rows], ["u-pre"])
        self.assertEqual(rows[0][3], "Female")

    def test_rebuild_is_idempotent(self):
        self.build_dataset()
        first = self.snapshot()
        self.build_dataset()
        self.assertEqual(self.snapshot(), first)
        self.assertEqual(self.q("SELECT to_regclass('derived.preterm_neonatal_dataset_new')"), [(None,)])

    def test_picks_up_new_admissions_on_next_run(self):
        self.build_dataset()
        self.cur.execute("""INSERT INTO derived.admissions (facility, uid, unique_key, "DateTimeAdmission.value", "Gestation.value")
                            VALUES ('SMCH','u-pre2','k3', now() - interval '2 days', 28)""")
        self.build_dataset()
        self.assertEqual([r[1] for r in self.snapshot()], ["u-pre", "u-pre2"])

    def test_legacy_view_is_replaced_by_a_table(self):
        self.cur.execute("CREATE VIEW derived.preterm_neonatal_dataset AS "
                         "SELECT facility AS \"Facility\" FROM derived.admissions")
        self.assertEqual(self.kind(), [("v",)])
        self.build_dataset()
        self.assertEqual(self.kind(), [("r",)])

    def test_admissions_can_be_rebuilt_and_columns_altered_while_dataset_is_a_table(self):
        """The original failure: a view over admissions blocked the rebuild and ALTER TYPE."""
        self.build_dataset()
        self.cur.execute('ALTER TABLE derived.admissions ADD COLUMN tmp_ghost int')
        self.cur.execute('ALTER TABLE derived.admissions DROP COLUMN tmp_ghost')
        self.cur.execute(self.build_rebuild("derived", "admissions"))
        self.cur.execute('ALTER TABLE derived.admissions ALTER COLUMN "DateTimeAdmission.value" TYPE TEXT')
        self.assertEqual(self.q("SELECT count(*) FROM derived.admissions"), [(2,)])

    def test_rebuild_survives_legacy_view_over_admissions(self):
        self.cur.execute("CREATE VIEW derived.preterm_neonatal_dataset AS "
                         "SELECT facility AS \"Facility\", uid AS \"UID\" FROM derived.admissions")
        self.cur.execute(self.build_rebuild("derived", "admissions"))
        self.assertEqual(self.q('SELECT count(*) FROM derived.preterm_neonatal_dataset'), [(2,)])


if __name__ == "__main__":
    unittest.main()
