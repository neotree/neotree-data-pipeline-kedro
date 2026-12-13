"""Rebuilding a table to reclaim dropped-column slots must not be blocked by,
or break, views that depend on it (the recurring "cannot drop table
admissions_backup because other objects depend on it" failure)."""
import unittest

import pandas as pd

from tests.integration.pg_helpers import PgTestCase, load_functions


class TableRebuildTests(PgTestCase):
    def setUp(self):
        super().setUp()
        ns = {"pd": pd}
        load_functions({"quote_identifier", "qualified_table", "sql_literal",
                        "build_table_rebuild_sql"}, ns)
        self.build = ns["build_table_rebuild_sql"]
        s = self.schema
        self.q(f'CREATE TABLE "{s}".admissions (uid text, facility text, "A.value" text, ghost1 int, ghost2 int)')
        self.q(f"INSERT INTO \"{s}\".admissions VALUES ('u1','f1','x',1,2),('u2','f1','y',3,4)")
        self.q(f'ALTER TABLE "{s}".admissions DROP COLUMN ghost1, DROP COLUMN ghost2')

    def attnums(self, table):
        return self.q(
            "SELECT count(*), count(*) FILTER (WHERE attisdropped) FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attnum > 0", (f'"{self.schema}"."{table}"',))[0]

    def rebuild(self, table="admissions"):
        self.run_sql(self.build(self.schema, table))

    def test_rebuild_without_dependents_reclaims_slots(self):
        self.assertEqual(self.attnums("admissions"), (5, 2))
        self.reb4 = self.rebuild()
        self.assertEqual(self.attnums("admissions"), (3, 0))
        self.assertEqual(self.q(f'SELECT count(*) FROM "{self.schema}".admissions'), [(2,)])

    def test_rebuild_with_nested_views_is_not_blocked_and_views_follow_new_table(self):
        s = self.schema
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid, "A.value" FROM "{s}".admissions')
        self.q(f'CREATE VIEW "{s}".v2 AS SELECT uid FROM "{s}".v1 WHERE uid <> \'zzz\'')
        self.q(f'GRANT SELECT ON "{s}".v1 TO PUBLIC')
        self.rebuild()
        self.assertEqual(self.attnums("admissions"), (3, 0))
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v2'), [(2,)])
        # views must read the *new* table, not a dropped backup
        self.q(f"INSERT INTO \"{s}\".admissions (uid, facility) VALUES ('u3','f2')")
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v2'), [(3,)])
        self.assertEqual(self.q(f"SELECT to_regclass('\"{s}\".admissions_backup')"), [(None,)])
        self.assertEqual(self.q(f"SELECT to_regclass('\"{s}\".admissions_rebuild')"), [(None,)])
        grants = self.q("SELECT grantee FROM information_schema.role_table_grants "
                        "WHERE table_schema=%s AND table_name='v1'", (s,))
        self.assertIn(("PUBLIC",), grants)

    def test_rebuild_preserves_view_options(self):
        s = self.schema
        self.q(f'CREATE VIEW "{s}".v1 WITH (security_barrier=true) AS SELECT uid FROM "{s}".admissions')
        self.rebuild()
        self.assertEqual(
            self.q("SELECT reloptions FROM pg_class WHERE oid = %s::regclass", (f'"{s}".v1',)),
            [(["security_barrier=true"],)])

    def test_rebuild_is_idempotent(self):
        s = self.schema
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid FROM "{s}".admissions')
        self.rebuild()
        before = self.q(f'SELECT * FROM "{s}".admissions ORDER BY uid')
        self.rebuild()
        self.assertEqual(self.q(f'SELECT * FROM "{s}".admissions ORDER BY uid'), before)
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v1'), [(2,)])
        self.assertEqual(self.attnums("admissions"), (3, 0))

    def quarantined(self, table="admissions"):
        return sorted(r[0] for r in self.q(
            "SELECT tablename FROM pg_tables WHERE schemaname=%s AND tablename ~ %s",
            (self.schema, "^" + table + "_backup_[0-9]{14}$")))

    def test_stale_backup_is_quarantined_not_dropped_and_rebuild_proceeds(self):
        s = self.schema
        self.q(f'CREATE TABLE "{s}".admissions_backup (uid text)')
        self.q(f"INSERT INTO \"{s}\".admissions_backup VALUES ('precious')")
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid FROM "{s}".admissions')
        self.rebuild()
        self.assertEqual(self.attnums("admissions"), (3, 0))              # rebuilt
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v1'), [(2,)])
        names = self.quarantined()
        self.assertEqual(len(names), 1)                                    # kept, renamed
        self.assertEqual(self.q(f'SELECT uid FROM "{s}"."{names[0]}"'), [("precious",)])
        self.assertEqual(self.q(f"SELECT to_regclass('\"{s}\".admissions_backup')"), [(None,)])

    def test_second_stale_backup_with_one_already_quarantined_aborts_untouched(self):
        s = self.schema
        self.q(f'CREATE TABLE "{s}".admissions_backup_20200101000000 (x int)')
        self.q(f'CREATE TABLE "{s}".admissions_backup (uid text)')
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid FROM "{s}".admissions')
        with self.assertRaises(Exception) as ctx:
            self.rebuild()
        self.assertIn("already quarantined", str(ctx.exception))
        self.assertEqual(self.attnums("admissions"), (5, 2))
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v1'), [(2,)])
        self.assertIsNotNone(self.q(f"SELECT to_regclass('\"{s}\".admissions_backup')")[0][0])

    def test_quarantine_is_rolled_back_when_the_rebuild_later_fails(self):
        s = self.schema
        self.q(f'CREATE TABLE "{s}".admissions_backup (uid text)')
        self.q(f'CREATE MATERIALIZED VIEW "{s}".mv AS SELECT uid FROM "{s}".admissions')
        with self.assertRaises(Exception):
            self.rebuild()
        self.assertEqual(self.quarantined(), [])
        self.assertIsNotNone(self.q(f"SELECT to_regclass('\"{s}\".admissions_backup')")[0][0])

    def test_rebuilds_after_quarantine_stay_idempotent(self):
        s = self.schema
        self.q(f'CREATE TABLE "{s}".admissions_backup (uid text)')
        self.rebuild()
        self.rebuild()                     # no stale backup any more -> plain rebuild
        self.assertEqual(len(self.quarantined()), 1)
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".admissions'), [(2,)])

    def test_materialized_view_dependent_aborts_atomically(self):
        s = self.schema
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid FROM "{s}".admissions')
        self.q(f'CREATE MATERIALIZED VIEW "{s}".mv AS SELECT uid FROM "{s}".admissions')
        with self.assertRaises(Exception) as ctx:
            self.rebuild()
        self.assertIn("non-view", str(ctx.exception))
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v1'), [(2,)])
        self.assertEqual(self.attnums("admissions"), (5, 2))

    def test_rebuild_of_table_with_zero_rows(self):
        s = self.schema
        self.q(f'TRUNCATE "{s}".admissions')
        self.q(f'CREATE VIEW "{s}".v1 AS SELECT uid FROM "{s}".admissions')
        self.rebuild()
        self.assertEqual(self.q(f'SELECT count(*) FROM "{s}".v1'), [(0,)])
        self.assertEqual(self.attnums("admissions"), (3, 0))


if __name__ == "__main__":
    unittest.main()
