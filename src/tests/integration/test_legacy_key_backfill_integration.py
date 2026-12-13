"""backfill_clean_table_renamed_keys with renamed key pairs whose base columns have
different types (the recurring COALESCE timestamp/text failure at pipeline start)."""
import logging
import re
import unittest

from tests.integration.pg_helpers import PgTestCase, ROOT, load_functions

DATA_FIX = ROOT / "src/data_pipeline/pipelines/data_engineering/queries/data_fix.py"


class LegacyKeyBackfillTests(PgTestCase):
    def setUp(self):
        super().setUp()
        test = self

        def with_return(sql, *a, **k):
            test.cur.execute(sql)
            return test.cur.fetchall() if test.cur.description else None

        def inject_sql(sql, _name):
            for command in str(sql).split(";;"):
                if command.strip():
                    test.cur.execute(command)

        ns = {
            "logging": logging, "re": re,
            "inject_sql": inject_sql, "inject_sql_with_return": with_return,
            "table_exists": lambda schema, table: bool(test.q(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name=%s",
                (schema, table))),
        }
        load_functions({"_quote_identifier", "_escape_sql_literal",
                        "backfill_clean_table_renamed_keys"}, ns, path=DATA_FIX)
        self.backfill = lambda renames: ns["backfill_clean_table_renamed_keys"](
            "clean_discharges", "discharges", renames, schema=self.schema)
        s = self.schema
        # Old and new base columns deliberately differ in type, like the real table.
        self.q(f'''CREATE TABLE "{s}".discharges (uid text, facility text, unique_key text,
                   "DateDeathMother.value" timestamp, "DateTimeDeathMother.value" text,
                   "Outcome.value" text, "OutcomeOld.value" text)''')
        self.q(f'''CREATE TABLE "{s}".clean_discharges (uid text, facility text, unique_key text,
                   datedeathmother timestamp, outcome text)''')
        self.q(f"""INSERT INTO "{s}".discharges VALUES
            ('u1','f','k1', NULL, '2024-05-06 07:08:09', NULL, 'dead'),
            ('u2','f','k2', '2023-01-02 03:04:05', NULL, 'alive', NULL),
            ('u3','f','k3', NULL, NULL, NULL, NULL)""")
        self.q(f"""INSERT INTO "{s}".clean_discharges (uid, facility, unique_key) VALUES
            ('u1','f','k1'),('u2','f','k2'),('u3','f','k3')""")

    def clean(self):
        return self.q(f'SELECT uid, datedeathmother, outcome FROM "{self.schema}".clean_discharges ORDER BY uid')

    def test_mixed_type_pair_no_longer_fails_and_backfills(self):
        # new key "DateDeathMother" (timestamp), old key "DateTimeDeathMother" (text)
        n = self.backfill([("DateTimeDeathMother", "DateDeathMother")])
        self.assertEqual(n, 1)
        rows = self.clean()
        self.assertEqual(str(rows[0][1]), "2024-05-06 07:08:09")   # from the old text column
        self.assertEqual(str(rows[1][1]), "2023-01-02 03:04:05")   # from the new timestamp column
        self.assertIsNone(rows[2][1])

    def test_same_type_pair_still_works(self):
        self.backfill([("OutcomeOld", "Outcome")])
        self.assertEqual([r[2] for r in self.clean()], ["dead", "alive", None])

    def test_is_idempotent(self):
        renames = [("DateTimeDeathMother", "DateDeathMother"), ("OutcomeOld", "Outcome")]
        self.backfill(renames)
        first = self.clean()
        self.assertEqual(self.backfill(renames), 0)   # nothing left to backfill
        self.assertEqual(self.clean(), first)

    def test_existing_clean_values_are_never_overwritten(self):
        self.q(f"UPDATE \"{self.schema}\".clean_discharges SET outcome='keep' WHERE uid='u2'")
        self.backfill([("OutcomeOld", "Outcome")])
        self.assertEqual([r[2] for r in self.clean()], ["dead", "keep", None])

    def test_unparseable_text_does_not_raise(self):
        self.q(f"UPDATE \"{self.schema}\".discharges SET \"DateTimeDeathMother.value\"='not a date' WHERE uid='u1'")
        self.backfill([("DateTimeDeathMother", "DateDeathMother")])  # must not raise


if __name__ == "__main__":
    unittest.main()
