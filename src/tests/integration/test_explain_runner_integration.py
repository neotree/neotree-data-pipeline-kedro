"""_run_explain against a real PostgreSQL: returns plans, never changes data, and its
READ ONLY transaction is a safety net even if asked to ANALYZE a write."""
import json
import unittest

from tests.integration.pg_helpers import PgTestCase, connection_params, load_functions


class ExplainRunnerTests(PgTestCase):
    def setUp(self):
        super().setUp()
        from sqlalchemy import bindparam, create_engine, text
        from sqlalchemy.engine import URL
        p = connection_params()
        self.engine = create_engine(URL.create("postgresql+psycopg2", username=p["user"], password=p["password"],
                                               host=p["host"], port=p["port"], database=p["dbname"]))
        ns = {"engine": self.engine, "text": text, "bindparam": bindparam, "json": json}
        load_functions({"_run_explain"}, ns)
        self.explain = ns["_run_explain"]
        self.t = f'"{self.schema}".t'
        self.q(f"CREATE TABLE {self.t} (id int, name text)")
        self.q(f"INSERT INTO {self.t} SELECT g, 'n' || g FROM generate_series(1, 200) g")

    def tearDown(self):
        self.engine.dispose()
        super().tearDown()

    def rows(self):
        return self.q(f"SELECT count(*), min(name) FROM {self.t}")

    def test_estimate_plan_for_select(self):
        plan = self.explain(f"SELECT * FROM {self.t} WHERE id = 5")
        self.assertIn("Plan", plan[0])
        self.assertNotIn("Execution Time", plan[0])

    def test_analyze_plan_has_actual_rows(self):
        plan = self.explain(f"SELECT * FROM {self.t} WHERE id < 50;", analyze=True)
        self.assertEqual(plan[0]["Plan"]["Actual Rows"], 49)
        self.assertIn("Execution Time", plan[0])

    def test_estimate_for_update_does_not_execute_it(self):
        before = self.rows()
        self.explain(f"UPDATE {self.t} SET name = 'changed'")
        self.assertEqual(self.rows(), before)

    def test_analyze_of_a_write_is_refused_and_changes_nothing(self):
        before = self.rows()
        with self.assertRaises(Exception):
            self.explain(f"UPDATE {self.t} SET name = 'changed'", analyze=True)
        self.assertEqual(self.rows(), before)

    def test_bind_params_and_expanding_params(self):
        plan = self.explain(f"SELECT * FROM {self.t} WHERE id = :i", False, {"i": 3})
        self.assertIn("Plan", plan[0])
        plan = self.explain(f"SELECT * FROM {self.t} WHERE id IN :ids", True, {"ids": [1, 2, 3]}, ["ids"])
        self.assertEqual(plan[0]["Plan"]["Actual Rows"], 3)

    def test_trailing_double_semicolon_style_is_tolerated(self):
        self.assertIn("Plan", self.explain(f"SELECT 1 FROM {self.t};")[0])

    def test_connection_is_returned_clean_after_failure(self):
        with self.assertRaises(Exception):
            self.explain("SELECT * FROM does_not_exist")
        self.assertIn("Plan", self.explain("SELECT 1")[0])


if __name__ == "__main__":
    unittest.main()
