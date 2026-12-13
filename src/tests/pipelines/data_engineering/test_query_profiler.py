"""Unit tests for conf/common/query_profiler.py (no database needed)."""
import importlib.util
import json
import logging
import os
import stat
import sys
import tempfile
from unittest import mock
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
spec = importlib.util.spec_from_file_location("query_profiler", ROOT / "conf/common/query_profiler.py")
qp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qp)


def make(env=None, **kw):
    tmp = tempfile.mkdtemp()
    path = os.path.join(tmp, "p.jsonl")
    env = dict(env or {})
    return qp.QueryProfiler(environ=env, log_path=path), path


def records(path):
    if not os.path.exists(path):
        return []
    with open(path) as handle:
        return [json.loads(line) for line in handle]


PLAN = [{"Plan": {"Node Type": "Hash Join", "Plan Rows": 10, "Actual Rows": 5000, "Actual Loops": 1,
                  "Total Cost": 123.4,
                  "Plans": [{"Node Type": "Seq Scan", "Relation Name": "discharges", "Plan Rows": 1000,
                             "Actual Rows": 1000, "Actual Loops": 1, "Filter": "(uid = 'SECRET-1'::text)"}]},
         "Planning Time": 0.5, "Execution Time": 42.0}]


class HelpersTests(unittest.TestCase):
    def test_redact_removes_literals_including_escaped_quotes(self):
        self.assertEqual(qp.redact("a = 'x''y' AND b='z'"), "a = '<redacted>' AND b='<redacted>'")

    def test_fingerprint_ignores_literals_numbers_whitespace_and_in_lists(self):
        a = qp.fingerprint("SELECT * FROM t WHERE uid = 'A' AND n = 5 AND k IN ('a','b')")
        b = qp.fingerprint("select *   from t where uid='Zed' and n=900 and k in ('q','r','s','t')")
        self.assertEqual(a, b)
        self.assertNotEqual(a, qp.fingerprint("SELECT * FROM other WHERE uid = 'A'"))

    def test_fingerprint_collapses_values_lists(self):
        a = qp.fingerprint("UPDATE t SET a=v.a FROM (VALUES ('1',2),('3',4)) AS v(a,b)")
        b = qp.fingerprint("UPDATE t SET a=v.a FROM (VALUES ('9',9)) AS v(a,b)")
        self.assertEqual(a, b)

    def test_read_only_detection(self):
        self.assertTrue(qp.is_read_only("SELECT 1"))
        self.assertTrue(qp.is_read_only("WITH x AS (SELECT 1) SELECT * FROM x"))
        self.assertTrue(qp.is_read_only("SELECT 'please update me' AS note"))   # keyword only inside a literal
        self.assertFalse(qp.is_read_only("WITH u AS (UPDATE t SET a=1 RETURNING *) SELECT * FROM u"))
        self.assertFalse(qp.is_read_only("UPDATE t SET a=1"))
        self.assertFalse(qp.is_read_only("DO $$ BEGIN END $$"))

    def test_explainable(self):
        for sql in ("SELECT 1", " with a as (select 1) select 1", "UPDATE t SET a=1", "insert into t values (1)"):
            self.assertTrue(qp.is_explainable(sql), sql)
        for sql in ("ALTER TABLE t ADD COLUMN c int", "DO $$ BEGIN END $$", "CREATE TABLE x (a int)", "DROP TABLE x"):
            self.assertFalse(qp.is_explainable(sql), sql)

    def test_summarize_plan_finds_seq_scans_and_misestimates_and_redacts_filter(self):
        summary = qp.summarize_plan(PLAN)
        self.assertEqual(summary["execution_ms"], 42.0)
        self.assertEqual(summary["seq_scans"][0]["relation"], "discharges")
        self.assertNotIn("SECRET", json.dumps(summary))
        self.assertEqual(summary["misestimates"][0]["node"], "Hash Join")   # 10 est vs 5000 actual


class ProfilerBehaviourTests(unittest.TestCase):
    def test_fast_statements_are_aggregated_but_not_logged(self):
        prof, path = make()
        prof.observe("inject_sql", "op", "SELECT 1", 0.2)
        self.assertEqual(records(path), [])
        self.assertEqual(len(prof.summary_lines()), 1)

    def test_slow_statement_is_logged_redacted(self):
        prof, path = make()
        prof.observe("inject_sql", "UPDATING X", "UPDATE t SET a='patient name' WHERE uid='U1'", 7.5, rows=3)
        (rec,) = records(path)
        self.assertEqual(rec["operation"], "UPDATING X")
        self.assertEqual(rec["seconds"], 7.5)
        self.assertNotIn("patient name", json.dumps(rec))
        self.assertNotIn("U1", json.dumps(rec))
        self.assertNotIn("plan", rec)                      # explain is off by default

    def test_log_file_is_private(self):
        prof, path = make()
        prof.observe("k", "op", "SELECT 1", 99)
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)

    def test_disabled_when_threshold_zero(self):
        prof, path = make({"NEOTREE_PROFILE_SLOW_SECONDS": "0"})
        prof.observe("k", "op", "SELECT 1", 99)
        self.assertEqual(records(path), [])
        self.assertEqual(prof.summary_lines(), [])

    def test_bad_threshold_falls_back_to_default(self):
        prof, _ = make({"NEOTREE_PROFILE_SLOW_SECONDS": "abc"})
        self.assertEqual(prof.slow_seconds, 5.0)

    def test_explain_runs_only_when_enabled_slow_and_explainable(self):
        calls = []
        runner = lambda sql, analyze: calls.append(analyze) or PLAN
        prof, path = make()
        prof.observe("k", "op", "SELECT 1", 99, explain_runner=runner)
        self.assertEqual(calls, [])                          # explain not enabled

        prof, path = make({"NEOTREE_EXPLAIN": "1"})
        prof.observe("k", "op", "SELECT 1", 0.1, explain_runner=runner)          # not slow
        prof.observe("k", "op", "ALTER TABLE t ADD c int", 99, explain_runner=runner)  # DDL
        self.assertEqual(calls, [])
        prof.observe("k", "op", "SELECT 1", 99, explain_runner=runner)
        self.assertEqual(calls, [False])                      # estimate only by default
        rec = [r for r in records(path) if "plan_summary" in r][0]   # (slow DDL is logged, without a plan)
        self.assertEqual(rec["explain_mode"], "estimate")
        self.assertNotIn("SECRET", json.dumps(rec))           # plan literals redacted
        self.assertIn("plan_summary", rec)

    def test_analyze_only_for_read_only_statements(self):
        calls = []
        runner = lambda sql, analyze: calls.append((sql[:6], analyze)) or PLAN
        prof, path = make({"NEOTREE_EXPLAIN": "1", "NEOTREE_EXPLAIN_ANALYZE": "1"})
        prof.observe("k", "op", "SELECT * FROM a", 99, explain_runner=runner)
        prof.observe("k", "op", "UPDATE a SET x=1", 99, explain_runner=runner)
        self.assertEqual(calls, [("SELECT", True), ("UPDATE", False)])

    def test_one_plan_per_query_shape_and_global_cap(self):
        calls = []
        runner = lambda sql, analyze: calls.append(sql) or PLAN
        prof, _ = make({"NEOTREE_EXPLAIN": "1", "NEOTREE_EXPLAIN_MAX": "2"})
        for i in range(5):
            prof.observe("k", "op", f"SELECT * FROM t WHERE id = {i}", 99, explain_runner=runner)   # same shape
        self.assertEqual(len(calls), 1)
        for name in ("a", "b", "c"):
            prof.observe("k", "op", f"SELECT * FROM {name}", 99, explain_runner=runner)
        self.assertEqual(len(calls), 2)                        # capped

    def test_match_filter(self):
        calls = []
        runner = lambda sql, analyze: calls.append(sql) or PLAN
        prof, _ = make({"NEOTREE_EXPLAIN": "1", "NEOTREE_EXPLAIN_MATCH": "joined, clean_data"})
        prof.observe("k", "op", "SELECT * FROM admissions", 99, explain_runner=runner)
        prof.observe("k", "op", "SELECT * FROM derived.joined_admissions_discharges", 99, explain_runner=runner)
        prof.observe("k", "clean_data step", "SELECT * FROM z", 99, explain_runner=runner)
        self.assertEqual(len(calls), 2)

    def test_failing_explain_is_recorded_and_never_raises(self):
        def boom(sql, analyze):
            raise RuntimeError("syntax error at 'secret'")
        prof, path = make({"NEOTREE_EXPLAIN": "1"})
        prof.observe("k", "op", "SELECT 1", 99, explain_runner=boom)
        (rec,) = records(path)
        self.assertIn("explain_error", rec)
        self.assertNotIn("secret", rec["explain_error"])

    def test_unwritable_log_never_raises(self):
        prof = qp.QueryProfiler(environ={}, log_path="/proc/nope/x.jsonl")
        prof.observe("k", "op", "SELECT 1", 99)               # must not raise

    def test_summary_is_ordered_by_total_time(self):
        prof, _ = make()
        prof.observe("k", "cheap", "SELECT 1", 1)
        for _ in range(3):
            prof.observe("k", "costly", "SELECT * FROM big", 2)
        lines = prof.summary_lines()
        self.assertIn("costly", lines[0])
        self.assertIn("3 calls", lines[0])


INI = """
[postgresql_dev]
host = localhost
password = pa%ss{word}
EXPLAIN = 1
explain_analyze = true
explain_match = Joined, CLEAN
explain_max = 7
profile_slow_seconds = 2.5

[postgresql_prod]
host = prod.example
"""


def write_ini(text=INI):
    path = os.path.join(tempfile.mkdtemp(), "database.ini")
    with open(path, "w") as handle:
        handle.write(text)
    return path


class IniConfigurationTests(unittest.TestCase):
    def test_reads_settings_for_the_requested_environment_only(self):
        dev = qp.load_file_settings(write_ini(), "dev")
        self.assertEqual(dev["NEOTREE_EXPLAIN"], "1")
        self.assertEqual(dev["NEOTREE_EXPLAIN_MATCH"], "Joined, CLEAN")
        self.assertEqual(qp.load_file_settings(write_ini(), "prod"), {})      # prod has none -> off

    def test_ini_values_configure_the_profiler(self):
        prof = qp.QueryProfiler(environ={}, file_settings=qp.load_file_settings(write_ini(), "dev"))
        self.assertTrue(prof.explain and prof.analyze)
        self.assertEqual((prof.slow_seconds, prof.max_explains), (2.5, 7))
        self.assertEqual(prof.match, ["joined", "clean"])

    def test_matching_is_case_insensitive_for_ini_values(self):
        calls = []
        prof = qp.QueryProfiler(environ={}, log_path=os.path.join(tempfile.mkdtemp(), "p.jsonl"),
                                file_settings={"NEOTREE_EXPLAIN": "1", "NEOTREE_EXPLAIN_MATCH": "Joined"})
        prof.observe("k", "op", "SELECT * FROM DERIVED.JOINED_ADMISSIONS", 99,
                     explain_runner=lambda s, a: calls.append(1) or PLAN)
        self.assertEqual(calls, [1])

    def test_environment_variable_overrides_ini(self):
        prof = qp.QueryProfiler(environ={"NEOTREE_EXPLAIN": "0", "NEOTREE_EXPLAIN_MAX": "3"},
                                file_settings=qp.load_file_settings(write_ini(), "dev"))
        self.assertFalse(prof.explain)                  # "0" is a real override of explain = 1
        self.assertTrue(prof.analyze)                   # untouched ini values still apply
        self.assertEqual(prof.max_explains, 3)

    def test_empty_environment_variable_does_not_override_ini(self):
        prof = qp.QueryProfiler(environ={"NEOTREE_EXPLAIN": ""},
                                file_settings=qp.load_file_settings(write_ini(), "dev"))
        self.assertTrue(prof.explain)

    def test_no_file_no_section_or_garbage_means_defaults_and_never_raises(self):
        self.assertEqual(qp.load_file_settings("/nonexistent/database.ini", "dev"), {})
        self.assertEqual(qp.load_file_settings(write_ini(), "stage"), {})
        self.assertEqual(qp.load_file_settings(write_ini("this is not an ini file"), "dev"), {})
        with mock.patch.object(sys, "argv", ["kedro", "run"]):                   # no --env given
            self.assertEqual(qp.load_file_settings(write_ini(INI), None), {})
        prof = qp.QueryProfiler(environ={}, file_settings={"NEOTREE_EXPLAIN_MAX": "x", "NEOTREE_PROFILE_SLOW_SECONDS": "y"})
        self.assertEqual((prof.slow_seconds, prof.max_explains, prof.explain), (5.0, 25, False))

    def test_percent_signs_in_other_keys_do_not_break_parsing(self):
        self.assertEqual(qp.load_file_settings(write_ini(), "dev")["NEOTREE_EXPLAIN_MAX"], "7")

    def test_env_name_from_argv(self):
        self.assertEqual(qp.env_name_from_argv(["kedro", "run", "--env=stage"]), "stage")
        self.assertIsNone(qp.env_name_from_argv(["kedro", "run"]))

    def test_defaults_are_unchanged_without_any_configuration(self):
        prof = qp.QueryProfiler(environ={})
        self.assertEqual((prof.slow_seconds, prof.explain, prof.analyze, prof.max_explains, prof.match),
                         (5.0, False, False, 25, []))


if __name__ == "__main__":
    unittest.main()
