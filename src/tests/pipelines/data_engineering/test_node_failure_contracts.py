"""Kedro refuses to save None as a node output (DataSetError), which aborts every
remaining node. A failing merge must therefore return a status dict, and the
preterm dataset must still be rebuilt when the merge failed."""
import ast
import logging
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[4]
PIPE = ROOT / "src/data_pipeline/pipelines/data_engineering"


def load(path, name, namespace):
    tree = ast.parse(path.read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


class PretermNodeTests(unittest.TestCase):
    def setUp(self):
        self.log = tempfile.NamedTemporaryFile("w+", delete=False)
        self.inject = Mock()
        self.grant = Mock()
        self.ns = {
            "logging": logging, "env": "dev",
            "table_exists": lambda *_: True,
            "get_table_column_names": lambda t, s: [("facility",), ("uid",)],
            "first_column_values": lambda rows: [r[0] for r in rows],
            "inject_sql": self.inject, "inject_sql_procedure": self.grant,
            "preterm_neonatal_dataset_query": lambda a, d: "SQL",
            "grant_usage_query": lambda: "GRANT",
            "formatError": str, "cron_log_file": self.log.name, "cron_time": "t",
        }
        self.node = load(PIPE / "nodes_grouped/step_8_nodes/preterm_neonatal_dataset.py",
                         "create_preterm_neonatal_dataset", self.ns)

    def test_builds_after_successful_merge(self):
        result = self.node({"status": "Success"})
        self.assertEqual(result["status"], "Success")
        self.inject.assert_called_once()

    def test_still_builds_when_merge_failed(self):
        result = self.node({"status": "Failed", "message": "x"})
        self.assertEqual(result["status"], "Success")
        self.inject.assert_called_once()

    def test_still_builds_when_upstream_output_is_none(self):
        self.assertEqual(self.node(None)["status"], "Success")

    def test_never_returns_none(self):
        self.ns["table_exists"] = lambda *_: False
        self.assertIsNotNone(self.node({"status": "Success"}))
        self.inject.side_effect = RuntimeError("boom")
        self.ns["table_exists"] = lambda *_: True
        result = self.node({"status": "Success"})
        self.assertEqual(result["status"], "Failed")
        self.assertIn("Creating Preterm Neonatal Dataset", Path(self.log.name).read_text())

    def test_demo_env_is_skipped(self):
        self.ns["env"] = "demo"
        self.assertEqual(self.node({"status": "Success"})["message"], "Skippable Task")
        self.inject.assert_not_called()


class MergeNodeContractTests(unittest.TestCase):
    def setUp(self):
        self.log = tempfile.NamedTemporaryFile("w+", delete=False)
        self.ns = {
            "logging": logging, "cron_log_file": self.log.name, "cron_time": "t", "env": "dev",
            "formatError": str, "params": {"country": "zimbabwe"}, "seed_all_table": Mock(side_effect=RuntimeError("db down")),
        }
        self.node = load(PIPE / "nodes_grouped/step_7_nodes/merge_all.py",
                         "merge_raw_admissions_and_discharges", self.ns)

    def test_upstream_not_complete_returns_failure_dict_not_none(self):
        result = self.node(None)
        self.assertIsInstance(result, dict)
        self.assertEqual(result["status"], "Failed")

    def test_unexpected_error_returns_failure_dict_and_logs_partial_success(self):
        result = self.node({"status": "Success"})
        self.assertEqual(result["status"], "Failed")
        self.assertIn("Partial Success", Path(self.log.name).read_text())

    def test_failure_can_be_repeated(self):
        self.assertEqual(self.node(None), self.node(None))


class PipelineWiringTests(unittest.TestCase):
    def test_preterm_node_is_last_and_depends_on_merge(self):
        nodes_py = (PIPE / "nodes.py").read_text()
        self.assertRegex(nodes_py, r'create_preterm_neonatal_dataset,\s*inputs\s*=\s*"merge_raw_data_output"')
        pipeline_py = (PIPE / "pipeline.py").read_text()
        self.assertLess(pipeline_py.index("merge_raw_data_node,"),
                        pipeline_py.index("create_preterm_neonatal_dataset_node\n"))


if __name__ == "__main__":
    unittest.main()
