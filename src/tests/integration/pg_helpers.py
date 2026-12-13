"""Helpers for integration tests that need a real PostgreSQL.

Safety: tests only ever connect to a *local* throwaway database named
``neotree_pipeline_test`` (override with NEOTREE_TEST_DB, which must also end in
``_test``). Credentials come from the ``[postgresql_dev]`` profile of
conf/local/database.ini, or from NEOTREE_TEST_{HOST,USER,PASSWORD}. The database
is expected to exist already; every test works inside its own schema which is
dropped afterwards, so nothing persists.
"""
import ast
import configparser
import os
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL_FUNCTIONS = ROOT / "conf/common/sql_functions.py"
TEST_DB = os.environ.get("NEOTREE_TEST_DB", "neotree_pipeline_test")


def connection_params():
    params = {}
    ini = ROOT / "conf/local/database.ini"
    if ini.exists():
        parser = configparser.ConfigParser()
        parser.read(ini)
        if parser.has_section("postgresql_dev"):
            params = dict(parser.items("postgresql_dev"))
    host = os.environ.get("NEOTREE_TEST_HOST", params.get("host", "localhost"))
    if host not in ("localhost", "127.0.0.1"):
        raise RuntimeError("Integration tests only run against a local database, got %r" % host)
    if not TEST_DB.endswith("_test"):
        raise RuntimeError("Test database name must end in _test, got %r" % TEST_DB)
    return dict(
        host=host,
        port=int(params.get("port", 5432)),
        user=os.environ.get("NEOTREE_TEST_USER", params.get("user")),
        password=os.environ.get("NEOTREE_TEST_PASSWORD", params.get("password")),
        dbname=TEST_DB,
    )


def connect():
    import psycopg2
    return psycopg2.connect(**connection_params())


def database_available():
    try:
        connect().close()
        return True
    except Exception:
        return False


def load_functions(names, namespace=None, path=SQL_FUNCTIONS):
    """Load named top-level functions/assignments from a module without importing it
    (importing conf.common.sql_functions opens a database engine at import time)."""
    namespace = {} if namespace is None else namespace
    tree = ast.parse(Path(path).read_text())
    wanted = [
        node for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in names)
        or (isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id in names for t in node.targets))
    ]
    exec(compile(ast.Module(body=wanted, type_ignores=[]), str(path), "exec"), namespace)
    return namespace


@unittest.skipUnless(database_available(), "local test database not available")
class PgTestCase(unittest.TestCase):
    """Gives each test a fresh schema (self.schema) and cursor (self.cur)."""

    def setUp(self):
        self.conn = connect()
        self.conn.autocommit = True
        self.cur = self.conn.cursor()
        self.schema = "it_" + uuid.uuid4().hex[:10]
        self.cur.execute('CREATE SCHEMA "%s"' % self.schema)

    def tearDown(self):
        try:
            self.cur.execute('DROP SCHEMA IF EXISTS "%s" CASCADE' % self.schema)
        finally:
            self.conn.close()

    def q(self, sql, params=None):
        self.cur.execute(sql, params)
        return self.cur.fetchall() if self.cur.description else None

    def run_sql(self, sql):
        """Run SQL the way the pipeline does: one transaction, committed or rolled back."""
        self.conn.autocommit = False
        try:
            self.cur.execute(sql)
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            self.conn.autocommit = True
