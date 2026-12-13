"""Lightweight query profiling for the pipeline.

Layer 1 (always on, near-free): every executed statement is timed. Statements slower
than ``NEOTREE_PROFILE_SLOW_SECONDS`` (default 5; 0 turns profiling off) are written to
``logs/query_profile.jsonl`` and aggregated into an end-of-run summary.

Layer 2 (opt-in, ``NEOTREE_EXPLAIN=1``): for slow statements, capture an EXPLAIN plan.
  * Plain ``EXPLAIN`` (planner estimates only) never executes the statement, so it is
    safe for SELECT and for INSERT/UPDATE/DELETE.
  * ``EXPLAIN ANALYZE`` (``NEOTREE_EXPLAIN_ANALYZE=1``) runs the statement again, so it is
    only used for statements that cannot write (SELECT/WITH without data-modifying
    keywords), inside a READ ONLY transaction that is rolled back.
  * ``NEOTREE_EXPLAIN_MATCH`` (comma separated) limits capture to operations/SQL containing
    one of the substrings; ``NEOTREE_EXPLAIN_MAX`` (default 25) caps plans per run.

Settings come from the ``[postgresql_<env>]`` section of conf/local/database.ini (for the
``--env`` being run) using the lowercase keys ``profile_slow_seconds``, ``profile_log``,
``explain``, ``explain_analyze``, ``explain_match`` and ``explain_max``. A real environment
variable (the NEOTREE_* names above) overrides the file, e.g. for a one-off run.

Queries and plans in this pipeline carry patient values, so everything written is
redacted (single-quoted literals replaced) and the file is created 0600.

Profiling must never break the pipeline: every public method swallows its own errors.
"""
import configparser
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime

FINGERPRINT_CHARS = 2000
LITERAL_RE = re.compile(r"'(?:[^']|'')*'")
NUMBER_RE = re.compile(r"\b\d+(?:\.\d+)?\b")
WRITE_KEYWORDS_RE = re.compile(r"\b(insert|update|delete|merge|create|alter|drop|truncate|grant|revoke|copy|call|do)\b", re.I)
EXPLAINABLE_RE = re.compile(r"^\s*\(?\s*(select|with|insert|update|delete)\b", re.I)
READ_ONLY_RE = re.compile(r"^\s*\(?\s*(select|with)\b", re.I)


def redact(text, limit=None):
    out = LITERAL_RE.sub("'<redacted>'", str(text))
    if limit and len(out) > limit:
        out = out[:limit] + "...<truncated>"
    return out


def fingerprint(sql):
    """Stable id for a query shape: literals and numbers removed, whitespace collapsed.

    Only the first FINGERPRINT_CHARS characters are used: it runs for every statement,
    and a 1000-row batched INSERT/UPDATE can be megabytes (hundreds of ms to regex). The
    head holds the statement kind, table and column list, which is what defines the shape.
    """
    shape = NUMBER_RE.sub("?", LITERAL_RE.sub("?", str(sql)[:FINGERPRINT_CHARS]))
    shape = re.sub(r"\s+", " ", shape).strip().lower()
    shape = re.sub(r"\s*([=,()<>])\s*", r"\1", shape)
    shape = re.sub(r"\((?:\?,)+\?\)", "(?...)", shape)                       # IN (?, ?, ?) lists
    shape = re.sub(r"values\s*\([^()]*\)(?:,\([^()]*\))*", "values(...)", shape)  # VALUES rows
    return hashlib.sha1(shape.encode()).hexdigest()[:12]


def is_explainable(sql):
    return bool(EXPLAINABLE_RE.match(str(sql)))


def is_read_only(sql):
    """True only for statements that cannot modify data (safe to EXPLAIN ANALYZE)."""
    text = LITERAL_RE.sub("''", str(sql))
    return bool(READ_ONLY_RE.match(text)) and not WRITE_KEYWORDS_RE.search(text)


def summarize_plan(plan_json):
    """Reduce an EXPLAIN (FORMAT JSON) result to the facts that drive tuning."""
    root = plan_json[0] if isinstance(plan_json, list) else plan_json
    top = root.get("Plan", {})
    nodes, seq_scans, misestimates = [], [], []

    def walk(node):
        nodes.append(node.get("Node Type"))
        if node.get("Node Type") == "Seq Scan":
            seq_scans.append({
                "relation": node.get("Relation Name"),
                "plan_rows": node.get("Plan Rows"),
                "actual_rows": node.get("Actual Rows"),
                "filter": redact(node.get("Filter", ""), 200) or None,
            })
        est, actual, loops = node.get("Plan Rows"), node.get("Actual Rows"), node.get("Actual Loops", 1)
        if est is not None and actual is not None:
            actual_total = actual * (loops or 1)
            ratio = (max(actual_total, 1) / max(est, 1))
            if ratio >= 10 or ratio <= 0.1:
                misestimates.append({"node": node.get("Node Type"), "relation": node.get("Relation Name"),
                                     "plan_rows": est, "actual_rows": actual_total})
        for child in node.get("Plans", []) or []:
            walk(child)

    walk(top)
    return {
        "total_cost": top.get("Total Cost"),
        "plan_rows": top.get("Plan Rows"),
        "planning_ms": root.get("Planning Time"),
        "execution_ms": root.get("Execution Time"),
        "node_types": sorted({n for n in nodes if n}),
        "seq_scans": seq_scans[:10],
        "misestimates": misestimates[:10],
    }


# database.ini key -> environment variable it stands in for
INI_KEYS = {
    "profile_slow_seconds": "NEOTREE_PROFILE_SLOW_SECONDS",
    "profile_log": "NEOTREE_PROFILE_LOG",
    "explain": "NEOTREE_EXPLAIN",
    "explain_analyze": "NEOTREE_EXPLAIN_ANALYZE",
    "explain_match": "NEOTREE_EXPLAIN_MATCH",
    "explain_max": "NEOTREE_EXPLAIN_MAX",
}


def env_name_from_argv(argv=None):
    for arg in (sys.argv if argv is None else argv):
        if str(arg).startswith("--env="):
            return str(arg).split("=", 1)[1]
    return None


def load_file_settings(path="conf/local/database.ini", env_name=None):
    """Profiler settings from the [postgresql_<env>] section of database.ini, keyed by their
    NEOTREE_* environment-variable names. Missing file/section/keys give an empty dict:
    profiling configuration must never stop the pipeline from starting."""
    try:
        env_name = env_name or env_name_from_argv()
        if not env_name or not os.path.exists(path):
            return {}
        parser = configparser.ConfigParser(interpolation=None)   # raw values (passwords may contain %)
        parser.read(path)
        section = f"postgresql_{env_name}"
        if not parser.has_section(section):
            return {}
        return {
            env_key: parser.get(section, ini_key).strip()
            for ini_key, env_key in INI_KEYS.items()
            if parser.has_option(section, ini_key) and parser.get(section, ini_key).strip() != ""
        }
    except Exception:
        logging.debug("could not read profiler settings from %s", path, exc_info=True)
        return {}


class QueryProfiler:
    def __init__(self, environ=None, log_path="logs/query_profile.jsonl", clock=time.perf_counter,
                 file_settings=None):
        # precedence: real environment variable > database.ini > built-in default
        env = dict(file_settings or {})
        env.update({k: v for k, v in (os.environ if environ is None else environ).items()
                    if k.startswith("NEOTREE_") and str(v).strip() != ""})
        self.slow_seconds = self._float(env.get("NEOTREE_PROFILE_SLOW_SECONDS"), 5.0)
        self.explain = str(env.get("NEOTREE_EXPLAIN", "")).strip().lower() in ("1", "true", "yes", "on")
        self.analyze = str(env.get("NEOTREE_EXPLAIN_ANALYZE", "")).strip().lower() in ("1", "true", "yes", "on")
        self.match = [m.strip().lower() for m in str(env.get("NEOTREE_EXPLAIN_MATCH", "")).split(",") if m.strip()]
        self.max_explains = int(self._float(env.get("NEOTREE_EXPLAIN_MAX"), 25))
        self.log_path = env.get("NEOTREE_PROFILE_LOG", log_path)
        self.clock = clock
        self.run_id = uuid.uuid4().hex[:8]
        self._lock = threading.Lock()
        self._explained = 0
        self._explained_fingerprints = set()
        self._stats = defaultdict(lambda: {"count": 0, "total": 0.0, "max": 0.0, "operation": None})

    @staticmethod
    def _float(value, default):
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @property
    def enabled(self):
        return self.slow_seconds > 0

    def _wants_explain(self, operation, sql, fp):
        if not (self.explain and is_explainable(sql)):
            return False
        if self.match:
            haystack = f"{operation} {sql[:400]}".lower()
            if not any(m in haystack for m in self.match):
                return False
        with self._lock:
            # one plan per query shape per run; shapes repeat thousands of times
            if fp in self._explained_fingerprints or self._explained >= self.max_explains:
                return False
            self._explained_fingerprints.add(fp)
            self._explained += 1
        return True

    def observe(self, kind, operation, sql, seconds, rows=None, explain_runner=None):
        """Record one executed statement. ``explain_runner(sql, analyze)`` must return the
        parsed EXPLAIN (FORMAT JSON) result; it is only called for slow, explainable
        statements when explain capture is on."""
        try:
            if not self.enabled:
                return
            fp = fingerprint(sql)
            with self._lock:
                entry = self._stats[fp]
                entry["count"] += 1
                entry["total"] += seconds
                entry["max"] = max(entry["max"], seconds)
                entry["operation"] = entry["operation"] or str(operation)[:120]
                entry["sample"] = entry.get("sample") or redact(sql, 300)
            if seconds < self.slow_seconds:
                return

            record = {
                "ts": datetime.now().isoformat(timespec="seconds"), "run": self.run_id, "kind": kind,
                "operation": str(operation)[:200], "fingerprint": fp, "seconds": round(seconds, 2),
                "rows": rows, "sql": redact(sql, 2000),
            }
            if explain_runner is not None and self._wants_explain(str(operation), str(sql), fp):
                use_analyze = self.analyze and is_read_only(sql)
                try:
                    plan = explain_runner(sql, use_analyze)
                    record["explain_mode"] = "analyze" if use_analyze else "estimate"
                    record["plan_summary"] = summarize_plan(plan)
                    record["plan"] = json.loads(redact(json.dumps(plan)))
                except Exception as exc:    # a failed EXPLAIN must not matter to the run
                    record["explain_error"] = redact(exc, 300)
            self._write(record)
            logging.info("SLOW QUERY %.1fs [%s] %s", seconds, fp, record["operation"])
        except Exception:
            logging.debug("query profiler failed", exc_info=True)

    def _write(self, record):
        directory = os.path.dirname(self.log_path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        fd = os.open(self.log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as handle:
            handle.write(json.dumps(record, default=str) + "\n")

    def summary_lines(self, top=15):
        """Biggest time sinks of the run, aggregated by query shape."""
        try:
            with self._lock:
                items = sorted(self._stats.items(), key=lambda kv: kv[1]["total"], reverse=True)[:top]
            return [
                f"{e['total']:8.1f}s total  {e['count']:6d} calls  max {e['max']:7.1f}s  [{fp}] {e['operation']}"
                for fp, e in items
            ]
        except Exception:
            return []

    def log_summary(self, top=15):
        lines = self.summary_lines(top)
        if lines:
            logging.info("QUERY PROFILE (top %d by total time, run %s):\n  %s", len(lines), self.run_id,
                         "\n  ".join(lines))


profiler = QueryProfiler(file_settings=load_file_settings())
