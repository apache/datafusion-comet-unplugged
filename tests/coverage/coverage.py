# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Compares comet-connect with Spark, and writes the status tables of docs/compatibility/.

  coverage.py record [--comet DIR]  runs everything on Spark, and saves its answers
  coverage.py run [--update]        runs everything on comet-connect, and compares

`record` needs Java and the full `pyspark` package. `run` needs neither: `pyspark-client` is enough.
See CONTRIBUTING.md for the commands.

There are three suites: the examples in the documentation of Spark's built-in functions, the features
of features.py, and the SQL file tests of the Comet plugin, from the Comet checkout given to `record`.
`run` prints what changed since the statuses in status.json, and exits with 1 if something got worse.
With --update it also rewrites status.json and the tables.
"""

import argparse
import collections
import datetime
import decimal
import glob
import json
import math
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
DOCS = os.path.join(ROOT, "docs", "compatibility")
ANSWERS = os.path.join(HERE, "spark-answers.json")
COMET_ANSWERS = os.path.join(HERE, "comet-answers.json")
STATUS = os.path.join(HERE, "status.json")
TIMEOUT = 60

# From best to worst.
SAME, PARTLY, TYPE, WRONG, FAILS, MISSING = STATUSES = [
    "same", "partly", "type", "wrong", "fails", "missing"]
LABELS = {
    SAME: "Same as Spark", PARTLY: "Partly", TYPE: "Different type", WRONG: "Different result",
    FAILS: "Fails", MISSING: "Missing"}

# Answers that depend on the time, the machine or a random generator. Only their types are compared.
VARIES = re.compile(
    r"\b(rand|randn|random|randstr|uniform|shuffle|uuid|now|curdate|current_\w+|session_user|user|"
    r"localtimestamp|version|input_file_\w+|monotonically_increasing_id|spark_partition_id|"
    r"unix_timestamp|try_aes_encrypt|aes_encrypt|java_method|reflect)\s*\(|"
    r"\bcurrent_(date|timestamp|time|user)\b", re.I)

# Spark documents the cast functions without examples.
CAST_EXAMPLES = {
    "boolean": "'true'", "binary": "'a'", "string": "1", "date": "'2024-01-31'",
    "timestamp": "'2024-01-31 01:02:03'", "time": "'01:02:03'"}


# ---------------------------------------------------------------------------
# Answers
# ---------------------------------------------------------------------------


def encode(v):
    """A value of a row as JSON that keeps its kind."""
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return {"float": repr(v)}
    if isinstance(v, decimal.Decimal):
        return {"decimal": str(v)}
    if isinstance(v, (bytes, bytearray)):
        return {"binary": bytes(v).hex()}
    if isinstance(v, (datetime.date, datetime.time)):
        return {"time": v.isoformat()}
    if isinstance(v, dict):
        return {"map": sorted(([encode(k), encode(x)] for k, x in v.items()), key=json.dumps)}
    if isinstance(v, (list, tuple)):
        return [encode(x) for x in v]
    return {"other": str(v)}


def number(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, dict):
        if "float" in v:
            return float(v["float"])
        if "decimal" in v:
            return decimal.Decimal(v["decimal"])
    return None


def equal(a, b):
    """Whether two encoded values are equal, whatever their types. Doubles may differ in the last
    digits, because the order of a sum is not fixed."""
    x, y = number(a), number(b)
    if x is not None and y is not None:
        if isinstance(x, float) or isinstance(y, float):
            x, y = float(x), float(y)
            if math.isnan(x) or math.isnan(y):
                return math.isnan(x) and math.isnan(y)
            if x == 0 and y == 0:
                return math.copysign(1, x) == math.copysign(1, y)
            return x == y or math.isclose(x, y, rel_tol=1e-9)
        return x == y
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(equal, a, b))
    if isinstance(a, dict) and isinstance(b, dict) and a.keys() == b.keys():
        (x,), (y,) = a.values(), b.values()
        return equal(x, y) if isinstance(x, list) else x == y
    return type(a) is type(b) and a == b


def same_rows(a, b, ordered):
    if ordered or not isinstance(a, list) or not isinstance(b, list):
        return equal(a, b)
    if len(a) != len(b):
        return False
    rest = list(b)
    for row in a:
        i = next((i for i, other in enumerate(rest) if equal(row, other)), None)
        if i is None:
            return False
        del rest[i]
    return True


def sort_lists(v):
    if isinstance(v, list):
        return sorted(map(sort_lists, v), key=json.dumps)
    return v


def first_line(e):
    text = re.sub(r"\s+", " ", str(e).split("JVM stacktrace")[0]).strip()
    # Scratch directories differ from run to run.
    text = re.sub(r"(file:)?/\S*/coverage-\w+/\w+", "<dir>", text)
    # DataFusion suggests a different name each time.
    return re.sub(r"\.? Did you mean '\w+'\?", "", text)[:400]


def readable(df, types):
    """PySpark has no Python values for these types, so they are read as strings."""
    unreadable = [bool(re.match(r"interval($| year| month)|time\(", t)) for t in types]
    if not any(unreadable):
        return df
    names = [f"c{i}" for i in range(len(types))]
    df = df.toDF(*names)
    return df.select([df[n].cast("string") if u else df[n] for n, u in zip(names, unreadable)])


def answer(probe):
    """What `probe` returns, as {types, rows} for a DataFrame, {value}, or {error}."""
    box = {}

    def work():
        try:
            out = probe()
            if hasattr(out, "collect") and hasattr(out, "schema"):
                types = [f.dataType.simpleString() for f in out.schema.fields]
                rows = readable(out, types).collect()
                box["answer"] = {"types": types, "rows": encode([list(r) for r in rows])}
            else:
                box["answer"] = {"value": encode(out)}
        except Exception as e:
            box["answer"] = {"error": first_line(e) or type(e).__name__}

    t = threading.Thread(target=work, daemon=True)
    t.start()
    t.join(TIMEOUT)
    return box.get("answer", {"error": f"no answer after {TIMEOUT} s", "hung": True})


# These give the values of a group in no fixed order.
UNORDERED = re.compile(r"\b(collect_set|collect_list|array_agg)\s*\(", re.I)
# An error because something is not implemented is not the error that Spark gives.
NOT_IMPLEMENTED = re.compile(
    r"not supported|unsupported|not implemented|not yet|ParserError|TokenizerError|PARSE_SYNTAX|"
    r"No function matches|coerce|no answer after|UNAVAILABLE|not found|No field named", re.I)
# PySpark could not read Spark's answer: an interval inside an array, or a year after 9999.
UNREADABLE = re.compile(r"fromInternal is not implemented|^year -?\d+ is out of range|^date value out of range")
NO_FUNCTION = re.compile(r"(?:Invalid function|[Uu]nknown function|[Tt]able function(?: not found:)?) ['`]?(\w+)['`]?")


def compare(spark, ours, sql="", ordered=False):
    """The status of `ours`, and why when it is not the same as Spark's."""
    if "error" in ours:
        missing = NO_FUNCTION.search(ours["error"])
        if missing:
            return MISSING, f"no function `{missing[1]}`"
        if "error" in spark and not NOT_IMPLEMENTED.search(ours["error"]):
            return SAME, ""
        return FAILS, ours["error"]
    if "error" in spark:
        return WRONG, "Spark gives an error: " + spark["error"]
    if "value" in spark:
        ok = "value" in ours and equal(spark["value"], ours["value"])
        return (SAME, "") if ok else (WRONG, f"{show(ours)}, Spark gives {show(spark)}")
    if len(spark["types"]) != len(ours["types"]):
        return WRONG, f"{len(ours['types'])} columns, Spark gives {len(spark['types'])}"
    if UNORDERED.search(sql):
        spark, ours = ({**a, "rows": sort_lists(a["rows"])} for a in (spark, ours))
    if not VARIES.search(sql) and not same_rows(spark["rows"], ours.get("rows"), ordered):
        return WRONG, f"{show(ours)}, Spark gives {show(spark)}"
    if spark["types"] != ours["types"]:
        a, b = next((a, b) for a, b in zip(ours["types"], spark["types"]) if a != b)
        return TYPE, f"`{a}`, Spark gives `{b}`"
    return SAME, ""


def show(answer):
    """A short form of an answer for a table."""

    def plain(v):
        if isinstance(v, dict):
            (v,) = v.values()
        if isinstance(v, list):
            return "[" + ", ".join(plain(x) for x in v) + "]"
        return "NULL" if v is None else str(v)

    v = answer.get("rows", answer.get("value"))
    while isinstance(v, list) and len(v) == 1:
        (v,) = v
    text = plain(v)
    return "`" + (text if len(text) <= 60 else text[:57] + "...") + "`"


# ---------------------------------------------------------------------------
# The suites. Each runs on an engine, and returns its answers.
# ---------------------------------------------------------------------------


class Spark:
    """Spark in this process. Each suite or file gets a session and a database of its own."""

    def __init__(self, scratch):
        from pyspark.sql import SparkSession

        self.scratch = scratch
        self.databases = 0
        self.root = (
            SparkSession.builder.master("local[4]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.warehouse.dir", f"{scratch}/warehouse")
            .config("spark.driver.extraJavaOptions", f"-Duser.timezone=UTC -Dderby.system.home={scratch}")
            .getOrCreate()
        )
        self.root.sparkContext.setLogLevel("OFF")

    def session(self):
        s = self.root.newSession()
        self.databases += 1
        s.sql(f"CREATE DATABASE coverage_{self.databases}")
        s.sql(f"USE coverage_{self.databases}")
        s.conf.set("spark.sql.timeType.enabled", "true")
        return s

    def statement(self, s, sql):
        return s.sql(sql)

    def recover(self, answer):
        return False

    def stop(self):
        self.root.stop()


class CometConnect:
    """A comet-connect server, started again if it dies or hangs."""

    def __init__(self, scratch, binary, url):
        self.scratch, self.binary, self.url, self.process = scratch, binary, url, None
        self.starts = 0
        # Never dropped: a session that is garbage collected shuts down a thread pool that PySpark
        # shares between sessions, which can deadlock with the query of another session.
        self.sessions = []
        if not url:
            self.start()

    def start(self):
        self.starts += 1
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        directory = f"{self.scratch}/server-{self.starts}"
        os.makedirs(directory)
        with open(f"{self.scratch}/server-{self.starts}.log", "w") as log:
            self.process = subprocess.Popen(
                [self.binary, "--bind", f"127.0.0.1:{port}"], cwd=directory, stdout=log, stderr=log)
        self.url = f"sc://127.0.0.1:{port}"
        for _ in range(100):
            with socket.socket() as sock:
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    return
            time.sleep(0.1)
        sys.exit(f"comet-connect did not start: see {self.scratch}/server-{self.starts}.log")

    def session(self):
        from pyspark.sql import SparkSession

        s = SparkSession.builder.remote(self.url).create()
        self.sessions.append(s)
        s.conf.set("spark.sql.session.timeZone", "UTC")
        s.conf.set("spark.sql.warehouse.dir", tempfile.mkdtemp(dir=self.scratch))
        return s

    def statement(self, s, sql):
        """Runs a statement of Comet's tests. CREATE TABLE ... USING is not supported yet, and
        nearly every file starts with it, so the DataFrame API creates the table instead."""
        m = re.fullmatch(
            r"\s*CREATE\s+TABLE\s+(\w+)\s*\((.*)\)\s*USING\s+parquet\s*;?\s*", sql, re.I | re.S)
        if not m:
            return s.sql(sql)
        columns = re.sub(r"--[^\n]*", "", m[2])
        return s.createDataFrame([], columns).write.saveAsTable(m[1])

    def recover(self, answer):
        """Starts the server again if it died or hung. Returns whether it did."""
        if self.process and (answer.get("hung") or self.process.poll() is not None):
            self.stop()
            self.start()
            return True
        return False

    def stop(self):
        if self.process:
            self.process.kill()
            self.process.wait()


def sql_probe(engine, s, sql):
    return lambda: s.sql(sql)


def builtin_functions(spark):
    """The built-in functions of Spark, with the examples in their documentation."""
    infos = spark.root._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.listBuiltinFunctionInfos()
    functions = []
    for i in sorted(infos, key=lambda i: i.getName()):
        name = i.getName()
        examples = re.findall(r"^\s*> (SELECT\b.*?);\s*$", i.getExamples(), re.M | re.S | re.I)
        if not examples and re.fullmatch(r"\w+", name):
            examples = [f"SELECT {name}({CAST_EXAMPLES.get(name, repr('1'))})"]
        if i.getGroup() == "generator_funcs":
            # Spark has these as functions and as table functions, and lists either one.
            calls = sorted({re.sub(r"^SELECT (\* FROM )?", "", q, flags=re.I) for q in examples})
            examples = [f"SELECT {start}{c}" for c in calls for start in ("", "* FROM ")]
        functions.append({"name": name, "group": i.getGroup(), "examples": examples})
    return functions


def run_functions(engine, functions, progress):
    s = engine.session()
    answers = {}
    for f in functions:
        for sql in f["examples"]:
            if sql not in answers:
                answers[sql] = answer(sql_probe(engine, s, sql))
                if engine.recover(answers[sql]):
                    s = engine.session()
                progress()
    return answers


def all_features():
    from features import FEATURES

    for page, sections in FEATURES.items():
        for section, features in sections.items():
            for name, use in features.items():
                yield f"{page}/{section}/{name}", use


def run_features(engine, progress):
    from features import setup

    answers = {}
    for key, use in all_features():
        s = engine.session()

        def probe():
            setup(s)
            if callable(use):
                return use(s, tempfile.mkdtemp(dir=engine.scratch))
            for sql in use[:-1]:
                s.sql(sql).collect()
            return s.sql(use[-1])

        answers[key] = answer(probe)
        engine.recover(answers[key])
        progress()
    return answers


def parse_comet_file(path):
    """The records of a SQL file test, as Comet's SqlFileTestParser reads them, or None if the file
    is not for Spark 4.1."""
    records, configs = [], {}
    with open(path) as f:
        lines = f.read().split("\n")
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        i += 1
        if m := re.fullmatch(r"--\s*(Min|Max)SparkVersion:\s*(.+)", line):
            version = tuple(int(x) for x in m[2].strip().split("."))[:2]
            if (m[1] == "Min" and version > (4, 1)) or (m[1] == "Max" and version < (4, 1)):
                return None
        elif m := re.fullmatch(r"--\s*(?:Config|ConfigMatrix):\s*([^=]+)=(.*)", line):
            # Of a matrix, only the first value.
            if not m[1].strip().startswith("spark.comet."):
                configs[m[1].strip()] = m[2].split(",")[0].strip() if "Matrix" in line else m[2].strip()
        elif line == "statement" or line.startswith("query"):
            start, sql = i + 1, []
            while i < len(lines) and lines[i].strip():
                sql.append(lines[i])
                i += 1
            if "ignore(" not in line:
                sql = "\n".join(sql).strip().rstrip(";")
                records.append({"line": start, "query": line != "statement", "sql": sql})
    return {"configs": configs, "records": records}


def run_comet(engine, files, progress):
    answers = {}
    for name, test in files.items():
        s = engine.session()
        answers[name] = []
        for key, value in test["configs"].items():
            answer(lambda: s.conf.set(key, value))
        for r in test["records"]:

            def probe():
                out = engine.statement(s, r["sql"])
                if r["query"]:
                    return out
                if out is not None:
                    out.collect()

            a = answer(probe)
            answers[name].append(a)
            if engine.recover(a):
                break
        answers[name] += [{"error": "the server stopped"}] * (len(test["records"]) - len(answers[name]))
        progress()
    return answers


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def progress_for(what):
    count = [0]

    def progress():
        count[0] += 1
        if count[0] % 25 == 0 and sys.stderr.isatty():
            print(f"\r{what}: {count[0]}", end="", file=sys.stderr)

    return progress


def save(path, value):
    with open(path, "w") as f:
        json.dump(value, f, indent=1, sort_keys=True, ensure_ascii=False)
        f.write("\n")


def load(path):
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


def record(args, scratch):
    engine = Spark(scratch)
    try:
        if not args.comet or args.all:
            functions = builtin_functions(engine)
            examples = run_functions(engine, functions, progress_for("examples"))
            # Some examples need a setting or a package that Spark does not have by default. An
            # example that is about an error raises it itself.
            examples = {
                q: a for q, a in examples.items()
                if "USER_RAISED_EXCEPTION" in a.get("error", "USER_RAISED_EXCEPTION")}
            for f in functions:
                f["examples"] = [q for q in f["examples"] if q in examples]
            # Not compared, and they can hold the name of the user or the machine.
            for q, a in examples.items():
                if VARIES.search(q) and "rows" in a:
                    a["rows"] = None
            save(ANSWERS, {
                "spark": engine.root.version,
                "functions": functions,
                "examples": examples,
                "features": run_features(engine, progress_for("features")),
            })
        if args.comet:
            base = os.path.join(args.comet, "spark/src/test/resources/sql-tests")
            paths = sorted(glob.glob(f"{base}/**/*.sql", recursive=True))
            if not paths:
                sys.exit(f"no SQL file tests in {base}")
            files = {}
            for p in paths:
                name = os.path.relpath(p, base)
                # Iceberg tables need a catalog, and framework/ tests Comet's own test runner.
                if not name.startswith(("iceberg/", "framework/")) and (test := parse_comet_file(p)):
                    files[name] = test
            commit = subprocess.run(
                ["git", "-C", args.comet, "rev-parse", "--short=10", "HEAD"],
                capture_output=True, text=True).stdout.strip()
            save(COMET_ANSWERS, {
                "spark": engine.root.version, "comet": commit, "files": files,
                "answers": run_comet(engine, files, progress_for("files"))})
    finally:
        engine.stop()


def version_of(crate):
    with open(os.path.join(ROOT, "Cargo.lock")) as f:
        return re.search(rf'name = "{crate}"\nversion = "([^"]+)"', f.read())[1]


def function_status(function, spark, ours):
    if not function["examples"]:
        return None, ""
    results = [
        compare(spark[q], ours[q], q, bool(re.search(r"\bORDER BY\b[^()]*$", q, re.I)))
        for q in function["examples"]]
    bad = [r for r in results if r[0] != SAME]
    if not bad:
        return SAME, ""
    status, why = bad[0]
    # Another function of the example can be the one that is missing.
    if status == MISSING and why != f"no function `{function['name']}`":
        status = FAILS
    if len(bad) < len(results):
        return PARTLY, f"{len(results) - len(bad)} of {len(results)} examples. {LABELS[status]}: {why}"
    return status, why


def run(args, scratch):
    spark = load(ANSWERS) or sys.exit("no spark-answers.json: run `coverage.py record` first")
    comet = load(COMET_ANSWERS)
    before = load(STATUS) or {}
    details = {}
    status = {
        "versions": {
            "spark": spark["spark"],
            **{c: version_of(c) for c in ("datafusion-spark", "datafusion", "ballista")}},
        "functions": {}, "features": {}, "comet": before.get("comet", {}),
    }
    engine = CometConnect(scratch, args.binary, args.url)
    try:
        ours = run_functions(engine, spark["functions"], progress_for("examples"))
        for f in spark["functions"]:
            s, why = function_status(f, spark["examples"], ours)
            if s:
                status["functions"][f["name"]] = s
                details[f["name"]] = why
        ours = run_features(engine, progress_for("features"))
        for key, use in all_features():
            if key not in spark["features"]:
                sys.exit(f"Spark's answer to {key!r} is not recorded: run `coverage.py record`")
            ordered = isinstance(use, list) and bool(re.search(r"\bORDER BY\b[^()]*$", use[-1], re.I))
            sql = use[-1] if isinstance(use, list) else ""
            status["features"][key], details[key] = compare(
                spark["features"][key], ours[key], sql, ordered)
        if comet:
            status["versions"]["comet"] = comet["comet"]
            status["comet"] = {}
            ours = run_comet(engine, comet["files"], progress_for("files"))
            for name, test in comet["files"].items():
                passed = total = 0
                failures = []
                broken = ""
                for r, a, b in zip(test["records"], comet["answers"][name], ours[name]):
                    if not r["query"]:
                        if "error" in b and "error" not in a:
                            failures.append(f"{r['line']}: statement: {b['error']}")
                            broken = f" (the statement at line {r['line']} failed)"
                        continue
                    if UNREADABLE.search(a.get("error", "")):
                        continue
                    ordered = bool(re.search(r"\bORDER BY\b[^()]*$", r["sql"], re.I))
                    s, why = compare(a, b, r["sql"], ordered)
                    total += 1
                    passed += s == SAME
                    if s != SAME:
                        failures.append(f"{r['line']}: {FAILS if broken else s}: {why}{broken}")
                if total:
                    status["comet"][name] = [passed, total]
                details["comet/" + name] = failures
        elif before.get("comet"):
            status["versions"]["comet"] = before["versions"].get("comet")
            print("Skipped Comet's SQL file tests: record them with `coverage.py record --comet DIR`.")
    finally:
        engine.stop()

    save(args.details, details)
    print(f"Why each one fails: {args.details}\n")
    for suite in ("functions", "features"):
        counts = collections.Counter(status[suite].values())
        print(f"{suite}: " + ", ".join(f"{counts[s]} {LABELS[s].lower()}" for s in STATUSES))
    if status["comet"]:
        passed, total = map(sum, zip(*status["comet"].values()))
        print(f"comet's SQL file tests: {passed} of {total} queries pass")
    worse = changes(before, status)
    if args.update:
        save(STATUS, status)
        write_docs(spark, status, details)
        print("\nUpdated status.json and docs/compatibility/")
    return 1 if worse else 0


def changes(before, after):
    worse, better = [], []
    for suite in ("functions", "features"):
        for key, s in after[suite].items():
            old = before.get(suite, {}).get(key)
            if old and old != s:
                (worse if STATUSES.index(s) > STATUSES.index(old) else better).append(
                    f"{key}: {LABELS[old]} -> {LABELS[s]}")
    for key, (passed, total) in after["comet"].items():
        old = before.get("comet", {}).get(key)
        # A file that changed in Comet can't be compared.
        if old and old[1] == total and old[0] != passed:
            (worse if passed < old[0] else better).append(f"{key}: {old[0]} -> {passed} of {total}")
    for title, items in (("Better", better), ("Worse", worse)):
        if items:
            print(f"\n{title} ({len(items)}):")
            print("\n".join("  " + i for i in items))
    return worse


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------

BEGIN = "<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->"
END = "<!-- End of the part written by tests/coverage/coverage.py. -->"


def cell(text):
    """The first sentence or so of an error, for a table."""
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"^(Error during planning|This feature is not implemented|SQL error|Execution error): ", "", text)
    text = text.split(" No function matches")[0].split(" You might need")[0].split(" Did you mean")[0]
    text = text if len(text) <= 140 else text[:137] + "..."
    if text.count("`") % 2:
        text = text.replace("`", "'")
    if "`" not in text:
        text = text.replace("<", "&lt;").replace("*", "\\*").replace("_", "\\_")
    return text.replace("|", "\\|")


def replace_part(page, text):
    path = os.path.join(DOCS, page)
    with open(path) as f:
        old = f.read()
    if BEGIN not in old or END not in old:
        sys.exit(f"{path} does not have the markers of the written part")
    head, rest = old.split(BEGIN, 1)
    with open(path, "w") as f:
        f.write(f"{head}{BEGIN}\n\n{text.strip()}\n\n{END}{rest.split(END, 1)[1]}")


def percent(n, total):
    return f"{100 * n / max(total, 1):.0f}%"


def write_docs(spark, status, details):
    functions = status["functions"]
    groups = collections.defaultdict(list)
    for f in spark["functions"]:
        if f["name"] in functions:
            groups[f["group"]].append(f["name"])

    def title(group):
        special = {"agg": "Aggregate", "st": "Geospatial", "xml": "XML", "json": "JSON", "csv": "CSV", "url": "URL", "datetime": "Date and time", "misc": "Other"}
        name = group.removesuffix("_funcs")
        return special.get(name, name.capitalize())

    def code(name):
        return "`` | ``" if name == "|" else f"`{name}`"

    ordered = sorted(groups, key=title)
    out = ["| Group | " + " | ".join(LABELS[s] for s in STATUSES) + " | Total |", "|---" * 8 + "|"]
    for g in ordered + [None]:
        names = groups[g] if g else list(functions)
        counts = collections.Counter(functions[n] for n in names)
        label = f"[{title(g)}](#{title(g).lower().replace(' ', '-')})" if g else "**All**"
        out.append(f"| {label} | " + " | ".join(str(counts[s] or "") for s in STATUSES) + f" | {len(names)} |")
    for g in ordered:
        out += ["", f"## {title(g)}", ""]
        for s in (SAME, MISSING):
            names = [code(n) for n in groups[g] if functions[n] == s]
            if names:
                out += [f"{LABELS[s]}: {', '.join(names)}", ""]
        rest = [n for n in groups[g] if functions[n] not in (SAME, MISSING)]
        if rest:
            out += ["| Function | Status | Details |", "|---|---|---|"]
            out += [f"| {code(n)} | {LABELS[functions[n]]} | {cell(details[n])} |" for n in rest]
    replace_part("functions.md", "\n".join(out))

    pages = collections.defaultdict(lambda: collections.defaultdict(list))
    for key, use in all_features():
        page, section, name = key.split("/", 2)
        pages[page][section].append((name, key))
    for page, sections in pages.items():
        out = []
        for section, features in sections.items():
            out += [f"## {section}", "", "| Feature | Status | Details |", "|---|---|---|"]
            for name, key in features:
                s = status["features"][key]
                name = name.replace("|", "\\|")
                out.append(f"| {name} | {LABELS[s]} | {cell(details[key])} |")
            out.append("")
        replace_part(f"{page}.md", "\n".join(out))

    v = status["versions"]
    out = [
        f"Measured with datafusion-spark {v['datafusion-spark']}, DataFusion {v['datafusion']} and "
        f"Ballista {v['ballista']}, against Spark {v['spark']}.", "",
        "| | " + " | ".join(LABELS[s] for s in STATUSES) + " | Total |", "|---" * 8 + "|"]
    rows = [("[Functions](functions.md)", list(functions.values()))]
    for page, name in (("sql", "SQL syntax"), ("types", "Types and casts"), ("spark-connect", "Spark Connect")):
        rows.append((f"[{name}]({page}.md)", [s for k, s in status["features"].items() if k.startswith(page + "/")]))
    for name, values in rows:
        c = collections.Counter(values)
        out.append(f"| {name} | " + " | ".join(str(c[s] or "") for s in STATUSES) + f" | {len(values)} |")
    if status["comet"]:
        out += ["", "## Comet's SQL file tests", "",
                "Queries of the Comet plugin's [SQL file tests](https://datafusion.apache.org/comet/contributor-guide/sql-file-tests.html)"
                f" that give Spark's answer, at Comet commit `{v['comet']}`.", "",
                "| Tests | Pass | Total | |", "|---|---|---|---|"]
        dirs = collections.defaultdict(lambda: [0, 0])
        for name, (passed, total) in status["comet"].items():
            for d in (os.path.dirname(name), "All"):
                dirs[d][0] += passed
                dirs[d][1] += total
        for d in sorted(dirs, key=lambda d: (d == "All", d)):
            passed, total = dirs[d]
            out.append(f"| {'**All**' if d == 'All' else f'`{d}`'} | {passed} | {total} | {percent(passed, total)} |")
    replace_part("README.md", "\n".join(out))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("record", help="save Spark's answers")
    p.add_argument("--comet", metavar="DIR", help="record only Comet's SQL file tests, from this checkout")
    p.add_argument("--all", action="store_true", help="with --comet, record the other suites too")
    p = commands.add_parser("run", help="compare comet-connect with Spark's answers")
    p.add_argument("--binary", default=os.path.join(ROOT, "target/debug/comet-connect"))
    p.add_argument("--url", help="a running server to use, such as sc://localhost:15002")
    p.add_argument("--update", action="store_true", help="rewrite status.json and the tables")
    p.add_argument("--details", default=os.path.join(HERE, "details.json"))
    args = parser.parse_args()
    if args.command == "run":
        args.binary = os.path.abspath(args.binary)
        if not args.url and not os.path.exists(args.binary):
            sys.exit(f"no {args.binary}: run `cargo build --bin comet-connect` first")
    os.environ["TZ"] = "UTC"
    time.tzset()
    scratch = tempfile.mkdtemp(prefix="coverage-")
    code = (record if args.command == "record" else run)(args, scratch)
    shutil.rmtree(scratch, ignore_errors=True)
    # A probe that hung still has its thread.
    sys.stdout.flush()
    os._exit(code or 0)


if __name__ == "__main__":
    main()
