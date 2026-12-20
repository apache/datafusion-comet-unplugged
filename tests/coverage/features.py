# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""The features of Spark that coverage.py checks, other than the built-in functions.

Each section is a page of docs/compatibility/ and a heading on it. A feature is a name and how to use
it: SQL statements, of which the last one's rows are compared with Spark's, or a function of the
session and a scratch directory, which returns a DataFrame or a plain value to compare.

The views `emp` and `nested` of setup() exist in every session. Give a table that a feature creates a
name no other feature uses. Sort rows or leave the order out: rows are compared in order only when the
SQL has an ORDER BY.
"""

import contextlib
import io

from pyspark.sql import Window, functions as F, types as T


def setup(spark):
    spark.createDataFrame(
        [(1, "ann", "eng", 100.0), (2, "bob", "eng", 80.0), (3, "cat", "ops", 70.0), (4, "dan", None, None)],
        "id int, name string, dept string, salary double",
    ).createOrReplaceTempView("emp")
    spark.createDataFrame(
        [(1, [10, 20], {"a": 1}, (1, "x")), (2, [], {}, (2, "y")), (3, None, None, None)],
        "id int, xs array<int>, m map<string,int>, s struct<a:int,b:string>",
    ).createOrReplaceTempView("nested")


def emp(s):
    return s.table("emp")


def nested(s):
    return s.table("nested")


def round_trip(fmt, **options):
    def probe(s, d):
        emp(s).select("id", "name").write.format(fmt).options(**options).save(f"{d}/t")
        return s.read.format(fmt).options(**options).schema("id int, name string").load(f"{d}/t")

    return probe


def temp_view_after(*statements):
    """Runs statements that return nothing to compare, then the last one."""

    def probe(s, d):
        for q in statements[:-1]:
            s.sql(q.replace("{d}", d)).collect()
        return s.sql(statements[-1].replace("{d}", d))

    return probe


def save_mode(mode):
    def probe(s, d):
        emp(s).select("id").write.parquet(f"{d}/t")
        emp(s).select("id").write.mode(mode).parquet(f"{d}/t")
        return s.read.parquet(f"{d}/t")

    return probe


def partitioned(s, d):
    emp(s).where("dept is not null").write.partitionBy("dept").parquet(f"{d}/t")
    return s.read.parquet(f"{d}/t").where("dept = 'eng'").select("id", "dept")


def save_as_table(s, d):
    emp(s).write.saveAsTable("t_save_as")
    emp(s).write.insertInto("t_save_as")
    return s.table("t_save_as")


def write_to(s, d):
    emp(s).writeTo("t_write_to").using("parquet").create()
    return s.table("t_write_to")


def cached(s, d):
    df = emp(s).cache()
    df.count()
    return df


def python_udf(s, d):
    return emp(s).select(F.udf(lambda x: x + 1, "int")("id"))


def pandas_udf(s, d):
    return emp(s).select(F.pandas_udf(lambda x: x + 1, "int")("id"))


def python_udtf(s, d):
    class Twice:
        def eval(self, x):
            yield x,
            yield x,

    return F.udtf(Twice, returnType="x int")(F.lit(1))


def explained(s, d):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        emp(s).explain()
    return "Physical Plan" in out.getvalue()


def observe(s, d):
    from pyspark.sql import Observation

    o = Observation()
    emp(s).observe(o, F.count(F.lit(1)).alias("n")).collect()
    return o.get["n"]


def streaming(s, d):
    if not s.readStream.format("rate").load().isStreaming:
        raise NotImplementedError("`readStream` reads a batch")


def catalog_tables(s, d):
    return sorted(t.name for t in s.catalog.listTables() if t.name in ("emp", "nested"))


W = Window.partitionBy("dept").orderBy("id")

FEATURES = {
    "sql": {
        "Queries": {
            "`WHERE`, `ORDER BY`, `LIMIT`, `OFFSET`": ["SELECT id FROM emp WHERE id > 1 ORDER BY id DESC LIMIT 1 OFFSET 1"],
            "`GROUP BY`, `HAVING`": ["SELECT dept, sum(salary) FROM emp GROUP BY dept HAVING count(*) > 1"],
            "`GROUP BY ALL`": ["SELECT dept, count(*) FROM emp GROUP BY ALL"],
            "`GROUP BY` an output position": ["SELECT dept, count(*) FROM emp GROUP BY 1"],
            "`ROLLUP`": ["SELECT dept, count(*) FROM emp WHERE id < 4 GROUP BY ROLLUP (dept)"],
            "`CUBE`": ["SELECT dept, name, count(*) FROM emp WHERE id < 4 GROUP BY CUBE (dept, name)"],
            "`GROUPING SETS`": ["SELECT dept, count(*) FROM emp WHERE id < 4 GROUP BY GROUPING SETS ((dept), ())"],
            "Aggregate `FILTER (WHERE ...)`": ["SELECT count(*) FILTER (WHERE id > 2) FROM emp"],
            "`SELECT DISTINCT`": ["SELECT DISTINCT dept FROM emp"],
            "`SELECT * EXCEPT`": ["SELECT * EXCEPT (salary) FROM emp"],
            "`SELECT struct.*`": ["SELECT s.*, id FROM (SELECT id, named_struct('n', name, 'd', dept) AS s FROM emp)"],
            "Alias used later in the same `SELECT`": ["SELECT id + 1 AS a, a + 1 AS b FROM emp"],
            "Common table expressions": ["WITH a AS (SELECT id FROM emp) SELECT * FROM a"],
            "Recursive common table expressions": ["WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r"],
            "`VALUES` as a table": ["SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(x, y)"],
            "`VALUES` without parentheses": ["VALUES 1, 2, 3"],
            "`UNION`, `INTERSECT`, `EXCEPT`": ["(SELECT 1 UNION SELECT 2) EXCEPT (SELECT 1 INTERSECT SELECT 1)"],
            "`MINUS`": ["SELECT id FROM emp MINUS SELECT 1"],
            "`PIVOT`": ["SELECT * FROM (SELECT dept, id FROM emp) PIVOT (sum(id) FOR dept IN ('eng', 'ops'))"],
            "`UNPIVOT`": ["SELECT * FROM (SELECT 1 AS a, 2 AS b) UNPIVOT (v FOR k IN (a, b))"],
            "`PIVOT` and `UNPIVOT` of several columns": [
                "SELECT * FROM (SELECT dept, id, salary FROM emp) PIVOT (count(*) AS n, max(salary) FOR (dept, id) IN (('eng', 1), ('ops', 3) AS o))",
                "SELECT * FROM (SELECT 1 AS a, 2 AS b, 'x' AS c, 'y' AS d) UNPIVOT ((v, w) FOR k IN ((a, c), (b, d) AS z))",
            ],
            "`TABLESAMPLE`": ["SELECT count(*) FROM emp TABLESAMPLE (100 PERCENT)"],
            "`SORT BY`, `DISTRIBUTE BY`": ["SELECT id FROM emp DISTRIBUTE BY dept SORT BY id"],
            "Pipe syntax `|>`": ["FROM emp |> WHERE id > 2 |> SELECT id"],
            "Hints": ["SELECT /*+ BROADCAST(b) */ a.id FROM emp a JOIN emp b ON a.id = b.id"],
        },
        "Joins and subqueries": {
            "`INNER`, `LEFT`, `RIGHT`, `FULL` joins": ["SELECT a.id, b.id FROM emp a FULL JOIN (SELECT id + 2 AS id FROM emp) b ON a.id = b.id"],
            "`LEFT SEMI`, `LEFT ANTI`": ["SELECT id FROM emp a LEFT ANTI JOIN nested b ON a.id = b.id"],
            "`JOIN ... USING`, `NATURAL JOIN`": ["SELECT id, name FROM emp JOIN nested USING (id)"],
            "`CROSS JOIN`": ["SELECT a.id, b.id FROM emp a CROSS JOIN nested b"],
            "`LATERAL` subquery": ["SELECT e.id, x FROM emp e, LATERAL (SELECT e.id * 2 AS x)"],
            "Scalar subquery": ["SELECT id, (SELECT max(salary) FROM emp) FROM emp"],
            "Correlated scalar subquery": ["SELECT id FROM emp a WHERE salary = (SELECT max(salary) FROM emp b WHERE a.dept = b.dept)"],
            "`EXISTS`, `IN`": ["SELECT id FROM emp WHERE id IN (SELECT id FROM nested) AND EXISTS (SELECT 1 FROM nested)"],
            "`NOT IN` with a null": ["SELECT id FROM emp WHERE 'x' NOT IN (SELECT dept FROM emp)"],
        },
        "Window functions": {
            "`PARTITION BY`, `ORDER BY`": ["SELECT id, row_number() OVER (PARTITION BY dept ORDER BY id) FROM emp"],
            "`ROWS` frame": ["SELECT id, sum(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM emp"],
            "`RANGE` frame": ["SELECT id, sum(id) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM emp"],
            "`avg` over a sliding frame": ["SELECT id, avg(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM emp"],
            "Named `WINDOW`": ["SELECT id, sum(id) OVER w FROM emp WINDOW w AS (PARTITION BY dept)"],
            "`IGNORE NULLS`": ["SELECT id, lag(dept) IGNORE NULLS OVER (ORDER BY id) FROM emp"],
        },
        "Generators": {
            "Generator in `FROM`": ["SELECT * FROM explode(array(1, 2))"],
            "Generator in the `SELECT` list": ["SELECT id, explode(xs) FROM nested"],
            "`LATERAL VIEW`": ["SELECT id, x FROM nested LATERAL VIEW explode(xs) t AS x"],
            "`LATERAL` join with a generator": ["SELECT id, col FROM nested, LATERAL explode(xs)"],
        },
        "Expressions": {
            "Literal suffixes `1L`, `1Y`, `3.0D`, `1.5BD`": ["SELECT 1L, 2Y, 3S, 4.0D, 1.5BD"],
            "Binary literals `X'1F'`": ["SELECT X'1F'"],
            "Double-quoted strings": ['SELECT "abc"'],
            "Backslash escapes in strings": [r"SELECT 'a\tb'"],
            "Raw strings `r'\\d'`": [r"SELECT r'\d'"],
            "`INTERVAL` arithmetic": [
                "SELECT DATE '2024-01-31' + INTERVAL 1 MONTH",
                "SELECT DATE '2024-01-31' - INTERVAL 90 DAYS",
                "SELECT DATE '2024-01-31' + INTERVAL 12 HOURS",
                "SELECT TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '1' DAY",
            ],
            "`DIV`": ["SELECT 7 DIV 2"],
            "`!`, `<=>`": ["SELECT !true, NULL <=> NULL"],
            "Bitwise `&`, `|`, `^`, `~`": ["SELECT 5 & 3, 5 | 3, 5 ^ 3, ~5"],
            "`CASE`": ["SELECT CASE WHEN id > 2 THEN 'a' ELSE 'b' END FROM emp"],
            "`LIKE`, `ILIKE`, `RLIKE`": ["SELECT 'Ab' LIKE 'A%', 'Ab' ILIKE 'a%', 'Ab' RLIKE '^A'"],
            "`LIKE ANY`": ["SELECT 'Ab' LIKE ANY ('A%', 'z')"],
            "`::` casts": ["SELECT '1'::int"],
            "Casts as functions `int(x)`": ["SELECT int('1'), double(2), date('2024-01-31'), string(4)"],
            "Lambdas": ["SELECT transform(array(1, 2), x -> x + 1)"],
            "Array index and map key `a[0]`, `m['k']`": ["SELECT xs[0], m['a'] FROM nested WHERE id = 1"],
            "Struct field `s.a`": ["SELECT s.a FROM nested"],
            "`EXTRACT`": ["SELECT extract(YEAR FROM DATE '2024-01-31')"],
            "Named arguments `f(x => 1)`": ["SELECT mask('Ab1', lowerChar => 'q')"],
            "Parameters": lambda s, d: s.sql("SELECT :a + 1", {"a": 1}),
        },
        "Statements": {
            "`CREATE TEMPORARY VIEW`": temp_view_after("CREATE TEMPORARY VIEW v_temp AS SELECT 1 AS a", "SELECT * FROM v_temp"),
            "`CREATE TABLE ... USING`": temp_view_after("CREATE TABLE t_using (a INT) USING parquet", "SELECT * FROM t_using"),
            "`CREATE TABLE ... AS SELECT`": temp_view_after("CREATE TABLE t_ctas USING parquet AS SELECT 1 AS a", "SELECT * FROM t_ctas"),
            "`INSERT INTO`": temp_view_after("CREATE TABLE t_insert (a INT) USING parquet", "INSERT INTO t_insert VALUES (1)", "SELECT * FROM t_insert"),
            "`INSERT OVERWRITE`": temp_view_after("CREATE TABLE t_over (a INT) USING parquet", "INSERT INTO t_over VALUES (1)", "INSERT OVERWRITE t_over VALUES (2)", "SELECT * FROM t_over"),
            "`DROP TABLE`": temp_view_after("CREATE TABLE t_drop (a INT) USING parquet", "DROP TABLE t_drop", "SELECT 1"),
            "`CREATE DATABASE`, `USE`": temp_view_after("CREATE DATABASE db_one", "USE db_one", "SELECT current_database()"),
            "`SHOW TABLES`": ["SHOW TABLES LIKE 'emp'"],
            "`DESCRIBE TABLE`": ["DESCRIBE TABLE emp"],
            "`SET spark.sql.*`": temp_view_after("SET spark.sql.ansi.enabled = false", "SELECT CAST('x' AS INT)"),
            "`CACHE TABLE`": temp_view_after("CACHE TABLE emp", "SELECT id FROM emp"),
            "`CREATE FUNCTION` with a SQL body": temp_view_after("CREATE TEMPORARY FUNCTION plus_one(x INT) RETURNS INT RETURN x + 1", "SELECT plus_one(1)"),
            "Session variables": temp_view_after("DECLARE VARIABLE var_a INT DEFAULT 5", "SELECT var_a"),
            "Query a file by path": lambda s, d: (emp(s).write.parquet(f"{d}/t"), s.sql(f"SELECT id FROM parquet.`{d}/t`"))[1],
        },
    },
    "types": {
        "Data types": {
            "`BOOLEAN`": ["SELECT true"],
            "`TINYINT`, `SMALLINT`, `INT`, `BIGINT`": ["SELECT CAST(1 AS TINYINT), CAST(1 AS SMALLINT), 1, CAST(1 AS BIGINT)"],
            "`FLOAT`, `DOUBLE`": ["SELECT CAST(1.5 AS FLOAT), CAST(1.5 AS DOUBLE)"],
            "`DECIMAL`": ["SELECT CAST(1.5 AS DECIMAL(10, 2)), CAST(1 AS DECIMAL(38, 0))"],
            "`STRING`": ["SELECT 'a'"],
            "`CHAR`, `VARCHAR`": ["SELECT CAST('a' AS CHAR(3)), CAST('abc' AS VARCHAR(2))"],
            "`BINARY`": ["SELECT CAST('a' AS BINARY)"],
            "`DATE`": ["SELECT DATE '2024-01-31'"],
            "`TIMESTAMP`": ["SELECT TIMESTAMP '2024-01-31 01:02:03.123456'"],
            "`TIMESTAMP_NTZ`": ["SELECT TIMESTAMP_NTZ '2024-01-31 01:02:03.123456'"],
            "`TIME`": ["SELECT CAST(TIME '01:02:03' AS STRING)"],
            "`INTERVAL DAY TO SECOND`": ["SELECT INTERVAL '1 02:03:04' DAY TO SECOND"],
            "`INTERVAL YEAR TO MONTH`": ["SELECT CAST(INTERVAL '1-2' YEAR TO MONTH AS STRING)"],
            "`ARRAY`": ["SELECT array(1, 2)"],
            "`MAP`": ["SELECT map('a', 1)"],
            "`STRUCT`": ["SELECT named_struct('a', 1, 'b', 'x')"],
            "`VARIANT`": ["SELECT CAST(parse_json('{\"a\": 1}') AS STRING)"],
            "`NULL`": ["SELECT NULL"],
        },
        "Type coercion": {
            "String and number": ["SELECT '1' + 1, '2' > 1"],
            "String and date": ["SELECT DATE '2024-01-31' > '2024-01-01', datediff('2024-01-31', '2024-01-01')"],
            "Integers of different widths": ["SELECT CAST(1 AS TINYINT) + CAST(1 AS BIGINT)"],
            "Decimal arithmetic": ["SELECT 1.10 + 2.2, 1.10 * 2.2, 1.10 / 2.2"],
            "Integer division": ["SELECT 1 / 2"],
            "`UNION` of different types": ["SELECT 1 UNION ALL SELECT 2.5"],
            "`coalesce` of different types": ["SELECT coalesce(NULL, 1, 2.5)"],
            "`sum` of integers and decimals": ["SELECT sum(id), sum(CAST(id AS DECIMAL(5, 1))) FROM emp"],
        },
        "Casts": {
            "String to numbers": ["SELECT CAST(' 1 ' AS INT), CAST('1e3' AS DOUBLE)"],
            "String to date and timestamp": ["SELECT CAST('2024-1-5' AS DATE), CAST('2024-01-05 1:02:03' AS TIMESTAMP)"],
            "String to boolean": ["SELECT CAST('yes' AS BOOLEAN), CAST('0' AS BOOLEAN)"],
            "Double to string": ["SELECT CAST(CAST(1 AS DOUBLE) AS STRING), CAST(1.0E10D AS STRING)"],
            "Timestamp to string": ["SELECT CAST(TIMESTAMP '2024-01-31 01:02:03.100' AS STRING)"],
            "Array and struct to string": ["SELECT CAST(array(1, 2) AS STRING), CAST(named_struct('a', 1) AS STRING)"],
            "`try_cast`": ["SELECT try_cast('x' AS INT)"],
        },
        "ANSI mode": {
            "Integer overflow is an error": ["SELECT 2147483647 + 1"],
            "Division by zero is an error": ["SELECT 1 / 0"],
            "Invalid cast is an error": ["SELECT CAST('x' AS INT)"],
            "Array index out of bounds is an error": ["SELECT array(1)[5]"],
        },
        "Ordering and nulls": {
            "Nulls first when ascending": ["SELECT dept FROM emp ORDER BY dept, id"],
            "Nulls last when descending": ["SELECT dept FROM emp ORDER BY dept DESC, id"],
            "`NaN` equals `NaN`": ["SELECT CAST('NaN' AS DOUBLE) = CAST('NaN' AS DOUBLE)"],
        },
    },
    "spark-connect": {
        "DataFrame": {
            "`select`, `filter`, `withColumn`": lambda s, d: emp(s).filter("id > 1").withColumn("x", F.col("id") * 2).select("x"),
            "`select` with `from_csv` and `struct.*`": lambda s, d: emp(s).select(F.from_csv(F.to_csv(F.struct("id", "name")), "i INT, n STRING").alias("r")).select("r.*"),
            "`from_json` with a `StructType`": lambda s, d: emp(s).select(F.from_json(F.to_json(F.struct("id", "name")), T.StructType([T.StructField("id", T.IntegerType()), T.StructField("name", T.StringType())])).alias("r")).select("r.*"),
            "`groupBy`, `agg`": lambda s, d: emp(s).groupBy("dept").agg(F.sum("salary"), F.count("*")),
            "`rollup`, `cube`": lambda s, d: emp(s).where("id < 4").cube("dept").count(),
            "`groupBy().pivot`": lambda s, d: emp(s).groupBy("id").pivot("dept", ["eng", "ops"]).sum("salary"),
            "`groupBy().pivot` that finds the values": lambda s, d: emp(s).groupBy("id").pivot("dept").agg(F.count("id"), F.max("name").alias("m")),
            "`join`": lambda s, d: emp(s).join(nested(s), "id", "left").select("id", "xs"),
            "`lateralJoin`": lambda s, d: nested(s).lateralJoin(s.tvf.explode(F.col("xs").outer())).select("id", "col"),
            "`union`, `unionByName`": lambda s, d: emp(s).select("id").unionByName(nested(s).select("id")),
            "`intersect`, `subtract`": lambda s, d: emp(s).select("id").subtract(nested(s).select("id")),
            "`distinct`, `dropDuplicates`": lambda s, d: emp(s).select("dept").dropDuplicates(["dept"]),
            "`orderBy`, `limit`, `offset`": lambda s, d: emp(s).orderBy(F.desc("id")).offset(1).limit(1).select("id"),
            "`sample`": lambda s, d: emp(s).sample(1.0).select("id"),
            "`unpivot`": lambda s, d: emp(s).unpivot("id", ["name", "dept"], "k", "v"),
            "`fillna`, `dropna`, `replace`": lambda s, d: emp(s).fillna("?").replace("eng", "dev").dropna().select("dept"),
            "`withColumnRenamed`, `drop`": lambda s, d: emp(s).withColumnRenamed("id", "k").drop("salary"),
            "`describe`, `summary`": lambda s, d: emp(s).describe("id"),
            "`stat.corr`, `stat.cov`": lambda s, d: round(emp(s).fillna(0.0).stat.cov("id", "salary"), 6),
            "`stat.crosstab`, `stat.approxQuantile`": lambda s, d: emp(s).stat.approxQuantile("id", [0.5], 0.0),
            "`stat.freqItems`": lambda s, d: emp(s).stat.freqItems(["dept"], 0.9).count(),
            "`observe`": observe,
            "`repartition`, `coalesce`": lambda s, d: emp(s).repartition(2, "dept").coalesce(1).select("id"),
            "`cache`, `persist`": cached,
            "`toPandas`": lambda s, d: emp(s).select("id").toPandas()["id"].tolist(),
            "`toArrow`": lambda s, d: emp(s).select("id").toArrow().to_pylist(),
            "`explain`": explained,
            "`createDataFrame`": lambda s, d: s.createDataFrame([(1, "a")], "a int, b string"),
            "Two columns of the same name": lambda s, d: emp(s).select("id", "id"),
        },
        "Columns": {
            "Window functions": lambda s, d: emp(s).select("id", F.sum("id").over(W)),
            "Generators in `select`": lambda s, d: nested(s).select("id", F.explode("xs")),
            "`F.transform`, `F.filter`, `F.aggregate`": lambda s, d: nested(s).select(F.transform("xs", lambda x: x + 1)),
            "`F.when().otherwise()`": lambda s, d: emp(s).select(F.when(F.col("id") > 2, "a").otherwise("b")),
            "`cast`, `try_cast`": lambda s, d: emp(s).select(F.col("id").cast("string")),
            "`getItem`, `getField`, `withField`": lambda s, d: nested(s).select(F.col("s").withField("c", F.lit(1))),
            "`isin`, `between`, `like`": lambda s, d: emp(s).where(F.col("id").isin(1, 2)).select("id"),
            "Scalar, `exists` and `in` subqueries": lambda s, d: emp(s).where(F.col("id") == nested(s).select(F.max("id")).scalar()).select("id"),
        },
        "Reading and writing": {
            "Parquet": round_trip("parquet"),
            "CSV": round_trip("csv"),
            "JSON": round_trip("json"),
            "ORC": round_trip("orc"),
            "Text": lambda s, d: (emp(s).select("name").write.text(f"{d}/t"), s.read.text(f"{d}/t"))[1],
            "CSV with `inferSchema`": lambda s, d: (emp(s).select("id", "name").write.csv(f"{d}/t", header=True), s.read.csv(f"{d}/t", header=True, inferSchema=True))[1],
            "`mode('append')`": save_mode("append"),
            "`mode('overwrite')`": save_mode("overwrite"),
            "`mode('ignore')`": save_mode("ignore"),
            "`mode('error')` fails on existing data": save_mode("error"),
            "`partitionBy`": partitioned,
            "`saveAsTable`, `insertInto`": save_as_table,
            "`writeTo`": write_to,
        },
        "User-defined functions": {
            "Python UDFs": python_udf,
            "pandas UDFs": pandas_udf,
            "Python UDTFs": python_udtf,
            "`mapInPandas`": lambda s, d: emp(s).select("id").mapInPandas(lambda it: it, "id int"),
            "`groupBy().applyInPandas`": lambda s, d: emp(s).select("id").groupBy("id").applyInPandas(lambda p: p, "id int"),
        },
        "Session": {
            "`spark.conf`": lambda s, d: (s.conf.set("spark.sql.shuffle.partitions", "3"), s.conf.get("spark.sql.shuffle.partitions"))[1],
            "`spark.catalog`": catalog_tables,
            "Global temporary views": lambda s, d: (emp(s).createOrReplaceGlobalTempView("g_emp"), s.table("global_temp.g_emp").select("id"))[1],
            "`spark.range`": lambda s, d: s.range(1, 10, 3),
            "Structured Streaming": streaming,
        },
    },
}
