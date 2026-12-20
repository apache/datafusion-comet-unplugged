// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The Spark SQL session in one process, without Ballista.

use std::any::Any;
use std::sync::Arc;

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_spark::{MapKeyDedupPolicy, SparkOptions};

fn context() -> SessionContext {
    SessionContext::new_with_state(spark_session_state(spark_session_config()).unwrap())
}

async fn query(ctx: &SessionContext, sql: &str) -> Result<String> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

/// [`query`], planned by [`plan_sql`].
async fn spark_query(ctx: &SessionContext, sql: impl AsRef<str>) -> Result<String> {
    let plan = plan_sql(&ctx.state(), sql.as_ref()).await?;
    let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

fn table(lines: &[&str]) -> String {
    lines.join("\n")
}

#[tokio::test]
async fn parses_spark_sql_and_divides_like_spark() {
    let ctx = context();
    assert_eq!(
        query(&ctx, "SELECT CAST(1 AS LONG) AS l, 1 / 2 AS d")
            .await
            .unwrap(),
        table(&[
            "+---+-----+",
            "| l | d   |",
            "+---+-----+",
            "| 1 | 0.5 |",
            "+---+-----+",
        ])
    );
}

#[tokio::test]
async fn spark_functions_replace_datafusion_functions() {
    let ctx = context();
    // DataFusion's concat skips NULL arguments; Spark's returns NULL.
    let sql = "SELECT concat(a, b) AS c FROM (VALUES ('x', CAST(NULL AS STRING))) t(a, b)";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+---+", "| c |", "+---+", "|   |", "+---+"])
    );
}

#[tokio::test]
async fn ascending_sorts_put_nulls_first() {
    let ctx = context();
    let sql = "SELECT a FROM (VALUES (1), (NULL), (2)) t(a) ORDER BY a";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+---+", "| a |", "+---+", "|   |", "| 1 |", "| 2 |", "+---+"])
    );
}

#[tokio::test]
async fn ansi_mode_is_on_and_can_be_turned_off() {
    let ctx = context();
    let sql = "SELECT abs(a) AS a FROM (VALUES (CAST(-2147483648 AS INT))) t(a)";
    let err = query(&ctx, sql).await.unwrap_err().to_string();
    assert!(err.contains("overflow"), "{err}");

    ctx.sql("SET datafusion.execution.enable_ansi_mode = false")
        .await
        .unwrap();
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&[
            "+-------------+",
            "| a           |",
            "+-------------+",
            "| -2147483648 |",
            "+-------------+",
        ])
    );
}

#[tokio::test]
async fn spark_options_can_be_set() {
    let ctx = context();
    ctx.sql("SET spark.map_key_dedup_policy = 'LAST_WIN'")
        .await
        .unwrap();
    let state = ctx.state();
    let options = state.config().options().extensions.get::<SparkOptions>();
    assert_eq!(
        options.unwrap().map_key_dedup_policy,
        MapKeyDedupPolicy::LastWin
    );
}

/// Ballista rebuilds the session state on the client, the scheduler and every executor, so a
/// rebuilt state must resolve every function name as the original does, or the scheduler and the
/// executors can disagree on which `avg` a plan uses.
#[test]
fn rebuilding_the_session_state_keeps_the_spark_functions() {
    // Building a state recreates the functions that depend on the config, so functions are
    // compared by name and implementation, not by pointer.
    fn same(name: &str, a: &dyn Any, b: &dyn Any, a_name: &str, b_name: &str) {
        assert_eq!(a.type_id(), b.type_id(), "{name}");
        assert_eq!(a_name, b_name, "{name}");
    }
    let state = spark_session_state(spark_session_config()).unwrap();
    for _ in 0..20 {
        let rebuilt = SessionStateBuilder::new_from_existing(state.clone()).build();
        for (name, f) in state.scalar_functions() {
            let g = &rebuilt.scalar_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
        for (name, f) in state.aggregate_functions() {
            let g = &rebuilt.aggregate_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
        for (name, f) in state.window_functions() {
            let g = &rebuilt.window_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
    }
}

#[tokio::test]
async fn mean_is_spark_avg() {
    let ctx = context();
    let state = ctx.state();
    assert!(Arc::ptr_eq(
        &state.aggregate_functions()["mean"],
        &state.aggregate_functions()["avg"]
    ));
    assert_eq!(
        query(&ctx, "SELECT mean(a) AS m FROM (VALUES (1), (2)) t(a)")
            .await
            .unwrap(),
        table(&["+-----+", "| m   |", "+-----+", "| 1.5 |", "+-----+"])
    );
}

#[tokio::test]
async fn generators_and_range_are_table_functions() {
    let ctx = context();
    assert_eq!(
        query(&ctx, "SELECT * FROM posexplode_outer(array(10, 20))")
            .await
            .unwrap(),
        table(&[
            "+-----+-----+",
            "| pos | col |",
            "+-----+-----+",
            "| 0   | 10  |",
            "| 1   | 20  |",
            "+-----+-----+",
        ])
    );
    assert_eq!(
        query(&ctx, "SELECT * FROM stack(2, 1, 'a', 2, 'b')")
            .await
            .unwrap(),
        table(&[
            "+------+------+",
            "| col0 | col1 |",
            "+------+------+",
            "| 1    | a    |",
            "| 2    | b    |",
            "+------+------+",
        ])
    );
    assert_eq!(
        query(&ctx, "SELECT * FROM range(5, 0, -2)").await.unwrap(),
        table(&["+----+", "| id |", "+----+", "| 5  |", "| 3  |", "| 1  |", "+----+"])
    );
}

#[tokio::test]
async fn spark_sql_gets_spark_literal_types_and_names() {
    let ctx = context();
    let plan = plan_sql(
        &ctx.state(),
        "SELECT 1, 1 + 2L, struct(1) AS s, map('k', 1) AS m",
    )
    .await
    .unwrap();
    let schema = plan.schema().as_arrow().clone();
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("{}: {}", f.name(), f.data_type()))
        .collect();
    assert_eq!(fields[0], "1: Int32");
    assert_eq!(fields[1], "(1 + 2): Int64");
    assert!(fields[2].contains("col1"), "{}", fields[2]);
    assert!(fields[3].starts_with("m: Map"), "{}", fields[3]);
}

#[tokio::test]
async fn seeded_random_functions_repeat() {
    let ctx = context();
    let sql = "SELECT rand(7) AS r, randn(7) AS n FROM range(0, 5)";
    let first = query(&ctx, sql).await.unwrap();
    assert_eq!(first, query(&ctx, sql).await.unwrap());
    let batches = ctx
        .sql("SELECT min(rand(3)) >= 0 AND max(rand(3)) < 1 AS ok FROM range(0, 1000)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        table(&["+------+", "| ok   |", "+------+", "| true |", "+------+"])
    );
}

#[tokio::test]
async fn assert_true_and_raise_error_raise_user_errors() {
    let ctx = context();
    assert_eq!(
        query(
            &ctx,
            "SELECT assert_true(id < 3, 'big') AS v FROM range(0, 3)"
        )
        .await
        .unwrap(),
        table(&["+---+", "| v |", "+---+", "|   |", "|   |", "|   |", "+---+"])
    );
    let failed = query(
        &ctx,
        "SELECT assert_true(id < 2, 'too big') FROM range(0, 3)",
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        failed.contains("[USER_RAISED_EXCEPTION] too big"),
        "{failed}"
    );
    let raised = query(&ctx, "SELECT raise_error('boom')")
        .await
        .unwrap_err()
        .to_string();
    assert!(raised.contains("[USER_RAISED_EXCEPTION] boom"), "{raised}");
}

#[tokio::test]
async fn volatile_filters_run_once_a_row() {
    let ctx = context();
    // Without `IsolateVolatileFilters`, DataFusion runs the filter once, on the row the unnest
    // reads, and keeps all of the rows or none (apache/datafusion#28433).
    let sql = "SELECT count(*) > 1000 AND count(*) < 9000 AS ok \
               FROM (SELECT unnest(range(0, 10000)) AS id) WHERE rand(1) < 0.5";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+------+", "| ok   |", "+------+", "| true |", "+------+"])
    );
}

#[tokio::test]
async fn spark_function_names_resolve_in_sql() {
    let ctx = context();
    let sql = "SELECT startswith('spark', 'sp') AS s, endswith('spark', 'rk') AS e, \
               listagg(v, '-') AS l, approx_count_distinct(v) AS n \
               FROM (VALUES ('a'), ('b')) t(v)";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&[
            "+------+------+-----+---+",
            "| s    | e    | l   | n |",
            "+------+------+-----+---+",
            "| true | true | a-b | 2 |",
            "+------+------+-----+---+",
        ])
    );
}

#[tokio::test]
async fn spark_functions_keep_names_datafusion_also_has() {
    let ctx = context();
    // Spark's `array_position` returns a BIGINT; DataFusion's, which it shadows, a UInt64.
    let plan = plan_sql(
        &ctx.state(),
        "SELECT array_position(array(1, 2, 3), 1) AS p",
    )
    .await
    .unwrap();
    assert_eq!(
        plan.schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );
}

#[tokio::test]
async fn integer_overflow_follows_ansi_mode() {
    let ctx = context();
    let cases = [
        ("2147483647 + 1", "integer overflow", "-2147483648"),
        ("a + 1", "integer overflow", "-2147483648"),
        ("-2 - a", "integer overflow", "2147483647"),
        ("a * 2", "integer overflow", "-2"),
        ("b + 1", "long overflow", "-9223372036854775808"),
        ("b * a", "long overflow", "9223372034707292161"),
        ("c + c", "byte overflow", "-2"),
    ];
    let sql = |e: &str| {
        format!(
            "SELECT {e} AS x FROM (SELECT CAST(2147483647 AS INT) AS a, 9223372036854775807 AS b, \
             CAST(127 AS TINYINT) AS c)"
        )
    };
    let run = |q: String| spark_query(&ctx, q);
    for (e, message, _) in cases {
        let err = run(sql(e)).await.unwrap_err().to_string();
        assert!(err.contains("[ARITHMETIC_OVERFLOW]"), "{e}: {err}");
        assert!(err.contains(message), "{e}: {err}");
    }
    // The type is the wider of the two, and a null is not an overflow.
    let ok = "SELECT a + CAST(1 AS BIGINT) AS x, c + 1 AS y, a * CAST(NULL AS INT) AS z \
              FROM (SELECT CAST(2147483647 AS INT) AS a, CAST(127 AS TINYINT) AS c)";
    assert!(run(ok.into())
        .await
        .unwrap()
        .contains("| 2147483648 | 128 |   |"));

    ctx.sql("SET datafusion.execution.enable_ansi_mode = false")
        .await
        .unwrap();
    for (e, _, wrapped) in cases {
        let out = run(sql(e)).await.unwrap();
        assert!(out.contains(&format!("| {wrapped} ")), "{e}: {out}");
    }
}

#[tokio::test]
async fn array_index_counts_from_zero() {
    let ctx = context();
    let from = "FROM (VALUES (array(10, 20), 1), (array(30), 0), (CAST(NULL AS ARRAY<INT>), 0), \
                (array(40), CAST(NULL AS INT))) AS t(xs, i)";
    assert_eq!(
        spark_query(&ctx, format!("SELECT xs[i] AS x {from}"))
            .await
            .unwrap(),
        table(&["+----+", "| x  |", "+----+", "| 20 |", "| 30 |", "|    |", "|    |", "+----+"])
    );
    for index in ["1", "-1"] {
        let err = spark_query(&ctx, format!("SELECT array(1)[{index}]"))
            .await
            .unwrap_err()
            .to_string();
        let expected = format!("[INVALID_ARRAY_INDEX] The index {index} is out of bounds");
        assert!(err.contains(&expected), "{err}");
    }
    let err = spark_query(&ctx, "SELECT array(1)[1.5]").await.unwrap_err();
    assert!(err.to_string().contains("DATATYPE_MISMATCH"), "{err}");

    ctx.sql("SET datafusion.execution.enable_ansi_mode = false")
        .await
        .unwrap();
    assert_eq!(
        spark_query(
            &ctx,
            "SELECT array(1)[1] AS a, array(1)[-1] AS b, array(1, 2)[0] AS c, map('k', 5)['k'] AS d"
        )
        .await
        .unwrap(),
        table(&[
            "+---+---+---+---+",
            "| a | b | c | d |",
            "+---+---+---+---+",
            "|   |   | 1 | 5 |",
            "+---+---+---+---+",
        ])
    );
}

#[tokio::test]
async fn number_suffixes_give_the_type() {
    let ctx = context();
    let sql = "SELECT 3.0D, (1.5d), abs(-2F), 1e2D, 7S, -128Y, 1.50BD, 0.001BD, 12e2BD, 5L";
    let plan = plan_sql(&ctx.state(), sql).await.unwrap();
    let types: Vec<String> = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(
        types,
        [
            "Float64",
            "Float64",
            "Float32",
            "Float64",
            "Int16",
            "Int8",
            "Decimal128(3, 2)",
            "Decimal128(3, 3)",
            "Decimal128(4, 0)",
            "Int64",
        ]
    );
    assert_eq!(
        spark_query(&ctx, sql).await.unwrap(),
        table(&[
            "+-----+-----+---------+-------+---+------+------+-------+------+---+",
            "| 3.0 | 1.5 | abs(-2) | 1e2   | 7 | -128 | 1.50 | 0.001 | 12e2 | 5 |",
            "+-----+-----+---------+-------+---+------+------+-------+------+---+",
            "| 3.0 | 1.5 | 2.0     | 100.0 | 7 | -128 | 1.50 | 0.001 | 1200 | 5 |",
            "+-----+-----+---------+-------+---+------+------+-------+------+---+",
        ])
    );
    // With a space it is an alias, as in Spark.
    assert!(spark_query(&ctx, "SELECT 3.0 D")
        .await
        .unwrap()
        .contains("| D   |"));
    assert!(spark_query(
        &ctx,
        "SELECT x FROM VALUES (1.5D), (2D) AS t(x) WHERE x > 1.6D"
    )
    .await
    .unwrap()
    .contains("| 2.0 |"));
}

#[tokio::test]
async fn recursive_ctes_run_until_a_step_is_empty() {
    let ctx = context();
    let sum = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) \
               SELECT count(*) AS c, sum(n) AS s FROM r";
    assert_eq!(
        spark_query(&ctx, sum).await.unwrap(),
        table(&[
            "+---+----+",
            "| c | s  |",
            "+---+----+",
            "| 4 | 10 |",
            "+---+----+"
        ])
    );
    // Not recursive, in a WITH RECURSIVE.
    let plain = "WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT 2), b AS (SELECT n FROM a) \
                 SELECT sum(n) AS s FROM b";
    assert!(spark_query(&ctx, plain).await.unwrap().contains("| 3 |"));
}

#[tokio::test]
async fn what_is_not_planned_as_in_spark_is_an_error() {
    let ctx = context();
    spark_query(&ctx, "CREATE TABLE t AS SELECT 1 AS a")
        .await
        .unwrap();
    for sql in [
        // DataFusion would return every row.
        "SELECT a FROM t TABLESAMPLE (1 PERCENT)",
        // DataFusion would plan these as semi and anti joins.
        "SELECT a FROM t EXCEPT ALL SELECT a FROM t",
    ] {
        let err = spark_query(&ctx, sql).await.unwrap_err().to_string();
        assert!(err.contains("not supported"), "{sql}: {err}");
    }
}

#[tokio::test]
async fn datafusion_statements_still_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.csv");
    std::fs::write(&path, "a\n1\n2\n").unwrap();
    let ctx = context();
    let create = format!(
        "CREATE EXTERNAL TABLE t (a INT) STORED AS CSV LOCATION '{}' \
         OPTIONS ('format.has_header' 'true')",
        path.display()
    );
    spark_query(&ctx, &create).await.unwrap();
    let sum = spark_query(&ctx, "SELECT sum(a) AS s FROM t")
        .await
        .unwrap();
    assert!(sum.contains("| 3 |"), "{sum}");
}

#[tokio::test]
async fn strings_and_decimals_are_read_as_spark_does() {
    let ctx = context();
    assert_eq!(
        spark_query(
            &ctx,
            "SELECT 'it''s' AS a, 'a' 'b' AS b, 'a\\tb' = 'a\tb' AS c, 1.5 + 1.5 AS d"
        )
        .await
        .unwrap(),
        table(&[
            "+------+----+------+-----+",
            "| a    | b  | c    | d   |",
            "+------+----+------+-----+",
            "| it's | ab | true | 3.0 |",
            "+------+----+------+-----+",
        ])
    );
}

/// Runs one-column queries, and compares the value of their first row.
async fn assert_values(ctx: &SessionContext, cases: &[(&str, &str)]) {
    for (expr, expected) in cases {
        let answer = spark_query(ctx, &format!("SELECT {expr}")).await;
        let value = match answer {
            Ok(t) => t
                .lines()
                .nth(3)
                .unwrap()
                .trim_matches(['|', ' '])
                .to_string(),
            Err(e) => e.to_string(),
        };
        if expected.starts_with('[') {
            assert!(value.contains(expected), "{expr}: {value}");
        } else {
            assert_eq!(&value, expected, "{expr}");
        }
    }
}

// The expected values are the answers of Spark 4.1.1.
#[tokio::test]
async fn every_nan_is_equal() {
    let ctx = context();
    assert_values(
        &ctx,
        &[
            ("-double('NaN') = double('NaN')", "true"),
            ("-float('NaN') > float('Infinity')", "true"),
            ("count(DISTINCT IF(a = 1, -x, x)) FROM VALUES (1, double('NaN')), (2, double('NaN')) t(a, x)", "1"),
            ("max(-x) FROM VALUES (1.0D), (double('NaN')) t(x)", "NaN"),
            ("-float('0.0')", "-0.0"),
            ("-a FROM VALUES (tinyint(5)) t(a)", "-5"),
        ],
    )
    .await;
    let min = "SELECT -x FROM VALUES (-2147483648) t(x)";
    let err = spark_query(&ctx, min).await.unwrap_err().to_string();
    assert!(err.contains("overflow"), "{err}");
}

#[tokio::test]
async fn element_at_takes_arrays_and_maps() {
    let ctx = context();
    assert_values(
        &ctx,
        &[
            ("element_at(array(1, 2, 3), 1)", "1"),
            ("element_at(array(1, 2, 3), -1)", "3"),
            ("element_at(array(1, NULL), 2)", ""),
            ("element_at(array(1, 2, 3), 0)", "[INVALID_INDEX_OF_ZERO]"),
            (
                "element_at(array(1, 2, 3), 4)",
                "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]",
            ),
            (
                "element_at(array(1, 2, 3), -4)",
                "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]",
            ),
            ("element_at(array(1, 2), '1')", "[DATATYPE_MISMATCH"),
            ("try_element_at(array(1, 2, 3), 4)", ""),
            (
                "try_element_at(array(1, 2, 3), 0)",
                "[INVALID_INDEX_OF_ZERO]",
            ),
            ("element_at(map('a', 1), 'a')", "1"),
            ("element_at(map('a', 1), 'b')", ""),
            ("element_at(map('a', 1), NULL)", ""),
            ("element_at(map(1, 'a'), 1L)", "a"),
            ("element_at(map(1, 'a'), 4294967297L)", ""),
            ("element_at(map(1, 'a'), '1')", "[DATATYPE_MISMATCH"),
        ],
    )
    .await;
    let many = "SELECT element_at(m, k) AS v FROM VALUES (map('a', 1, 'b', 2), 'b'), \
                (map('a', 3), 'b'), (NULL, 'a') t(m, k)";
    assert_eq!(
        spark_query(&ctx, many).await.unwrap(),
        table(&["+---+", "| v |", "+---+", "| 2 |", "|   |", "|   |", "+---+"])
    );
}

#[tokio::test]
async fn left_and_right_are_empty_for_negative_lengths() {
    let ctx = context();
    assert_values(
        &ctx,
        &[
            ("concat('<', left('hello', -1), '>')", "<>"),
            ("concat('<', right('hello', -1), '>')", "<>"),
            ("left('hello', 2)", "he"),
            ("right('hello', 2)", "lo"),
            ("right(s, n) FROM VALUES ('hello', 99) t(s, n)", "hello"),
            (
                "concat('<', left(s, n), '>') FROM VALUES ('hello', -3) t(s, n)",
                "<>",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn remainder_by_zero_follows_the_ansi_mode() {
    let ctx = context();
    for sql in [
        "SELECT 5 % 0",
        "SELECT 5 % 0.0D",
        "SELECT 5 % double('-0.0')",
    ] {
        assert!(spark_query(&ctx, sql).await.is_err(), "{sql}");
    }
    assert_values(
        &ctx,
        &[
            ("-5 % 3", "-2"),
            ("5.5 % 2", "1.5"),
            ("a % 0 FROM VALUES (CAST(NULL AS INT)) t(a)", ""),
            ("a % -1 FROM VALUES (-2147483648) t(a)", "0"),
        ],
    )
    .await;
    let off = "SET datafusion.execution.enable_ansi_mode = false";
    spark_query(&ctx, off).await.unwrap();
    assert_values(&ctx, &[("5 % 0", ""), ("5 % 0.0D", "")]).await;
}

#[tokio::test]
async fn rint_takes_decimals() {
    let ctx = context();
    let rows = spark_query(&ctx, "SELECT rint(2.5) AS a, rint(3.5D) AS b, rint(7) AS c")
        .await
        .unwrap();
    assert!(rows.contains("| 2.0 | 4.0 | 7.0 |"), "{rows}");
}

#[tokio::test]
async fn dates_and_times_are_formatted_in_the_session_time_zone() {
    let ctx = context();
    let zone = "SET datafusion.execution.time_zone = 'America/New_York'";
    spark_query(&ctx, zone).await.unwrap();
    assert_values(
        &ctx,
        &[
            (
                "date_format(DATE'2024-07-01', 'yyyy-MM-dd HH z')",
                "2024-07-01 00 EDT",
            ),
            (
                "date_format(TIMESTAMP'2024-07-01 10:00:00', 'HH XXX')",
                "10 -04:00",
            ),
            (
                "date_format(TIMESTAMP_NTZ'2024-07-01 10:00:00', 'HH XXX')",
                "10 -04:00",
            ),
            ("date_format('2024-07-01 10:11:12', 'HH:mm')", "10:11"),
            ("date_format(DATE'2024-07-01', NULL)", ""),
            (
                "date_format(d, p) FROM VALUES (DATE'2024-07-01', 'MMM') t(d, p)",
                "Jul",
            ),
            ("date_format(1, 'yyyy')", "[DATATYPE_MISMATCH"),
            ("from_unixtime(0)", "1969-12-31 19:00:00"),
            ("from_unixtime('12', 'ss')", "12"),
            ("from_unixtime(1.9)", "1969-12-31 19:00:01"),
            ("from_unixtime(NULL)", ""),
            ("to_char(DATE'2024-07-01', 'yyyy')", "2024"),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_struct_expands_to_its_fields() {
    let ctx = context();
    let sql = "SELECT r.*, t.r.b AS again FROM \
               (SELECT from_csv('1,x', 'a INT, b STRING') AS r, 2 AS n) t";
    assert_eq!(
        spark_query(&ctx, sql).await.unwrap(),
        table(&[
            "+---+---+-------+",
            "| a | b | again |",
            "+---+---+-------+",
            "| 1 | x | x     |",
            "+---+---+-------+",
        ])
    );
    for wrong in ["n.*", "nope.*"] {
        let sql = format!("SELECT {wrong} FROM (SELECT 2 AS n) t");
        let error = spark_query(&ctx, &sql).await.unwrap_err().to_string();
        assert!(error.contains("Cannot expand"), "{error}");
    }
}

#[tokio::test]
async fn to_json_follows_the_setting_for_null_fields() {
    let mut config = spark_session_config();
    let options = config.options_mut();
    options
        .set("comet_json.ignore_null_fields", "false")
        .unwrap();
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    let value = "named_struct('a', CAST(NULL AS INT))";
    let sql = format!(
        "SELECT to_json({value}) AS a, to_json({value}, map('ignoreNullFields', 'true')) AS b"
    );
    assert_eq!(
        spark_query(&ctx, sql).await.unwrap(),
        table(&[
            "+------------+----+",
            "| a          | b  |",
            "+------------+----+",
            "| {\"a\":null} | {} |",
            "+------------+----+",
        ])
    );
}

#[tokio::test]
async fn skips_what_spark_does_not_evaluate_without_ansi_mode() {
    let ctx = context();
    let off = "SET datafusion.execution.enable_ansi_mode = false";
    ctx.sql(off).await.unwrap().collect().await.unwrap();
    for (expression, answer) in [
        ("5 div 0", None),
        ("5 div 2", Some("2")),
        ("1.5 div 0.0", None),
        ("5 div NULL", None),
        ("v != 0 AND 5 div v > 1 FROM VALUES (0) t(v)", Some("false")),
        // These fail for some values in any mode.
        (
            "element_at(a, 0) FROM VALUES (CAST(NULL AS ARRAY<INT>)) t(a)",
            None,
        ),
        (
            "array_union(a, slice(array(1), i, 1)) \
             FROM VALUES (CAST(NULL AS ARRAY<INT>), 0) t(a, i)",
            None,
        ),
    ] {
        let (expression, from) = expression.split_once(" FROM ").unwrap_or((expression, ""));
        let from = match from {
            "" => String::new(),
            from => format!("FROM {from}"),
        };
        let sql = format!("SELECT CAST({expression} AS STRING) AS x {from}");
        let found = spark_query(&ctx, sql).await.unwrap();
        let line = found.lines().nth(3).unwrap();
        let found = line.trim_matches(|c| c == '|' || c == ' ');
        assert_eq!(found, answer.unwrap_or_default(), "{expression}");
    }
}
