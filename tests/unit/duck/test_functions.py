import math

import duckdb
import pytest
from sqlglot import exp, parse_one

from sqlframe.base.function_alternatives import SPARK_XXHASH64_UDF_NAME
from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


def test_dayofweek_uses_spark_numbering(session):
    df = session.createDataFrame([("2015-04-05",), ("2015-04-11",), (None,)], ["dt"])

    assert [row[0] for row in df.select(F.dayofweek("dt")).collect()] == [1, 7, None]


@pytest.mark.parametrize("method", ["partitionBy", "orderBy"])
@pytest.mark.parametrize("cols", [(), ([],), ((),)])
def test_max_over_whole_dataframe_window(session, method, cols):
    df = session.createDataFrame([(1, 10.0), (2, 20.0)], ["year", "mpg"])
    window = getattr(Window, method)(*cols)

    result = df.withColumn("max_mpg", F.max("mpg").over(window)).orderBy("year").collect()

    assert [tuple(row) for row in result] == [(1, 10.0, 20.0), (2, 20.0, 20.0)]


def test_nth_value_respects_ignore_nulls(session):
    df = session.createDataFrame([(1, None), (2, 7)], "id int, v int")
    w = Window.orderBy("id").rowsBetween(Window.unboundedPreceding, Window.currentRow)

    result = df.select(
        "id",
        F.nth_value("v", 1).over(w).alias("default_value"),
        F.nth_value("v", 1, ignoreNulls=False).over(w).alias("respect_nulls"),
        F.nth_value("v", 1, ignoreNulls=True).over(w).alias("ignore_nulls"),
    ).orderBy("id")

    assert [tuple(row) for row in result.collect()] == [(1, None, None, None), (2, None, None, 7)]


def test_skewness_over_window(session):
    """skewness().over() should wrap each aggregate in the CASE expression with OVER."""
    expr = F.skewness("cola").over(Window.partitionBy("colb"))
    sql = expr.column_expression.sql(dialect="duckdb")
    assert "OVER" in sql
    assert "SKEWNESS" in sql
    # The CASE expression with conversion formula should be preserved in the window version
    assert "CASE" in sql
    # Each aggregate should be individually wrapped with OVER
    assert "SKEWNESS(cola) OVER (PARTITION BY colb)" in sql
    assert "COUNT(cola) OVER (PARTITION BY colb)" in sql


def test_skewness_aggregate(session):
    """skewness() without .over() should still produce the CASE expression for aggregate use."""
    expr = F.skewness("cola")
    sql = expr.column_expression.sql(dialect="duckdb")
    assert "CASE" in sql
    assert "SKEWNESS" in sql


def test_skewness_window_matches_aggregate(session):
    """Window skewness should produce the same values as aggregate skewness (issue #610)."""
    data = [{"a": 1}, {"a": 2}, {"a": 3}, {"a": 2}, {"a": 1}]
    df = session.createDataFrame(data)

    agg_result = df.select(F.skewness("a")).collect()[0][0]
    window_result = (
        df.withColumn("res", F.skewness("a").over(Window.partitionBy(F.lit(1))))
        .select("res")
        .collect()[0][0]
    )
    assert math.isclose(agg_result, window_result)


def test_skewness_expression_generates_correct_dialect_names():
    """exp.Skewness should generate the correct function name per dialect."""
    skew = exp.Skewness(this=exp.Column(this=exp.to_identifier("a")))
    assert "SKEWNESS" in skew.sql(dialect="duckdb")
    assert "SKEW" in skew.sql(dialect="snowflake")
    assert "SKEWNESS" in skew.sql(dialect="spark")


def test_percentile_matches_spark_continuous_interpolation(session):
    data = {"a": [1, 3, 2], "b": [4, 4, 6], "z": [7.0, 8.0, 9.0]}
    rows = [
        {key: value[index] for key, value in data.items()}
        for index in range(len(data[next(iter(data.keys()))]))
    ]
    df = session.createDataFrame(rows)

    result = df.select(
        F.percentile("a", 0.1).alias("a"),
        F.percentile("b", 0.5).alias("b"),
        F.percentile("z", 0.3).alias("z"),
    ).collect()[0]

    assert isinstance(result.a, float)
    assert isinstance(result.b, float)
    assert isinstance(result.z, float)
    assert math.isclose(result.a, 1.2000000000000002)
    assert math.isclose(result.b, 4.0)
    assert math.isclose(result.z, 7.6)


def test_broadcast_is_noop(session):
    left = session.createDataFrame([(1, "a"), (2, "b")], ["id", "l"])
    right = session.createDataFrame([(1, "x")], ["id", "r"])

    df = left.join(F.broadcast(right), "id")

    # broadcast() adds a regular join hint; sqlglot's DuckDB generator drops it
    # (QUERY_HINTS = False), so DuckDB never receives it.
    assert "BROADCAST" not in df.sql(dialect="duckdb").upper()
    assert [tuple(row) for row in df.collect()] == [(1, "a", "x")]


@pytest.mark.parametrize("wildcard", ["*", "input.*"])
@pytest.mark.parametrize("method", ["select", "withColumn"])
def test_xxhash64_expands_wildcard(session, wildcard, method):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"]).alias("input")
    hash_column = F.xxhash64(wildcard)

    if method == "select":
        result = df.select(hash_column.alias("h"))
    else:
        result = df.withColumn("h", hash_column)

    assert result.collect()[0]["h"] == 3233247871021311208


def test_xxhash64_wildcard_preserves_argument_order(session):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])

    row = df.select(
        F.xxhash64("c2", "*", "c1").alias("wildcard"),
        F.xxhash64("c2", "c1", "c2", "c1").alias("explicit"),
    ).collect()[0]

    assert row["wildcard"] == row["explicit"]


def test_xxhash64_wildcard_uses_projected_schema(session):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"]).select("c2", "c1")

    row = df.select(
        F.xxhash64("*").alias("wildcard"), F.xxhash64("c2", "c1").alias("explicit")
    ).collect()[0]

    assert row["wildcard"] == row["explicit"]


def test_xxhash64_wildcard_column_is_reusable_across_schemas(session):
    hash_column = F.xxhash64("*").alias("h")
    df_two = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])
    df_three = session.createDataFrame([("ABC", "DEF", "GHI")], ["c1", "c2", "c3"])

    assert df_two.select(hash_column).collect()[0]["h"] == 3233247871021311208
    assert (
        df_three.select(hash_column).collect()[0]["h"]
        == df_three.select(F.xxhash64("c1", "c2", "c3").alias("h")).collect()[0]["h"]
    )


def test_xxhash64_wildcard_inside_enclosing_expressions(session):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])

    row = df.select(
        (F.xxhash64("*") + 1).alias("arithmetic"),
        (F.xxhash64("c1", "c2") + 1).alias("arithmetic_explicit"),
        F.xxhash64(F.xxhash64("*")).alias("nested"),
        F.xxhash64(F.xxhash64("c1", "c2")).alias("nested_explicit"),
    ).collect()[0]

    assert row["arithmetic"] == row["arithmetic_explicit"]
    assert row["nested"] == row["nested_explicit"]


@pytest.mark.parametrize("cols", [["cola"], ["cola", "colb"]])
def test_xxhash64_uses_spark_compatible_udf(session, cols):
    df = session.createDataFrame([("ABC", "DEF")], ["cola", "colb"])
    result = df.select(F.xxhash64(*cols))

    duckdb_sql = result.sql(dialect="duckdb", optimize=False, pretty=False)
    assert f"{SPARK_XXHASH64_UDF_NAME}(" in duckdb_sql
    assert "XXHASH64(" not in duckdb_sql.replace(SPARK_XXHASH64_UDF_NAME, "")
    assert result.columns == [f"xxhash64__{cols[0]}__"]


@pytest.mark.parametrize("cols", [["cola"], ["cola", "colb"]])
def test_xxhash64_output_sql_stays_dialect_neutral(session, cols):
    df = session.createDataFrame([("ABC", "DEF")], ["cola", "colb"])

    spark_sql = df.select(F.xxhash64(*cols)).sql(optimize=False, pretty=False)

    arguments = ", ".join(f"`{c}`" for c in cols)
    assert f"XXHASH64({arguments})" in spark_sql
    assert SPARK_XXHASH64_UDF_NAME not in spark_sql
    assert "TYPEOF" not in spark_sql


def test_xxhash64_wildcard_output_sql_stays_dialect_neutral(session):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])

    result = df.select(F.xxhash64("*"))
    spark_sql = result.sql(optimize=False, pretty=False)

    assert "XXHASH64(`c1`, `c2`)" in spark_sql
    assert SPARK_XXHASH64_UDF_NAME not in spark_sql
    result.sql(dialect="duckdb", optimize=False)
    assert result.sql(optimize=False, pretty=False) == spark_sql


def test_xxhash64_from_sql_expression(session):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])
    df.createOrReplaceTempView("xxhash64_input")

    expr_row = df.select(
        F.expr("xxhash64(c1)").alias("one"), F.expr("XXHash64(c1, c2)").alias("two")
    ).collect()[0]
    sql_row = session.sql(
        "SELECT xxhash64(c1) AS one, xxhash64(c1, c2) AS two FROM xxhash64_input"
    ).collect()[0]

    assert tuple(expr_row) == tuple(sql_row) == (4105715581806190027, 3233247871021311208)


@pytest.mark.parametrize("wildcard", ["*", "input.*"])
def test_xxhash64_sql_wildcard_is_rejected(session, wildcard):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"])
    df.createOrReplaceTempView("xxhash64_input")

    with pytest.raises(ValueError, match="wildcard argument"):
        session.sql(f"SELECT xxhash64({wildcard}) FROM xxhash64_input AS input").collect()


@pytest.mark.parametrize("wildcard", ["*", "input.*"])
def test_xxhash64_expr_wildcard_is_rejected(session, wildcard):
    df = session.createDataFrame([("ABC", "DEF")], ["c1", "c2"]).alias("input")

    with pytest.raises(ValueError, match="wildcard argument"):
        df.select(F.expr(f"xxhash64({wildcard})")).collect()


@pytest.mark.parametrize("as_string", [False, True])
def test_xxhash64_explicit_none_dialect_uses_duckdb(session, as_string):
    sql = "SELECT xxhash64('ABC') AS h"
    expression = sql if as_string else parse_one(sql, dialect="spark")

    generated_sql = session._to_sql(expression, dialect=None)

    assert session._conn.execute(generated_sql).fetchone() == (4105715581806190027,)


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize("method", ["select", "withColumn"])
def test_xxhash64_duplicate_projection_slots(session, optimize, method):
    df = session.createDataFrame([("ABC", "DEF")], ["a", "b"]).select(
        F.col("a").alias("x"), F.col("b").alias("x")
    )
    result = (
        df.select(F.xxhash64("*").alias("h"))
        if method == "select"
        else df.withColumn("h", F.xxhash64("*"))
    )

    expected = (
        [(3233247871021311208,)] if method == "select" else [("ABC", "DEF", 3233247871021311208)]
    )
    assert [tuple(row) for row in result.collect()] == expected
    assert (
        session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall()
        == expected
    )
    assert result.columns == (["h"] if method == "select" else ["x", "x", "h"])
    assert [tuple(row) for row in df.collect()] == [("ABC", "DEF")]


@pytest.mark.parametrize("optimize", [False, True])
def test_xxhash64_full_join_hashes_coalesced_key(session, optimize):
    left = session.createDataFrame([(1,), (3,)], ["id"])
    right = session.createDataFrame([(2,), (3,)], ["id"])
    df = left.join(right, "id", "full")
    # Spark: xxhash64(1L), xxhash64(2L), xxhash64(3L); the right-only key must not hash NULL.
    expected = {-7001672635703045582, -3341702809300393011, 3188756510806108107}

    with_hash = df.withColumn("h", F.xxhash64("*"))
    assert {row["h"] for row in with_hash.collect()} == expected
    sql = with_hash.sql(dialect="duckdb", optimize=optimize)
    assert {row[-1] for row in session._conn.execute(sql).fetchall()} == expected

    # Side-qualified columns keep their own values next to the wildcard hash.
    qualified = df.select(left.id, right.id, F.xxhash64("*").alias("h"))
    assert {tuple(row) for row in qualified.collect()} == {
        (1, None, -7001672635703045582),
        (None, 2, -3341702809300393011),
        (3, 3, 3188756510806108107),
    }


def test_xxhash64_expression_join_keeps_qualified_columns(session):
    left = session.createDataFrame([(1, "a")], ["id", "v"])
    right = session.createDataFrame([(1, "b")], ["id", "v"])
    df = left.join(right, left.id == right.id)

    # Spark hashes all four join slots: (1, 'a', 1, 'b').
    assert [tuple(row) for row in df.select(left.v, right.v, F.xxhash64("*")).collect()] == [
        ("a", "b", 7491435799198739297)
    ]


@pytest.mark.parametrize("method", ["select", "withColumn"])
def test_xxhash64_qualified_wildcard_reuse_does_not_mutate_column(session, method):
    hash_column = F.xxhash64("t.*").alias("h")
    original = hash_column.expression.copy()
    for data, names, expected in [
        ([("ABC",)], ["a"], 4105715581806190027),
        ([("ABC", "DEF")], ["b", "c"], 3233247871021311208),
    ]:
        df = session.createDataFrame(data, names).alias("t")
        result = df.select(hash_column) if method == "select" else df.withColumn("h", hash_column)
        assert result.collect()[0]["h"] == expected
        assert hash_column.expression == original


@pytest.mark.parametrize("optimize", [False, True])
def test_xxhash64_repeated_wildcard_uses_updated_projection(session, optimize):
    df = session.createDataFrame([("ABC", "DEF")], ["a", "b"]).select(
        F.col("a").alias("x"), F.col("b").alias("x")
    )
    result = df.withColumn("h", F.xxhash64("*")).select(F.xxhash64("*").alias("next_hash"))

    # Spark: xxhash64('ABC', 'DEF', 3233247871021311208L)
    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (-5512648656670390159,)
    ]


def test_optimized_xxhash64_preserves_inferred_double(session):
    df = session.createDataFrame([(3.25,)], ["x"]).select(F.xxhash64("x"))
    expected = -8073554725560254556  # Spark: xxhash64(3.25D); the DECIMAL hash differs

    assert df.collect()[0][0] == expected
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchone()[0] == expected
    # Portable Spark SQL (default output dialect) must keep the DOUBLE type as well.
    assert session.sql(df.sql()).collect()[0][0] == expected


@pytest.mark.parametrize(
    "call, expected",
    [
        ("custom.xxhash64(1)", 101),
        ("custom.xxhash64(xxhash64(CAST(1 AS INT)))", -6698625589789238899),
        ("xxhash64(1).x", None),
    ],
)
def test_lowering_skips_only_schema_qualified_calls(session, call, expected):
    session._conn.execute("CREATE SCHEMA custom")
    session._conn.execute("CREATE MACRO custom.xxhash64(x) AS x + 100")
    lowered = parse_one(session._to_sql(parse_one(f"SELECT {call}", dialect="spark")), "duckdb")

    qualified = [dot.expression.name.lower() for dot in lowered.find_all(exp.Dot)]
    lowered_calls = [
        function
        for function in lowered.find_all(exp.Anonymous)
        if function.name.upper() == SPARK_XXHASH64_UDF_NAME
    ]
    assert len(lowered_calls) == call.count("xxhash64") - call.count("custom.")
    if call.startswith("custom."):
        assert qualified == ["xxhash64"]
        assert session.sql(f"SELECT {call}").collect()[0][0] == expected
        assert (
            session.createDataFrame([(1,)], ["x"]).select(F.expr(call)).collect()[0][0] == expected
        )


@pytest.mark.parametrize("registered_name", ["xxhash64", "XxHaSh64"])
def test_registered_xxhash64_overrides_builtin_for_all_entry_points(session, registered_name):
    session.udf.register(registered_name, lambda value: 123, "BIGINT")

    df = session.createDataFrame([(1,)], ["x"])
    for expression in [F.xxhash64("x"), F.expr("xxhash64(x)"), F.expr("XXHASH64(x)")]:
        selected = df.select(expression)
        assert SPARK_XXHASH64_UDF_NAME not in selected.sql(dialect="duckdb")
        assert selected.collect()[0][0] == 123
    assert session.sql("SELECT xxhash64(1)").collect()[0][0] == 123
    assert session.sql("SELECT XXHASH64(1)").collect()[0][0] == 123
    assert session.sql("SELECT xxhash64(xxhash64(1))").collect()[0][0] == 123


def test_failed_registration_does_not_override_builtin(session):
    with pytest.raises((duckdb.InvalidInputException, duckdb.CatalogException)):
        session.udf.register("XXHASH64", lambda value: 123, "NOT_A_TYPE")

    assert session.sql("SELECT xxhash64(CAST(1 AS INT))").collect()[0][0] == -6698625589789238999
