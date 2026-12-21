import math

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
