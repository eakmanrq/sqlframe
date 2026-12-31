import datetime
import math

import pytest
from sqlglot import exp

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


def test_unix_millis_truncates_to_millisecond_boundaries(session):
    df = session.createDataFrame(
        [
            (1, "2024-01-01 00:00:00.125+00:00"),
            (2, "1970-01-01 00:00:00.999999+00:00"),
            (3, "1969-12-31 23:59:59.999999+00:00"),
            (4, "1969-12-31 23:59:59.998999+00:00"),
            (5, None),
        ],
        ["id", "t"],
    )
    rows = df.orderBy("id").select(F.unix_millis(F.to_timestamp("t")).alias("ms")).collect()

    assert [row.ms for row in rows] == [1704067200125, 999, -1, -2, None]


def test_unix_millis_floors_nanosecond_timestamps(session):
    session._conn.execute(
        """
        CREATE TABLE nanos AS
        SELECT id, make_timestamp_ns(ns) AS t
        FROM (VALUES (1, 999999), (2, -1), (3, -1000000), (4, -1000001), (5, NULL)) AS v(id, ns)
        UNION ALL
        SELECT 6, TIMESTAMP_NS 'infinity'
        """
    )
    df = session.table("nanos").orderBy("id").select(F.unix_millis("t").alias("ms"))

    assert [row.ms for row in df.collect()] == [0, -1, -1, -2, None, None]


def test_unix_millis_supports_dates_outside_nanosecond_range(session):
    df = session.createDataFrame([(datetime.datetime(3000, 1, 1, 0, 0, 0, 1999),)], ["t"])

    result = df.select(F.unix_millis("t"))

    assert result.columns == ["unix_millis__t__"]
    assert result.collect()[0][0] == 32503680000001


def test_unix_millis_renders_optimized_sql(session):
    value = F.lit(datetime.datetime(1970, 1, 1, 0, 0, 1))
    sql = session.range(1).select(F.unix_millis(value)).sql(dialect="duckdb")

    assert session._conn.execute(sql).fetchall() == [(1000,)]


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
