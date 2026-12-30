import math

import duckdb
import pytest
from sqlglot import exp
from sqlglot.dialects.duckdb import DuckDB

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


@pytest.mark.parametrize(
    "index",
    [
        2**31 - 1,
        2**32 + 1,
        2**63 - 1,
        -(2**63),
    ],
)
def test_get_extreme_indices_return_null(session, index):
    df = session.createDataFrame([(["a", "b", "c"], index)], ["data", "idx"])

    result = df.select(
        F.get("data", index).alias("literal_index"),
        F.get("data", "idx").alias("column_index"),
    ).collect()

    assert [tuple(row) for row in result] == [(None, None)]


def test_get_null_and_empty_inputs_return_null(session):
    df = session.createDataFrame(
        [(["a"], None), (None, 0), ([], 0), ([None], 0)],
        "data ARRAY<STRING>, idx BIGINT",
    )

    result = df.select(F.get("data", "idx").alias("v")).collect()

    assert [tuple(row) for row in result] == [(None,)] * 4


@pytest.mark.parametrize(
    "index_type, index",
    [
        ("TINYINT", 2**7 - 1),
        ("SMALLINT", 2**15 - 1),
    ],
)
def test_get_max_index_of_narrow_integer_type_does_not_overflow(session, index_type, index):
    df = session.sql(f"SELECT sequence(0, {index}) AS data, CAST({index} AS {index_type}) AS idx")

    result = df.select(
        F.get("data", F.lit(index).cast(index_type)).alias("literal_index"),
        F.get("data", "idx").alias("column_index"),
    ).collect()

    assert [tuple(row) for row in result] == [(index, index)]


@pytest.mark.parametrize("optimize", [True, False])
@pytest.mark.parametrize("aliased", [True, False])
@pytest.mark.parametrize("array_operation", ["identity", "slice", "array_compact"])
def test_get_preserves_map_element_type(session, optimize, aliased, array_operation):
    if array_operation == "array_compact":
        df = session.sql("SELECT array(NULL, map(0, 10, 1, 20)) AS a")
        array_col = F.array_compact("a")
    else:
        df = session.sql("SELECT array(map(0, 10, 1, 20)) AS a")
        array_col = F.slice("a", 1, 1) if array_operation == "slice" else F.col("a")

    if aliased:
        result = (
            df.select(array_col.alias("filtered"))
            .select(F.get("filtered", 0).alias("m"))
            .select(F.col("m")[0].alias("v"))
        )
    else:
        result = df.select(F.get(array_col, 0)[0].alias("v"))

    # DuckDB 1.2 requires arrow lambdas; the default dialect emits the newer syntax.
    dialect = DuckDB(version=duckdb.__version__)
    assert session._conn.execute(result.sql(dialect=dialect, optimize=optimize)).fetchall() == [
        (10,)
    ]


@pytest.mark.parametrize("optimize", [True, False])
def test_get_preserves_nested_array_indexing(session, optimize):
    df = session.sql("SELECT array(array(10, 20)) AS a")
    result = df.select(F.get("a", 0)[0].alias("v"))

    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (10,)
    ]


@pytest.mark.parametrize("index, expected", [(1.8, "b"), (-0.8, "a")])
def test_get_truncates_fractional_index_column(session, index, expected):
    # Non-integer indices are best effort; this keeps Spark's truncation for simple fractions.
    df = session.sql(f"SELECT ['a', 'b', 'c'] AS data, CAST({index} AS DOUBLE) AS idx")

    assert [row.v for row in df.select(F.get("data", "idx").alias("v")).collect()] == [expected]


@pytest.mark.parametrize("optimize", [True, False])
def test_get_evaluates_index_expression_once(session, optimize):
    df = session.createDataFrame([(["a", "b", "c"], i) for i in range(20)], ["data", "id"])
    index = F.when(F.rand() < 0.5, -2).otherwise(0)
    projected = df.select(F.get("data", index).alias("v"))
    sql = projected.sql(dialect="duckdb", optimize=optimize)

    # Repeated references can evaluate rand() independently in the guard and lookup.
    assert sql.upper().count("RANDOM()") == 1
    rows = session._conn.execute(sql).fetchall()
    assert len(rows) == 20
    assert {row[0] for row in rows} <= {"a", None}
