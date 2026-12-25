import math

import duckdb
import pytest
from sqlglot import exp

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.types import LongType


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


def test_monotonically_increasing_id(session):
    df = session.range(5).withColumn("mid", F.monotonically_increasing_id())

    rows = df.collect()
    assert sorted(row["id"] for row in rows) == list(range(5))
    assert sorted(row["mid"] for row in rows) == list(range(5))
    assert isinstance(
        next(field for field in df.schema.fields if field.name == "mid").dataType, LongType
    )
    # Referencing the projected ID must materialize it before filtering or aggregation.
    assert sorted(row["mid"] for row in df.filter(F.col("mid") > 2).collect()) == [3, 4]
    assert df.agg(F.max("mid").alias("max_mid")).collect() == [(4,)]


def test_monotonically_increasing_id_after_filter(session):
    df = (
        session.range(10)
        .filter(F.col("id") % 2 == 1)
        .withColumn("mid", F.monotonically_increasing_id())
    )

    rows = df.collect()
    assert sorted(row["id"] for row in rows) == [1, 3, 5, 7, 9]
    assert sorted(row["mid"] for row in rows) == list(range(5))


def test_monotonically_increasing_id_empty_input(session):
    df = session.createDataFrame([], "id bigint").withColumn("mid", F.monotonically_increasing_id())

    assert df.collect() == []
    assert isinstance(
        next(field for field in df.schema.fields if field.name == "mid").dataType, LongType
    )


def test_monotonically_increasing_id_not_allowed_inside_aggregate(session):
    with pytest.raises(duckdb.BinderException, match="aggregate.*window"):
        session.range(3).agg(F.max(F.monotonically_increasing_id())).collect()


def test_monotonically_increasing_id_after_group_by(session):
    df = (
        session.range(10)
        .groupBy((F.col("id") % 3).alias("g"))
        .agg(F.count("*").alias("c"))
        .withColumn("mid", F.monotonically_increasing_id())
    )

    # GROUP BY does not preserve row order in DuckDB, so only uniqueness is checked
    assert sorted(row["mid"] for row in df.collect()) == [0, 1, 2]


def test_monotonically_increasing_id_not_allowed_in_filter(session):
    df = session.range(3).filter(F.monotonically_increasing_id() > 0)

    # Documented limitation: add the column with withColumn first and filter on it afterwards
    with pytest.raises(
        duckdb.BinderException, match="WHERE clause cannot contain window functions"
    ):
        df.collect()


@pytest.mark.parametrize(
    "build, columns",
    [
        pytest.param(
            lambda df, arr, mid: df.select("id", F.explode(arr).alias("item"), mid.alias("mid")),
            ["id", "item", "mid"],
            id="select",
        ),
        pytest.param(
            lambda df, arr, mid: df.select(
                "id", F.explode(arr).alias("item"), (mid + F.lit(0)).alias("mid")
            ),
            ["id", "item", "mid"],
            id="nested_expression",
        ),
        pytest.param(
            lambda df, arr, mid: df.withColumn("item", F.explode(arr)).withColumn("mid", mid),
            ["id", "item", "mid"],
            id="with_column",
        ),
        pytest.param(
            lambda df, arr, mid: df.withColumns({"item": F.explode(arr), "mid": mid}),
            ["id", "item", "mid"],
            id="with_columns",
        ),
        pytest.param(
            lambda df, arr, mid: df.select(F.posexplode(arr).alias("Pos", "Val"), mid.alias("mid")),
            ["Pos", "Val", "mid"],
            id="posexplode",
        ),
    ],
)
def test_monotonically_increasing_id_unique_with_explode(session, build, columns):
    df = build(session.range(2), F.array(F.lit(1), F.lit(2)), F.monotonically_increasing_id())

    assert df.columns == columns
    rows = df.collect()
    if "Pos" in columns:
        assert sorted((row["Pos"], row["Val"]) for row in rows) == [(0, 1), (0, 1), (1, 2), (1, 2)]
    else:
        assert sorted((row["id"], row["item"]) for row in rows) == [(0, 1), (0, 2), (1, 1), (1, 2)]
    # Every expanded row receives a distinct, gapless ID; its assignment is not ordered.
    assert sorted(row["mid"] for row in rows) == list(range(4))


@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda s: s.range(3).agg(F.lit(1).alias("x")), [(1,)], id="no_aggregate_function"
        ),
        pytest.param(
            lambda s: s.range(2).agg(F.monotonically_increasing_id().alias("m")),
            [(0,)],
            id="monotonically_increasing_id",
        ),
        pytest.param(
            lambda s: s.createDataFrame([], "id bigint").agg(
                F.monotonically_increasing_id().alias("m")
            ),
            [(0,)],
            id="empty_input",
        ),
        pytest.param(
            lambda s: s.range(2).agg(
                F.monotonically_increasing_id().alias("m"), F.max("id").alias("mx")
            ),
            [(0, 1)],
            id="with_aggregate_function",
        ),
        pytest.param(
            lambda s: s.createDataFrame([], "id bigint").agg(
                F.monotonically_increasing_id().alias("m"), F.count("*").alias("n")
            ),
            [(0, 0)],
            id="count_empty_input",
        ),
    ],
)
def test_global_agg_returns_one_row(session, build, expected):
    # Spark returns exactly one row for a global aggregation, even without an aggregate function.
    assert [tuple(row) for row in build(session).collect()] == expected


def test_monotonically_increasing_id_in_grouped_agg(session):
    df = (
        session.range(4)
        .groupBy((F.col("id") % 2).alias("g"))
        .agg(F.monotonically_increasing_id().alias("m"))
    )

    rows = df.collect()
    assert sorted(row["g"] for row in rows) == [0, 1]
    assert sorted(row["m"] for row in rows) == [0, 1]
