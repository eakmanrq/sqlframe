import math
from collections import Counter

import pytest
from sqlglot import exp

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize(
    "left, right, expected",
    [
        (None, [1], None),
        ([1], None, None),
        (None, None, None),
        ([1, None, 2], [None, 2], [1, None, 2]),
        ([None], [None], [None]),
        ([1], [], [1]),
        ([], [], []),
    ],
)
def test_array_union_nulls(session, left, right, expected):
    df = session.createDataFrame([(left, right)], "a array<int>, b array<int>")
    union = df.select(F.array_union("a", "b"))
    assert union.columns == ["array_union__a__"]
    result = union.first()[0]
    if expected is None:
        assert result is None
    else:
        assert Counter(result) == Counter(expected)


def test_array_union_sql_and_explain(session, capsys):
    df = session.createDataFrame([([1], [2])], "a array<int>, b array<int>")
    union = df.select(F.array_union("a", "b").alias("u"))

    sql = union.sql()
    assert "AS `u`" in sql
    assert union.sql(optimize=True) == sql
    union.explain()
    assert capsys.readouterr().out.strip()


def test_array_distinct_preserves_null_and_name(session):
    df = session.createDataFrame([([1, None, 1, None],)], "a array<int>")
    result = df.select(F.array_distinct("a"))

    assert result.columns == ["when__a__"]
    assert Counter(result.first()[0]) == Counter([1, None])


def test_array_distinct_generates_spark_functions(session):
    df = session.createDataFrame([([1, None],)], "a array<int>")
    result = df.select(F.array_distinct("a"))
    sql = result.sql(pretty=False)

    assert "LIST_" not in sql
    assert "\n" in result.sql()  # The DuckDB lambda rewrite must not touch Spark SQL.
    # Spark's ARRAY_DISTINCT keeps NULL, so appending to ARRAY_DISTINCT(items) would duplicate it.
    assert "ARRAY_APPEND(ARRAY_DISTINCT(ARRAY_COMPACT(items)), NULL)" in sql


def test_array_distinct_evaluates_input_once(session):
    calls = 0

    def tracked() -> list[int]:
        nonlocal calls
        calls += 1
        return [1, 2] if calls % 2 else [1]

    session._conn.create_function("tracked", tracked, return_type="INTEGER[]", side_effects=True)
    rows = session.range(3).select(F.array_distinct(F.expr("tracked()"))).collect()

    assert calls == 3
    assert all(None not in row[0] for row in rows)


def test_array_union_evaluates_each_input_once(session):
    calls = Counter()

    def tracked(value: int) -> list[int | None]:
        calls[value] += 1
        return [value, None]

    session._conn.create_function("tracked", tracked, return_type="INTEGER[]", side_effects=True)
    union = F.array_union(F.expr("tracked(1)"), F.expr("tracked(2)"))
    rows = session.range(3).select(union).collect()

    assert calls == {1: 3, 2: 3}
    assert all(Counter(row[0]) == Counter([1, 2, None]) for row in rows)


@pytest.mark.parametrize(
    "outer, distinct, union",
    [
        ("size", 1, 3),
        ("array_size", 1, 3),
        ("array_min", 7, 8),
        ("array_compact", [7], [8, 9, 10]),
    ],
)
def test_array_set_functions_keep_outer_names(session, outer, distinct, union):
    func = getattr(F, outer)
    df = session.range(2).select(
        "id",
        func(F.array_distinct(F.lit([7, 7]))),
        func(F.array_union(F.lit([8]), F.lit([9, 10]))),
    )
    assert df.columns == ["id", f"{outer}__0__", f"{outer}__8__"]

    def values(result):
        return [
            tuple(sorted(v) if isinstance(v, list) else v for v in row) for row in result.collect()
        ]

    expected = [(0, distinct, union), (1, distinct, union)]
    assert values(df.select("*")) == expected
    assert values(df.withColumn("marker", F.lit(1))) == [(*row, 1) for row in expected]
    df.select("*").write.saveAsTable("audit_result")
    assert values(session.table("audit_result").orderBy("id")) == expected


@pytest.mark.parametrize(
    "build, expected",
    [
        (lambda: F.array_distinct(F.lit([7, 7])), "when__0__"),
        (lambda: F.array_union(F.lit([8]), F.lit([9])), "array_union__8__"),
        (lambda: F.size(F.array_distinct("a")), "size__a__"),
        (lambda: F.size(F.array_union(F.lit([8]), F.col("b"))), "size__b__"),
        (lambda: F.size(F.array_distinct(F.array_union("b", "a"))), "size__b__"),
        (lambda: F.array_union(F.lit([8]), F.array_distinct(F.lit([7]))), "array_union__8__"),
        (lambda: F.coalesce(F.array_distinct("a"), F.col("b")), "coalesce__b__"),
        (lambda: F.coalesce(F.array_union("a", "a"), F.sort_array("b")), "coalesce__b__"),
        (lambda: F.array_union("a", "b").cast("array<string>"), "list_distinct"),
    ],
)
def test_array_set_functions_keep_automatic_names(session, build, expected):
    df = session.createDataFrame([([1], [2])], "a array<int>, b array<int>")
    assert df.select(build()).columns == [expected]


@pytest.mark.parametrize(
    "func", [lambda: F.array_distinct("a"), lambda: F.array_union("a", F.lit([1]))]
)
def test_array_set_functions_next_to_other_operations(session, func):
    df = session.createDataFrame([(1, "alice", [1, 1])], "id int, name string, a array<int>")

    # A subscript on an untyped expression would run type inference, which fails on these queries.
    total = F.aggregate("a", F.lit(0), lambda x, y: x + y)
    result = df.select(F.initcap("name"), total, func())
    assert [tuple(row) for row in result.collect()] == [("Alice", 2, [1])]

    sizes = df.withColumn("n", F.size(func()))
    assert sizes.groupBy("id").pivot("n", [1, 2]).agg(F.count("name")).collect() == [(1, 1, 0)]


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
