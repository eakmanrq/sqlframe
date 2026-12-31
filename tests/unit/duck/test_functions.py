import datetime
import math

import duckdb
import pytest
from sqlglot import exp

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


def test_array_contains_nulls(session):
    df = session.createDataFrame(
        [
            (1, [1, None], 2),
            (2, [None, 2], 2),
            (3, [], None),
            (4, None, 2),
            (5, [1], 2),
            (6, [1, 2], 2),
        ],
        ["id", "items", "needle"],
    )
    found = F.array_contains("items", F.col("needle"))
    result = df.orderBy("id").select(found)
    assert result.columns == ["array_contains__items__"]
    assert [row[0] for row in result.collect()] == [
        None,
        True,
        None,
        None,
        False,
        True,
    ]
    missing = df.filter(~F.array_contains("items", 2))
    assert sorted(row.id for row in missing.collect()) == [3, 5]


def test_array_contains_evaluates_needle_once(session):
    session._conn.execute("CREATE OR REPLACE SEQUENCE s START 1")
    df = session.createDataFrame([([1],)], ["items"])

    result = df.select(F.array_contains("items", F.expr("nextval('s')")))

    assert [row[0] for row in result.collect()] == [True]
    assert session._conn.execute("SELECT currval('s')").fetchall() == [(1,)]


def test_array_contains_evaluates_array_once(session):
    session._conn.execute("CREATE OR REPLACE SEQUENCE s START 1")
    items = F.array(F.expr("nextval('s')"))

    result = session.range(4).select(F.array_contains(items, 1))

    assert sorted(row[0] for row in result.collect()) == [False, False, False, True]
    assert session._conn.execute("SELECT currval('s')").fetchall() == [(4,)]


def test_array_contains_generates_sql(session):
    df = session.createDataFrame([([1, None], 2)], ["items", "needle"])
    result = df.select(F.array_contains("items", F.col("needle")))

    spark_sql = result.sql()
    assert "ARRAY_CONTAINS(" in spark_sql
    assert "->" not in spark_sql
    assert "LIST_EXTRACT" not in spark_sql
    duckdb_sql = result.sql(dialect=f"duckdb, version={duckdb.__version__}")
    assert session._conn.execute(duckdb_sql).fetchall() == [(None,)]


def test_array_contains_in_lambda_named_like_a_column(session):
    df = session.createDataFrame([([1, 2], 9)], ["items", "x"])

    result = df.select(F.transform("items", lambda x: F.array_contains("items", x)))

    assert [row[0] for row in result.collect()] == [[True, True]]


@pytest.mark.skipif(
    duckdb.__version__.startswith(("1.2.", "1.3.")), reason="DuckDB before 1.4 needs a cast"
)
def test_array_contains_coerces_string_literal(session):
    df = session.createDataFrame([([datetime.date(2020, 1, 1)],)], ["items"])

    result = df.select(F.array_contains("items", "2020-01-01"))

    assert [row[0] for row in result.collect()] == [True]


@pytest.mark.parametrize(
    "wrap, name, expected",
    [
        (lambda found: F.coalesce(found, F.lit(False)), "coalesce", (True, False)),
        (lambda found: F.when(found, "yes").otherwise("no"), "when", ("yes", "no")),
        (lambda found: F.sum(found.cast("int")), "sum", (2, 0)),
        (lambda found: F.array_contains(F.array(found), True), "array_contains", (True, False)),
        (lambda found: found, "array_contains", (True, False)),
    ],
    ids=["coalesce", "when", "sum", "nested", "direct"],
)
def test_array_contains_preserves_automatic_names(session, wrap, name, expected):
    df = session.createDataFrame([([1, 2], [3, 4])] * 2, ["a", "b"])

    result = df.select(wrap(F.array_contains("a", 1)), wrap(F.array_contains("b", 5)))
    projected = result.withColumn("marker", F.lit(1))

    assert (result.columns, [tuple(row) for row in projected.collect()]) == (
        [f"{name}__a__", f"{name}__b__"],
        [(*expected, 1)] * (1 if name == "sum" else 2),
    )


def test_array_contains_preserves_name_search_order(session):
    df = session.createDataFrame([([1], False)], ["items", "fallback"])

    result = df.select(
        F.coalesce(F.array_contains("items", 1), F.col("fallback")),
        F.coalesce(F.array_contains(F.array(F.lit(1)), 2), F.lit(False)),
    )

    assert result.columns == ["coalesce__fallback__", "coalesce__2__"]
    assert [tuple(row) for row in result.collect()] == [(True, False)]


@pytest.fixture
def tagged_table(session):
    session._conn.execute(
        "CREATE TABLE tagged AS SELECT *, FALSE AS b, 'keep' AS needle FROM "
        "(VALUES (1, ['keep', 'x']), (2, ['drop']), (3, ['keep', NULL]), (4, ['z', NULL])) "
        "AS t(id, tags)"
    )
    return session.table("tagged")


@pytest.mark.parametrize(
    "condition, expected",
    [
        (lambda t: ~F.coalesce(F.array_contains(t["tags"], "keep"), F.lit(False)), [1, 3]),
        (
            lambda t: F.when(F.array_contains(t["tags"], "keep"), False).otherwise(True) == True,
            [1, 3],
        ),
        (lambda t: F.array_contains(t["tags"], "drop") == True, [1, 3, 4]),
    ],
    ids=["coalesce", "when", "match"],
)
def test_array_contains_delete(tagged_table, condition, expected):
    tagged_table.delete(where=condition(tagged_table)).execute()

    assert sorted(row.id for row in tagged_table.collect()) == expected


def test_array_contains_update_set(tagged_table):
    t = tagged_table
    t.update(set_={"b": ~F.array_contains(t["tags"], t["needle"])}).execute()
    assert [row.b for row in t.orderBy("id").collect()] == [False, True, False, None]


def test_array_contains_update_where(tagged_table):
    t = tagged_table
    t.update(set_={"b": F.lit(True)}, where=F.array_contains(t["tags"], "keep")).execute()
    assert [row.b for row in t.orderBy("id").collect()] == [True, False, True, False]


def test_array_contains_with_initcap_and_aggregate(session):
    df = session.createDataFrame([("alice", [1, 2])], ["name", "items"])

    result = df.withColumn("name", F.initcap("name")).withColumn(
        "total", F.aggregate("items", F.lit(0), lambda x, y: x + y)
    )

    assert result.filter(F.array_contains("items", 2)).collect() == [("Alice", [1, 2], 3)]


def test_array_contains_boolean_pivot(tagged_table):
    df = tagged_table.select("needle", F.array_contains("tags", "keep").alias("hit"))

    result = df.groupBy("needle").pivot("hit", [True, False]).agg(F.count("hit"))

    assert result.collect() == [("keep", 2, 1)]


def test_array_contains_and_sql_expression_stay_distinct(session):
    df = session.createDataFrame([([1, None],)], ["items"])
    api = df.select(F.array_contains("items", 2).alias("hit"))
    sql = df.select(F.expr("array_contains(items, 2)").alias("hit"))

    assert api.union(sql).collect() == [(None,), (False,)]
