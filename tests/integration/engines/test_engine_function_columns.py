"""
Functions used directly where a method takes a column.

SQLFrame gives every function an alias, and a user can set one too. Most of these places don't take an
alias in SQL, and Spark ignores it there. The tests also run on PySpark, which confirms the expected rows.
"""

from __future__ import annotations

import typing as t

import pytest
from pyspark.sql import SparkSession as PySparkSession

from sqlframe.base.dataframe import BaseDataFrame
from sqlframe.bigquery import BigQuerySession
from sqlframe.postgres import PostgresSession
from sqlframe.redshift import RedshiftSession
from sqlframe.spark import SparkSession

pytest_plugins = ["tests.integration.fixtures"]


@pytest.fixture(params=[None, "other", "id"])
def alias(request) -> t.Optional[str]:
    # `id` is also the name of a column in these tests
    return request.param


@pytest.fixture
def aliased(alias: t.Optional[str]) -> t.Callable:
    return lambda column: column.alias(alias) if alias else column


@pytest.fixture
def get_window() -> t.Callable:
    def _get_window(session) -> t.Any:
        if isinstance(session, PySparkSession):
            from pyspark.sql import Window

            return Window
        from sqlframe.base.window import Window

        return Window

    return _get_window


def get_rows(df) -> t.List[t.List[t.Any]]:
    """The rows of `collect()` and of both forms of the exported SQL, in the order that they arrive"""
    if not isinstance(df, BaseDataFrame):
        return [df.collect()]
    session = df.session
    queries = [
        df.sql(dialect=session.execution_dialect, optimize=optimize) for optimize in (True, False)
    ]
    if isinstance(session, SparkSession) and len(set(df.columns)) < len(df.columns):
        # `collect()` leaves out a column if two have the same name, so this only checks the SQL
        return [session.spark_session.sql(query).collect() for query in queries]
    return [df.collect(), *[session._collect(query) for query in queries]]


def get_results(df) -> t.List[t.List[t.Tuple]]:
    return [[tuple(row) for row in rows] for rows in get_rows(df)]


def assert_rows(df, expected: t.List[t.Tuple]) -> None:
    for rows in get_results(df):
        assert _sorted(rows) == expected


def _sorted(rows: t.List[t.Tuple]) -> t.List[t.Tuple]:
    return sorted(rows, key=lambda row: [(value is not None, value) for value in row])


def get_df(session):
    return session.createDataFrame(
        [(1, "abc", 5), (2, "xy", -7), (3, "abd", None), (4, "q", -2)],
        "id int, s string, n int",
    )


@pytest.mark.parametrize(
    "how, expected",
    [
        ("inner", [(1, 7), (2, 8), (3, 7)]),
        ("cross", [(1, 7), (2, 8), (3, 7)]),
        ("left", [(1, 7), (2, 8), (3, 7), (4, None)]),
        ("right", [(None, 9), (1, 7), (2, 8), (3, 7)]),
        ("full", [(None, 9), (1, 7), (2, 8), (3, 7), (4, None)]),
        ("left_semi", [(1,), (2,), (3,)]),
        ("left_anti", [(4,)]),
    ],
)
def test_join(get_engine_session_and_spark, get_func, aliased, how, expected):
    session = get_engine_session_and_spark()
    if isinstance(session, (PostgresSession, RedshiftSession)) and how == "full":
        pytest.skip("Engine only supports a full join on an equality")
    if isinstance(session, BigQuerySession) and how not in ("inner", "cross"):
        pytest.skip("Engine only supports this join on an equality")
    startswith = get_func("startswith", session)
    left = get_df(session)
    right = session.createDataFrame([("a", 7), ("x", 8), ("z", 9)], "prefix string, r int")

    df = left.join(right, aliased(startswith(left.s, right.prefix)), how)

    columns = ["id"] if how in ("left_semi", "left_anti") else ["id", "r"]
    assert_rows(df.select(*columns), expected)


def test_join_list(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    startswith = get_func("startswith", session)
    length = get_func("length", session)
    left = get_df(session)
    right = session.createDataFrame([("a", 7), ("x", 8), ("z", 9)], "prefix string, r int")
    condition = aliased(startswith(left.s, right.prefix))
    other_condition = aliased(length(left.s) == 2)

    def join(on):
        return left.join(right, on).select("id", "r")

    assert_rows(join([condition]), [(1, 7), (2, 8), (3, 7)])
    assert_rows(join([condition, other_condition]), [(2, 8)])
    assert_rows(join(condition & other_condition), [(2, 8)])


def test_window(get_engine_session_and_spark, get_func, get_window, aliased):
    session = get_engine_session_and_spark()
    abs, length, row_number, sum = (
        get_func(name, session) for name in ("abs", "length", "row_number", "sum")
    )
    Window = get_window(session)
    df = get_df(session)
    by_length = Window.partitionBy(aliased(length("s")))
    by_abs = Window.orderBy(aliased(abs("n")))

    result = df.select(
        "id",
        row_number().over(by_length.orderBy("id")).alias("partition"),
        row_number().over(by_abs).alias("order"),
        row_number().over(by_length.orderBy([aliased(abs("n")), "id"])).alias("both"),
        sum("id").over(by_abs.rowsBetween(-1, 0)).alias("rows"),
    )

    assert_rows(result, [(1, 1, 3, 2, 5), (2, 1, 4, 1, 3), (3, 2, 1, 1, 3), (4, 1, 2, 1, 7)])


def test_window_range(get_engine_session_and_spark, get_func, get_window, aliased):
    session = get_engine_session_and_spark()
    if isinstance(session, RedshiftSession):
        pytest.skip("Engine doesn't support range frames")
    abs, sum = (get_func(name, session) for name in ("abs", "sum"))
    window = get_window(session).orderBy(aliased(abs("n"))).rangeBetween(-2, 0)

    result = get_df(session).select("id", sum("id").over(window).alias("total"))

    assert_rows(result, [(1, 1), (2, 3), (3, 3), (4, 4)])


def test_grouping_id(get_engine_session_and_spark, get_func, alias, aliased):
    session = get_engine_session_and_spark()
    grouping_id, length, sum = (
        get_func(name, session) for name in ("grouping_id", "length", "sum")
    )

    result = (
        get_df(session)
        .cube(aliased(length("s")))
        .agg(grouping_id().alias("level"), sum("n").alias("total"))
    )

    assert_rows(result, [(None, 1, -4), (1, 0, -2), (2, 0, -7), (3, 0, 5)])
    if alias:
        assert result.columns == [alias, "level", "total"]


@pytest.mark.parametrize("sequence", [list, tuple])
def test_cube_sequence(get_engine_session_and_spark, get_func, sequence):
    session = get_engine_session_and_spark()
    grouping_id, length = (get_func(name, session) for name in ("grouping_id", "length"))
    df = get_df(session).where("id < 3")

    result = df.cube(sequence(["id", length("s")])).agg(grouping_id().alias("level"))

    assert_rows(
        result,
        [
            (None, None, 3),
            (None, 2, 2),
            (None, 3, 2),
            (1, None, 1),
            (1, 3, 0),
            (2, None, 1),
            (2, 2, 0),
        ],
    )


def test_pivot(get_engine_session_and_spark, get_func, alias, aliased):
    session = get_engine_session_and_spark()
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres doesn't support pivot")
    length, sum = (get_func(name, session) for name in ("length", "sum"))

    result = get_df(session).groupBy(aliased(length("s"))).pivot("s", ["abc", "xy"]).agg(sum("id"))

    assert_rows(result, [(1, None, None), (2, None, 2), (3, 1, None)])
    if alias:
        assert result.columns == [alias, "abc", "xy"]


@pytest.mark.parametrize("name", ["__group_0__", "__GROUP_0__"])
def test_pivot_internal_name(get_engine_session_and_spark, get_func, aliased, name):
    session = get_engine_session_and_spark()
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres doesn't support pivot")
    col, sum, upper = (get_func(name, session) for name in ("col", "sum", "upper"))
    # The pivot uses such a name for a key, which must not replace a real column
    df = session.createDataFrame(
        [("x", "a", 10, 1), ("x", "b", 20, 1), ("yy", "a", 30, 2)],
        f"k string, p string, n int, {name} int",
    )
    plain, computed = col("k").alias("k"), aliased(upper("k"))

    assert_rows(
        df.groupBy(plain, name).pivot("p", ["a", "b"]).agg(sum("n")),
        [("x", 1, 10, 20), ("yy", 2, 30, None)],
    )
    assert_rows(
        df.groupBy(computed, name).pivot("p", ["a", "b"]).agg(sum("n")),
        [("X", 1, 10, 20), ("YY", 2, 30, None)],
    )
    assert_rows(
        df.groupBy(plain).pivot(name, [1, 2]).agg(sum("n")), [("x", 30, None), ("yy", None, 30)]
    )
    assert_rows(
        df.groupBy(computed).pivot("p", ["a", "b"]).agg(sum(name)), [("X", 1, 1), ("YY", 2, None)]
    )


@pytest.mark.parametrize("name", ["k", "m", "p", "n", "a"])
def test_pivot_alias_of_another_column(get_engine_session_and_spark, get_func, name):
    session = get_engine_session_and_spark()
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres doesn't support pivot")
    sum, upper = (get_func(name, session) for name in ("sum", "upper"))
    df = session.createDataFrame(
        [("x", 1, "a", 10), ("x", 1, "b", 20), ("yy", 2, "a", 30)],
        "k string, m int, p string, n int",
    )

    result = df.groupBy(upper("k").alias(name), "m").pivot("p", ["a", "b"]).agg(sum("n"))

    assert_rows(result, [("X", 1, 10, 20), ("YY", 2, 30, None)])
    assert result.columns == [name, "m", "a", "b"]


def test_unpivot(get_engine_session_and_spark, get_func, alias, aliased):
    session = get_engine_session_and_spark()
    length = get_func("length", session)
    df = get_df(session).where("id < 3")

    result = df.unpivot(aliased(length("s")), ["n"], "name", "value")

    assert_rows(result, [(2, "n", -7), (3, "n", 5)])
    if alias:
        assert result.columns == [alias, "name", "value"]


@pytest.mark.parametrize("name", ["n", "v", "id", "name", "value"])
def test_unpivot_alias_of_another_column(get_engine_session_and_spark, get_func, name):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    df = session.createDataFrame([(1, 2, -5), (2, 1, 6)], "id int, n int, v int")
    computed, plain = abs("v").alias(name), col("v").alias(name)

    result = df.unpivot(computed, ["n", "v"], "name", "value")

    assert_rows(result, [(5, "n", 2), (5, "v", -5), (6, "n", 1), (6, "v", 6)])
    assert result.columns == [name, "name", "value"]
    assert_rows(df.unpivot(plain, ["n"], "name", "value"), [(-5, "n", 2), (6, "n", 1)])
    assert_rows(
        df.unpivot([plain, computed, "id"], ["n"], "name", "value"),
        [(-5, 5, 1, "n", 2), (6, 6, 2, "n", 1)],
    )
    if name not in ("name", "value"):
        assert_rows(
            df.unpivot(computed, ["n", "v"], "name", "value").where("value = 2"), [(5, "n", 2)]
        )


def test_unpivot_dataframe_columns(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(1, 2, -5), (2, 1, 6)], "id int, n int, v int")
    other = session.createDataFrame([(1, 8), (2, 9)], "id int, w int")
    df = source.select("id", "n", (col("v") + 1).alias("v"))
    joined = source.join(other, "id")

    assert_rows(
        source.unpivot(source.id, [source.n, "v"], "name", "value"),
        [(1, "n", 2), (1, "v", -5), (2, "n", 1), (2, "v", 6)],
    )
    assert_rows(
        source.unpivot(aliased(abs(source.v)), [source.n], "name", "value"),
        [(5, "n", 2), (6, "n", 1)],
    )
    assert_rows(
        df.unpivot(aliased(abs(df.v)), [df.v, "n"], "name", "value"),
        [(4, "n", 2), (4, "v", -4), (7, "n", 1), (7, "v", 7)],
    )
    assert_rows(
        joined.unpivot(aliased(abs("v")), ["n", "w"], "name", "value"),
        [(5, "n", 2), (5, "w", 8), (6, "n", 1), (6, "w", 9)],
    )


@pytest.mark.parametrize("sequence", [list, tuple])
def test_unpivot_nested_sequence(get_engine_session_and_spark, get_func, aliased, sequence):
    session = get_engine_session_and_spark()
    abs = get_func("abs", session)
    df = session.createDataFrame([(1, 2, -5), (2, 1, 6)], "id int, n int, v int")

    names = df.unpivot([sequence(["n", "id"])], [sequence(["n", "v"])], "name", "value")
    functions = df.unpivot([sequence([aliased(abs("v")), "id"])], ["n"], "name", "value")

    assert_rows(names, [(1, 2, "n", 1), (1, 2, "v", 6), (2, 1, "n", 2), (2, 1, "v", -5)])
    assert_rows(functions, [(5, 1, "n", 2), (6, 2, "n", 1)])


def test_drop(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    df = get_df(session)

    # Only a plain column names a column to drop
    assert df.drop(aliased(abs("n"))).columns == ["id", "s", "n"]
    assert df.drop(col("n"), aliased(abs("n"))).columns == ["id", "s"]
    assert len(df.select("id", aliased(abs("n"))).drop(aliased(abs("n"))).columns) == 2


def test_repartition(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    col = get_func("col", session)

    # Spark only accepts column names in the hint, so this doesn't use a function
    df = get_df(session).select("id").repartition(2, aliased(col("id")))

    assert_rows(df, [(1,), (2,), (3,), (4,)])


def test_column_methods(get_engine_session_and_spark, get_func, get_window):
    # These get an alias in the same way as a function
    session = get_engine_session_and_spark()
    col, lit, row_number, when = (
        get_func(name, session) for name in ("col", "lit", "row_number", "when")
    )
    Window = get_window(session)
    df = get_df(session)
    window = Window.partitionBy(col("s").substr(1, 1)).orderBy(col("id").cast("string"))
    is_third = when(col("id") == 3, lit(True)).otherwise(lit(False))
    right = session.createDataFrame([("a", 7), ("x", 8)], "prefix string, r int")

    windowed = df.select("id", row_number().over(window).alias("number"))
    joined = df.join(right, is_third).select("id", "r")

    assert_rows(windowed, [(1, 1), (2, 1), (3, 2), (4, 1)])
    assert_rows(joined, [(3, 7), (3, 8)])


@pytest.mark.parametrize("name", ["first", "last"])
def test_ignore_nulls(get_engine_session_and_spark, get_func, aliased, name):
    session = get_engine_session_and_spark()
    abs, func = get_func("abs", session), get_func(name, session)
    df = session.createDataFrame([(1, None), (1, -5), (2, -7), (2, None)], "id int, n int")

    result = df.groupBy("id").agg(func(aliased(abs("n")), ignorenulls=True).alias("value"))

    assert_rows(result, [(1, 5), (2, 7)])
