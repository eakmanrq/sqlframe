"""
Functions used directly where a method takes a column.

SQLFrame gives every function an alias, and a user can set one too. Most of these places don't take an
alias in SQL, and Spark ignores it there. The tests also run on PySpark, which confirms the expected rows.
"""

from __future__ import annotations

import datetime
import itertools
import typing as t

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession as PySparkSession

from sqlframe.base.dataframe import BaseDataFrame
from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.session import _BaseSession
from sqlframe.bigquery import BigQuerySession
from sqlframe.duckdb import DuckDBSession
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


def assert_ordered_rows(df, expected: t.List[t.Tuple]) -> None:
    for rows in get_results(df):
        assert rows == expected


def assert_unoptimized_rows(df, expected: t.List[t.Tuple]) -> None:
    """Like `assert_ordered_rows`, but without the optimized SQL. SQLGlot can't optimize unknown columns."""
    assert [tuple(row) for row in df.collect()] == expected
    if isinstance(df, BaseDataFrame):
        sql = df.sql(dialect=df.session.execution_dialect, optimize=False)
        assert [tuple(row) for row in df.session._collect(sql)] == expected


def assert_table(df, types: t.Dict[str, str], expected: t.List[t.Tuple]) -> None:
    """The names and types of the columns, and every value of the rows in the order that they arrive"""
    fields = [(field.name, field.dataType.simpleString()) for field in df.schema.fields]
    assert fields == list(types.items())
    for rows in get_rows(df):
        assert [tuple(row) for row in rows] == expected
        assert all(list(row.asDict()) == list(types) for row in rows)


def assert_ordered_ids(df, expected: t.List[int]) -> None:
    results = get_results(df)
    for rows in results:
        assert [row[0] for row in rows] == expected
        # The optimizer has to keep the other columns, too
        assert rows == results[0]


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


def test_order_by(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    abs, length = (get_func(name, session) for name in ("abs", "length"))
    df = get_df(session)

    by_abs = aliased(abs("n"))

    assert_ordered_ids(df.orderBy(by_abs), [3, 4, 1, 2])
    assert_ordered_ids(df.orderBy(by_abs, ascending=False), [2, 1, 4, 3])
    assert_ordered_ids(df.orderBy(by_abs.desc()), [2, 1, 4, 3])
    assert_ordered_ids(
        df.orderBy(aliased(length("s")), by_abs, ascending=[False, True]), [3, 1, 2, 4]
    )


def test_order_by_timestamp_function(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    unix_timestamp = get_func("unix_timestamp", session)
    times = [datetime.datetime(2024, 5, 1), datetime.datetime(2023, 7, 9)]
    df = session.createDataFrame(list(enumerate(times)), "id int, time timestamp")

    # DuckDB fails if the function is written as Spark SQL and parsed again
    assert_ordered_ids(df.orderBy(aliased(unix_timestamp("time"))), [1, 0])


@pytest.mark.parametrize("sequence", [list, tuple])
def test_order_by_sequence(get_engine_session_and_spark, get_func, sequence):
    session = get_engine_session_and_spark()
    abs = get_func("abs", session)
    df = get_df(session)

    names = df.orderBy(sequence(["s", "id"]))
    functions = df.orderBy(sequence([abs("n"), "id"]), ascending=[False, True])

    assert_ordered_ids(names, [1, 3, 4, 2])
    assert_ordered_ids(functions, [2, 1, 4, 3])


def test_order_by_replaced_column(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    col, length = (get_func(name, session) for name in ("col", "length"))
    source = session.createDataFrame(
        [(1, "zz", "b"), (2, "c", "d"), (3, "y", "ee")], "id int, a string, b string"
    )
    df = source.select("id", col("b").alias("a"))
    old = aliased(length(source.a))

    assert_ordered_ids(df.orderBy(old, "id"), [2, 3, 1])
    assert_ordered_ids(df.orderBy(old, "id").limit(1), [2])
    for column in ("a", df.a):
        new = aliased(length(column))
        assert_ordered_ids(df.orderBy(new, "id"), [1, 2, 3])
        assert_ordered_ids(df.orderBy(new, "id").limit(1), [1])
        assert_ordered_ids(df.orderBy(new, "id", ascending=[False, True]), [3, 1, 2])
        assert_ordered_ids(df.orderBy(new.desc(), "id"), [3, 1, 2])
        assert_ordered_ids(df.orderBy(new, old), [2, 1, 3])
        assert_ordered_ids(df.orderBy(old, new.desc()), [3, 2, 1])


def test_order_by_replaced_dataframe_column(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    col, sum = (get_func(name, session) for name in ("col", "sum"))
    source = session.createDataFrame(
        [(1, "z", "b"), (2, "c", "d"), (3, "y", "c")], "id int, a string, b string"
    )
    df = source.select("id", col("b").alias("a"))
    grouped = source.groupBy("a").agg(sum("id").alias("id"))

    assert_ordered_rows(df.orderBy(df.a), [(1, "b"), (3, "c"), (2, "d")])
    assert_ordered_rows(df.orderBy(df.a.desc(), "id"), [(2, "d"), (3, "c"), (1, "b")])
    assert_ordered_rows(df.orderBy(df.a, ascending=False).limit(1), [(2, "d")])
    assert_ordered_rows(df.orderBy(source.a), [(2, "d"), (3, "c"), (1, "b")])
    assert_ordered_rows(grouped.orderBy(grouped.id), [("z", 1), ("c", 2), ("y", 3)])


@pytest.mark.parametrize("new_name", ["a", "A"])
def test_order_by_renamed_column(get_engine_session_and_spark, get_func, aliased, new_name):
    session = get_engine_session_and_spark()
    abs, col, length, max = (get_func(name, session) for name in ("abs", "col", "length", "max"))
    source = session.createDataFrame(
        [(1, "zz", "b"), (2, "c", "d"), (3, "y", "ee")], "id int, a string, b string"
    )
    renamed = source.drop("a").withColumnRenamed("b", new_name)
    grouped = source.groupBy("id").agg(max("b").alias("b")).withColumnRenamed("b", new_name)
    joined = source.select("id").join(renamed, "id").groupBy("id").agg(max(new_name).alias("a"))
    by_position = source.toDF("id", "other", new_name)
    negative = source.withColumn("id", col("id") * -1)

    for df in (renamed, grouped, joined):
        for column in (new_name, df[new_name]):
            assert_ordered_ids(df.orderBy(aliased(length(column)), "id"), [1, 2, 3])
            assert_ordered_ids(df.orderBy(length(column).desc(), "id"), [3, 1, 2])
    assert_ordered_ids(by_position.orderBy(aliased(length(new_name)), "id"), [1, 2, 3])
    # Two columns can have the same name, and Spark doesn't distinguish between `a` and `A`
    for names in ({"b": new_name}, {"a": new_name, "b": new_name}):
        assert_ordered_rows(
            negative.withColumnsRenamed(names).orderBy(aliased(abs("id"))),
            [(-1, "zz", "b"), (-2, "c", "d"), (-3, "y", "ee")],
        )


def test_order_by_keeps_the_values(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(2, 20), (1, 10)], "a int, b int")
    named = source.alias("named")
    types = {"A": "int", "z": "int"}

    # `a` is an input of `z` here, and not the new `A`. SQLGlot mixes them up before version 30.22.
    for df in (
        source.select(col("b").alias("A"), col("a").alias("z")),
        source.select(source.b.alias("A"), source.a.alias("z")),
        named.select(col("named.b").alias("A"), col("named.a").alias("z")),
        source.select(abs("b").alias("A"), abs("a").alias("z")),
    ):
        assert_rows(df, [(10, 1), (20, 2)])
        for column in ("A", df.A, col("A") + 1, df.A + 1, abs("A"), abs(df.A).alias("z")):
            assert_table(df.orderBy(column), types, [(10, 1), (20, 2)])
            assert_table(df.orderBy(column, ascending=False).limit(1), types, [(20, 2)])


def test_order_by_keeps_the_values_of_new_columns(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(1, 8, -2), (2, -4, 9), (3, 6, 5)], "id int, a int, b int")
    df = source.withColumns({"A": col("b"), "Z": col("a")})
    types = {"id": "int", "A": "int", "b": "int", "Z": "int"}
    rows = {1: (1, -2, -2, 8), 2: (2, 9, 9, -4), 3: (3, 5, 5, 6)}

    assert_rows(df, [rows[1], rows[2], rows[3]])
    for keys, expected in [
        ([abs("A") * 0, "id"], [1, 2, 3]),
        (["A"], [1, 3, 2]),
        ([df.A], [1, 3, 2]),
        ([df.A + 1], [1, 3, 2]),
        ([abs("A")], [1, 3, 2]),
        ([abs(df.A).alias("Z")], [1, 3, 2]),
        ([abs("Z").alias("A")], [2, 3, 1]),
        ([abs(source.a)], [2, 3, 1]),
        ([abs("A") * 0, abs("Z")], [2, 3, 1]),
    ]:
        assert_table(df.orderBy(*keys), types, [rows[id] for id in expected])
        assert_table(df.orderBy(*keys).limit(1), types, [rows[expected[0]]])


def test_order_by_keeps_the_rows(get_engine_session_and_spark, get_func, get_window):
    session = get_engine_session_and_spark()
    abs, col, max, row_number, sum = (
        get_func(name, session) for name in ("abs", "col", "max", "row_number", "sum")
    )
    source = session.createDataFrame(
        [(1, 1, 7), (1, 2, 9), (2, 2, 4), (2, 3, 3)], "id int, a int, b int"
    )
    number = row_number().over(get_window(session).partitionBy("a").orderBy("id"))

    # These all read the old `a`, so the sort must not turn that into the new `A`
    filtered = source.where(col("a") < 3).select(col("b").alias("A"), "id")
    numbered = source.select(col("b").alias("A"), number.alias("n"))
    grouped = source.groupBy("id").agg(max("b").alias("A"), sum("a").alias("total"))

    for column in ("A", col("A") + 1, abs("A")):
        assert_ordered_rows(filtered.orderBy(column), [(4, 2), (7, 1), (9, 1)])
        assert_ordered_rows(numbered.orderBy(column), [(3, 1), (4, 2), (7, 1), (9, 1)])
        assert_ordered_rows(grouped.orderBy(column), [(2, 4, 5), (1, 9, 3)])
        assert_ordered_rows(filtered.orderBy(column).limit(1), [(4, 2)])


def test_order_by_keeps_the_values_of_the_unsorted_query(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(1, 7, 20), (2, 8, -40), (3, 9, 60)], "id int, a int, b int")
    types = {"id": "int", "b": "int", "a": "int"}
    rows = {1: (20, 20, -20), 2: (-40, -40, 40), 3: (60, 60, -60)}

    # SQLGlot before version 30.22 takes both the `b` here and the `id` below for the output before them.
    # The second mistake hides the first one, so a sort that only prevents one of them changes the values.
    first = source.select(col("a").alias("b"), col("b").alias("id"), source.b.alias("old"))
    for earlier in (first, first.where("old < 100")):
        df = earlier.select(
            col("old").alias("id"), col("old").alias("b"), (col("id") * -1).alias("a")
        )
        assert_rows(df, sorted(rows.values()))
        for column, expected in (
            ("id", [2, 1, 3]),
            (df.id, [2, 1, 3]),
            (df.id + 1, [2, 1, 3]),
            (abs("id"), [1, 2, 3]),
            (abs("id").desc(), [3, 2, 1]),
            (abs(df.id).desc(), [3, 2, 1]),
        ):
            assert_table(df.orderBy(column), types, [rows[key] for key in expected])


def get_unknown_source(session, tmp_path, rows: t.List[t.Tuple[int, int]]):
    """A DataFrame with the columns `a` and `b`, but SQLFrame doesn't know its columns"""
    if isinstance(session, DuckDBSession):
        path = tmp_path / "source.csv"
        path.write_text("\n".join(["a,b", *[f"{a},{b}" for a, b in rows]]))
        return session.sql(f"SELECT * FROM read_csv('{path}')")
    if isinstance(session, (SparkSession, PySparkSession)):
        structs = ", ".join(f"struct({a} AS a, {b} AS b)" for a, b in rows)
        return session.sql(f"SELECT * FROM inline(array({structs}))")
    pytest.skip("This test doesn't have a query for the engine")


def test_order_by_keeps_a_reference_to_an_earlier_output(
    get_engine_session_and_spark, get_func, tmp_path
):
    session = get_engine_session_and_spark()
    # Not every engine supports such a reference
    unknown = get_unknown_source(session, tmp_path, [(2, 20), (1, 10)])
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    known = session.createDataFrame([(2, 20), (1, 10)], "a int, b int")

    for source in (known, unknown):
        for df, expected in (
            # The source only has the second of these names
            (source.select(col("b").alias("X"), (col("X") + 1).alias("y")), [(10, 11), (20, 21)]),
            (source.select(col("b").alias("A"), (col("a") + 1).alias("y")), [(10, 2), (20, 3)]),
        ):
            name = df.columns[0]
            for columns, can_optimize in (
                # SQLGlot can't optimize the reference to `X` in the last query, even without the sort
                ((name, col(name) + 1), name == "A"),
                # These sorts move the reference to a CTE
                ((df[name], abs(name), abs(df[name]), abs("y")), True),
            ):
                can_optimize = can_optimize and source is known
                assert_sorted = assert_ordered_rows if can_optimize else assert_unoptimized_rows
                for column in columns:
                    assert_sorted(df.orderBy(column), expected)


def get_replaced(session, col) -> t.Tuple[t.Any, t.Any]:
    """
    A DataFrame, and a projection of it with another `a`.

    The old `a` sorts the IDs as 2, 3, 1 and the new one as 3, 1, 2.
    """
    df = session.createDataFrame([(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int")
    source = df.alias("source")
    return source, source.select("id", col("b").alias("a"))


@pytest.mark.parametrize(
    "step",
    [
        lambda df, lit: df,
        lambda df, lit: df.where("id > 0"),
        lambda df, lit: df.select("id", "a"),
        lambda df, lit: df.withColumn("a", df.a + 0),
        lambda df, lit: df.withColumn("n", lit(1)).drop("n"),
        lambda df, lit: df.withColumnRenamed("a", "n").withColumnRenamed("n", "a"),
        lambda df, lit: df.distinct(),
        lambda df, lit: df.dropDuplicates(["id"]),
        lambda df, lit: df.fillna(0),
        lambda df, lit: df.limit(3),
        lambda df, lit: df.where("id > 0").select("id", "a").distinct().where("a > 0"),
    ],
    ids=[
        "none",
        "where",
        "select",
        "replace",
        "drop",
        "rename",
        "distinct",
        "dropDuplicates",
        "fillna",
        "limit",
        "chain",
    ],
)
def test_order_by_original_column(get_engine_session_and_spark, get_func, step):
    session = get_engine_session_and_spark()
    abs, col, lit = (get_func(name, session) for name in ("abs", "col", "lit"))
    source, replaced = get_replaced(session, col)
    df = step(replaced, lit)
    types = {"id": "int", "a": "int"}
    rows = {1: (1, 2), 2: (2, 3), 3: (3, 1)}

    for keys, expected in (
        ([abs(source.a)], [2, 3, 1]),
        ([abs("source.a").alias("id")], [2, 3, 1]),
        ([source.a], [2, 3, 1]),
        ([col("source.a").desc()], [1, 3, 2]),
        ([abs("a") * 0, source.a + 1], [2, 3, 1]),
        ([abs(source.a) * 0, "a"], [3, 1, 2]),
        ([source.a.alias("a")], [2, 3, 1]),
        ([[source.a]], [2, 3, 1]),
        ([[abs("source.a").desc()]], [1, 3, 2]),
        ([abs(df.id * 0), source.a], [2, 3, 1]),
        ([lit(1).alias("a").desc(), source.a], [2, 3, 1]),
        # The new `a`, which `b` has become
        ([abs(replaced.a)], [3, 1, 2]),
        ([abs(df.a).desc()], [2, 1, 3]),
        ([abs(source.b)], [3, 1, 2]),
        ([abs(source.id).desc()], [3, 2, 1]),
    ):
        assert_table(df.orderBy(*keys), types, [rows[id] for id in expected])
    assert_table(df.orderBy(abs(source.a)).limit(1), types, [rows[2]])


def test_order_by_original_array(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    col, lit, size = (get_func(name, session) for name in ("col", "lit", "size"))
    source = session.createDataFrame(
        [(1, [9, 8], [1]), (2, [9], [1, 2])], "id int, a array<int>, b array<int>"
    )
    replaced = source.select("id", col("b").alias("a"))
    types = {"id": "int", "a": "array<int>"}

    for df in (
        replaced,
        replaced.where("id > 0"),
        replaced.select("id", "a"),
        replaced.withColumn("n", lit(1)).drop("n"),
        replaced.distinct(),
    ):
        old, new = df.orderBy(aliased(size(source.a))), df.orderBy(aliased(size(replaced.a)))
        assert_table(old.limit(1), types, [(2, [1, 2])])
        assert_table(new.limit(1), types, [(1, [1])])


def test_order_by_original_column_of_duplicates(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    # Each row that `distinct` leaves has several rows with another old `a`, but in the same order
    source = session.createDataFrame(
        [(1, 8, 2), (1, 9, 2), (2, 1, 3), (2, 2, 3), (2, 1, 3), (3, 5, 1), (3, 5, 1)],
        "id int, a int, b int",
    )
    replaced = source.select("id", col("b").alias("a"))
    types = {"id": "int", "a": "int"}

    for df in (
        replaced.distinct(),
        replaced.dropDuplicates(),
        replaced.where("id > 0").distinct(),
        replaced.distinct().where("id > 0"),
        replaced.distinct().distinct(),
    ):
        for column in (source.a, abs(source.a), source.a + 1):
            assert_table(df.orderBy(column), types, [(2, 3), (3, 1), (1, 2)])
            assert_table(df.orderBy(column).limit(2), types, [(2, 3), (3, 1)])
        assert_table(df.orderBy(abs("a")), types, [(3, 1), (1, 2), (2, 3)])


@pytest.mark.parametrize("is_reversed", [False, True])
def test_order_by_original_columns_of_the_same_row(
    get_engine_session_and_spark, get_func, is_reversed
):
    session = get_engine_session_and_spark()
    coalesce, lit = (get_func(name, session) for name in ("coalesce", "lit"))
    data = [(1, None, 3), (1, 3, None), (2, 2, 2)]
    source = session.createDataFrame(data[::-1] if is_reversed else data, "id int, a int, b int")
    # Both rows of ID 1 have the same sums. Only `a` of one row and `b` of the other one add up to 6.
    total = source.a + source.b
    total_without_null = coalesce(source.a, lit(0)) + coalesce(source.b, lit(0))
    ids = source.select("id").distinct()
    replaced = source.select("id", total_without_null.alias("a"), lit(0).alias("b")).distinct()

    for df, types, expected in (
        (ids, {"id": "int"}, [(1,), (2,)]),
        (replaced, {"id": "int", "a": "int", "b": "int"}, [(1, 3, 0), (2, 4, 0)]),
    ):
        for later in (df, df.where("id > 0")):
            for key in (total, total_without_null):
                assert_table(later.orderBy(key), types, expected)
                assert_table(later.orderBy(key).limit(1), types, expected[:1])
                assert_ordered_rows(later.orderBy(key.desc()), expected[::-1])
    # The columns of the projection
    assert_ordered_rows(replaced.orderBy(replaced.a + replaced.b), [(1, 3, 0), (2, 4, 0)])
    assert_ordered_rows(replaced.orderBy((replaced.a + replaced.b).desc()).limit(1), [(2, 4, 0)])


def test_order_by_several_original_columns_of_the_same_row(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs = get_func("abs", session)
    # NULL comes first, so both rows of ID 1 come before ID 2. Their values without NULL, (3, 3), don't.
    data = [(1, None, 3), (1, 3, None), (2, 3, 2)]

    for rows in (data, data[::-1]):
        source = session.createDataFrame(rows, "id int, a int, b int")
        ids = source.select("id").distinct()
        for df in (
            ids.orderBy(source.a, source.b),
            ids.where("id > 0").orderBy(abs(source.a), abs(source.b)),
            # The second sort needs a column that the first one didn't
            ids.orderBy(source.a).where("id > 0").orderBy(source.a, source.b),
        ):
            assert_table(df, {"id": "int"}, [(1,), (2,)])
            assert_ordered_rows(df.limit(1), [(1,)])


@pytest.mark.parametrize("name", ["a", "z"])
def test_order_by_original_column_of_a_literal(get_engine_session_and_spark, get_func, name):
    session = get_engine_session_and_spark()
    abs, lit = (get_func(name, session) for name in ("abs", "lit"))
    # `a` has several values for an ID, but the literal that replaces it only has one
    source = session.createDataFrame([(1, 1), (1, 2), (2, 3)], "id int, a int")
    replaced = source.select("id", lit(0).alias(name))
    types = {"id": "int", name: "int"}

    for df in (
        replaced.distinct(),
        replaced.distinct().where("id > 0"),
        replaced.where("id > 0").distinct(),
    ):
        assert_rows(df, [(1, 0), (2, 0)])
        for key in (source.a, abs(source.a)):
            assert_table(df.orderBy(key, "id"), types, [(1, 0), (2, 0)])
            assert_table(df.orderBy(key).limit(2), types, [(1, 0), (2, 0)])
            assert_ordered_rows(df.orderBy(key.desc(), "id"), [(2, 0), (1, 0)])
        assert_table(df.where("id > 5").orderBy(source.a), types, [])

    literal = source.select(lit(0).alias(name)).distinct()
    for df in (literal, literal.where(f"{name} = 0")):
        assert_rows(df, [(0,)])
        assert_table(df.orderBy(source.a), {name: "int"}, [(0,)])
        assert_table(df.orderBy(abs(source.a).desc()).limit(2), {name: "int"}, [(0,)])
    empty = source.where("id > 5").select(lit(0).alias(name)).distinct()
    assert_table(empty.orderBy(source.a), {name: "int"}, [])


def test_order_by_original_column_of_limited_duplicates(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    col = get_func("col", session)
    source = session.createDataFrame(
        [(1, 9, 0), (2, 5, 1), (2, 6, 1), (3, 1, 2), (3, 2, 2), (3, 3, 2)],
        "id int, a int, b int",
    )
    ids = source.select("id").distinct()
    renamed = source.select(col("id").alias("n"), col("b").alias("id")).distinct()

    # The limit applies to the distinct rows, which it takes in the order of the first sort
    for df in (
        ids.orderBy(col("id").desc()).limit(2),
        ids.orderBy(ids.id.desc()).limit(2),
        ids.orderBy(source.id.desc()).limit(2),
        ids.orderBy(source.a).limit(2),
        ids.orderBy(col("id").desc()).limit(2).where("id > 0"),
    ):
        assert_table(df.orderBy(source.a.desc()), {"id": "int"}, [(2,), (3,)])
        assert_ordered_rows(df.orderBy(source.a), [(3,), (2,)])
    assert_ordered_rows(ids.limit(3).orderBy(source.a), [(3,), (2,), (1,)])
    assert_ordered_rows(
        renamed.orderBy(renamed.n.desc()).limit(2).orderBy(source.a.desc()), [(2, 1), (3, 2)]
    )
    # `withColumnRenamed` leaves the name as it's written here. The last one has another meaning before it.
    for name, df in (
        ("key", ids.withColumnRenamed("id", "Key")),
        ("b", source.select("id", "b").distinct().drop("b").withColumnRenamed("id", "B")),
        ("a", source.select(col("id").alias("a")).distinct().withColumnRenamed("a", "A")),
    ):
        for first in (col(name).desc(), -col(name), df[name].desc(), -df[name]):
            limited = df.orderBy(first).limit(2)
            assert_ordered_rows(limited.orderBy(source.a.desc()), [(2,), (3,)])
            assert_ordered_rows(limited.where(col(name) > 0).orderBy(source.a), [(3,), (2,)])


def test_order_by_original_column_of_duplicates_limited_by_a_field(
    get_engine_session_and_spark, get_func
):
    session = get_engine_session_and_spark()
    if isinstance(session, (PostgresSession, RedshiftSession)):
        pytest.skip("Engine doesn't name the fields of a struct")
    col, struct = (get_func(name, session) for name in ("col", "struct"))
    source = session.createDataFrame([(1, 9), (2, 5), (2, 6), (3, 1)], "id int, a int")
    source = source.select(struct("id").alias("s"), "a")
    df = source.select("s").distinct()

    for first in (col("s.id").desc(), -col("s.id"), df.s.id.desc(), -source.s.id):
        ordered = df.orderBy(first).limit(2).orderBy(source.a.desc())
        assert_ordered_rows(ordered.select(col("s.id")), [(2,), (3,)])


def test_order_by_original_column_next_to_internal_names(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs = get_func("abs", session)
    # SQLFrame uses these names for its own columns
    types = {"id": "int", "__hidden__": "int", "__row_number__": "int"}
    source = session.createDataFrame(
        [(1, 7, 5, 3, 0), (2, 8, 6, 1, 1), (2, 8, 6, 2, 2), (3, 7, 9, 0, 3)],
        "id int, __hidden__ int, __row_number__ int, a int, __hidden___2 int",
    )
    # This sorts by a column of the user that isn't in the result
    limited = source.select("id").orderBy("__hidden__", "id").limit(2)
    assert_ordered_rows(limited.orderBy(source.a), [(3,), (1,)])

    distinct = source.select(*types).distinct()
    expected = [(3, 7, 9), (2, 8, 6), (1, 7, 5)]

    for df in (distinct, distinct.where("id > 0")):
        ordered = df.orderBy(source.a)
        assert_table(ordered, types, expected)
        assert_table(ordered.select("*").limit(2), types, expected[:2])
        again = ordered.where("id > 0").orderBy(abs(source["__hidden___2"]).desc())
        assert_table(again, types, expected)
        assert_table(df.orderBy(abs("__row_number__")), types, expected[::-1])
    assert_rows(distinct.orderBy(source.a).union(distinct).distinct(), sorted(expected))
    assert_rows(
        distinct.orderBy(source.a).join(source.select("id", "a"), "id").where("a < 2"),
        [(2, 8, 6, 1), (3, 7, 9, 0)],
    )


def test_order_by_original_column_of_distinct_ranks(
    get_engine_session_and_spark, get_func, get_window
):
    session = get_engine_session_and_spark()
    rank = get_func("rank", session)
    window = get_window(session).orderBy("id")
    source = session.createDataFrame([(1, 5), (1, 5), (2, 9), (3, 1)], "id int, a int")
    ranked = source.select("id", rank().over(window).alias("n"))

    # A window function can't use the result of another one in the same query
    for df in (ranked.distinct(), ranked.distinct().where("id > 0")):
        assert_ordered_rows(df.orderBy(source.a), [(3, 4), (1, 1), (2, 3)])
        assert_ordered_rows(df.orderBy(source.a.desc()).limit(2), [(2, 3), (1, 1)])


def test_order_by_original_column_of_distinct_random_values(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    floor, rand, substring, uuid = (
        get_func(name, session) for name in ("floor", "rand", "substring", "uuid")
    )
    source = session.createDataFrame([(i, [1, 2, 3]) for i in range(500)], "a int, b array<int>")
    values = [
        (floor(rand() * 3), [0, 1, 2]),
        (substring(uuid().cast("string"), 1, 1), list("0123456789abcdef")),
    ]
    if isinstance(session, (SparkSession, PySparkSession)):
        shuffle, uniform = (get_func(name, session) for name in ("shuffle", "uniform"))
        values += [
            (uniform(0, 3), [0, 1, 2]),
            (shuffle("b"), [list(items) for items in itertools.permutations([1, 2, 3])]),
        ]

    for value, expected in values:
        # If the SQL computed a value again to find the duplicates, some would stay
        df = source.select(value.alias("value")).distinct().orderBy(source.a)
        for rows in get_results(df):
            assert sorted(row[0] for row in rows) == expected


def test_order_by_original_random_value(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, floor, rand = (get_func(name, session) for name in ("abs", "floor", "rand"))
    source = session.createDataFrame([(i,) for i in range(50)], "id int")
    values = [rand() * 5]
    if isinstance(session, (SparkSession, PySparkSession)):
        values.append(get_func("uniform", session)(0, 50) / 10)

    for value in values:
        random = source.select(value.alias("r"), "id")
        replaced = random.select(floor(random.r).alias("r"), "id")
        for df, column in (
            (random, abs("r")),
            (random.where("id >= 0"), abs("r")),
            (replaced.limit(50), random.r),
            (replaced.distinct(), random.r),
            (replaced.distinct().where("id >= 0"), random.r),
            (replaced.select("r").distinct(), random.r),
        ):
            # The rows only have this order if the sort reads the value that they were computed from
            for rows in get_results(df.orderBy(column)):
                assert [row[0] for row in rows] == sorted(row[0] for row in rows)
                assert len(set(rows)) == len(rows)


def test_order_by_original_map_of_distinct_rows(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if not isinstance(session, (SparkSession, PySparkSession)):
        pytest.skip("Other engines don't have maps, or can compare them")
    array, col, create_map, floor, lit, rand, shuffle, size, struct, uniform, uuid = (
        get_func(name, session)
        for name in (
            *("array", "col", "create_map", "floor", "lit", "rand", "shuffle", "size", "struct"),
            *("uniform", "uuid"),
        )
    )
    source = session.createDataFrame([(1, 3), (1, 3), (2, 1), (3, 2)], "id int, a int")
    source = source.select("id", "a", create_map(lit("x"), col("a")).alias("m"))
    replaced = struct(col("a").alias("x")).alias("m")
    types = {"id": "int", "m": "struct<x:int>"}
    expected = [(2, (1,)), (3, (2,)), (1, (3,))]

    for value in (None, uuid(), uniform(0, 3), shuffle(array("id", "a")), rand()):
        # The result doesn't have the random value, so it can't matter
        original = source.withColumn("unused", value) if value is not None else source
        df = original.select("id", replaced).distinct().where("id > 0")
        for key in (original.m["x"], df.m["x"]):
            assert_table(df.orderBy(key), types, expected)
            assert_table(df.orderBy(key).limit(1), types, expected[:1])
        assert_table(df.orderBy(size(original.m), df.m["x"]), types, expected)

    # This one is always 0
    visible = source.select("id", replaced, floor(rand()).alias("r")).distinct()
    assert_table(
        visible.orderBy(source.m["x"]), {**types, "r": "bigint"}, [(*row, 0) for row in expected]
    )


def test_order_by_column_of_distinct_rows_from_an_unknown_source(
    get_engine_session_and_spark, get_func, tmp_path
):
    session = get_engine_session_and_spark()
    source = get_unknown_source(session, tmp_path, [(2, 20), (1, 10), (2, 20), (3, 5)])
    abs, col = (get_func(name, session) for name in ("abs", "col"))

    for df in (
        source.distinct(),
        source.where("a > 0").distinct(),
        source.distinct().where("a > 0"),
    ):
        for column in ("b", source.b, df.b, col("b") + 1, abs("b"), abs(source.b), abs(df.b)):
            assert_unoptimized_rows(df.orderBy(column), [(3, 5), (1, 10), (2, 20)])
    ids = source.select("a").distinct()
    for df in (ids, ids.where("a > 0")):
        for column in (source.b, abs(source.b)):
            assert_unoptimized_rows(df.orderBy(column), [(3,), (1,), (2,)])


def test_order_by_original_column_of_earlier_steps(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, replaced = get_replaced(session, col)
    # Every step has another `a`
    second = replaced.where("id > 0").select("id", (10 - col("a")).alias("a"))
    third = second.where("id > 0").withColumn("a", col("id") * 1)
    df = third.where("a > 0")

    for column, expected in (
        (source.a, [2, 3, 1]),
        (replaced.a, [3, 1, 2]),
        (second.a, [2, 1, 3]),
        (third.a, [1, 2, 3]),
    ):
        assert_ordered_rows(df.orderBy(column), [(id, id) for id in expected])
        assert_ordered_rows(df.orderBy(abs(column)), [(id, id) for id in expected])


def test_order_by_original_column_after_a_rename(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, replaced = get_replaced(session, col)
    computed = source.select("id", (col("b") * 2).alias("a"))

    for df in (replaced, computed):
        renamed = df.withColumnRenamed("a", "z")
        for later in (renamed, renamed.where("id > 0")):
            for column, expected in (
                (source.a, [2, 3, 1]),
                (df.a, [3, 1, 2]),
                (renamed.z, [3, 1, 2]),
            ):
                assert later.orderBy(column).columns == ["id", "z"]
                assert_ordered_ids(later.orderBy(column), expected)
                assert_ordered_ids(later.orderBy(abs(column).desc()), expected[::-1])


@pytest.mark.parametrize("how", ["inner", "left", "right"])
def test_order_by_original_column_after_a_join(get_engine_session_and_spark, get_func, how):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    left = session.createDataFrame([(1, 9), (2, 1), (3, 5)], "id int, a int").alias("lhs")
    right = session.createDataFrame([(1, 2), (2, 3), (3, 1)], "id int, a int").alias("rhs")
    joined = left.join(right, left.id == right.id, how)

    for df in (
        joined.select(left.id, right.a),
        joined.select(col("rhs.id"), col("lhs.a")),
        joined.select(left.id, (left.a * 0 + 1).alias("a")),
    ):
        for later in (df, df.where("id > 0"), df.where("id > 0").select("id", "a"), df.distinct()):
            for column, expected in (
                (left.a, [2, 3, 1]),
                (abs(left.a), [2, 3, 1]),
                (abs("lhs.a"), [2, 3, 1]),
                (right.a, [3, 1, 2]),
                (abs(right.a).alias("id"), [3, 1, 2]),
                (col("rhs.a").desc(), [2, 1, 3]),
            ):
                assert_ordered_ids(later.orderBy(column), expected)


def test_order_by_original_column_after_a_self_join(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(1, 2, 9), (2, 3, 1), (3, 1, 5)], "id int, other int, a int")
    left, right = source.alias("lhs"), source.alias("rhs")
    joined = left.join(right, col("lhs.other") == col("rhs.id"))

    for df in (
        joined.select(col("lhs.id"), col("rhs.a")),
        joined.select(col("lhs.id"), col("lhs.a")),
    ):
        for later in (df, df.where("id > 0"), df.distinct()):
            for column, expected in (
                ("lhs.a", [2, 3, 1]),
                ("rhs.a", [1, 2, 3]),
                # Spark takes the left side for a column that both sides have
                (source.a, [2, 3, 1]),
            ):
                assert_ordered_ids(later.orderBy(column), expected)
                assert_ordered_ids(later.orderBy(abs(column).desc()), expected[::-1])

    selected = joined.select(col("lhs.id"), col("rhs.a"))
    replaced = selected.where("id > 0").select("id", (col("a") * -1).alias("a")).where("id > 0")
    for df in (selected.where("id > 0"), replaced):
        assert_ordered_ids(df.orderBy(selected.a), [1, 2, 3])
        assert_ordered_ids(df.orderBy(abs(selected.a).desc()), [3, 2, 1])


def test_order_by_original_key_of_a_full_join(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    left = session.createDataFrame([(1, 9), (2, 1), (4, 5)], "id int, x int")
    right = session.createDataFrame([(1, 2), (3, 3), (0, 1)], "id int, y int")
    # The key is in the left DataFrame, the right one or both
    joined = left.join(right, "id", "full")
    rows = [(None, 1), (9, 2), (1, None), (None, 3), (5, None)]

    for df in (
        joined.select("x", "y"),
        joined.select(col("x").alias("id"), "y"),
        joined.select(col("x").alias("id"), "y").where("y IS NULL OR y > 0"),
        joined.select("x", "y").distinct(),
    ):
        for column in (joined.id, abs(joined.id), joined.id + 1):
            assert_ordered_rows(df.orderBy(column), rows)
        assert_ordered_rows(df.orderBy(joined.id.desc()), rows[::-1])


def test_order_by_original_column_after_a_pivot(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres doesn't support pivot")
    abs, col, max = (get_func(name, session) for name in ("abs", "col", "max"))
    source = session.createDataFrame(
        [(1, "x", 9), (1, "y", 2), (2, "x", 1), (2, "y", 3), (3, "x", 5), (3, "y", 1)],
        "id int, k string, a int",
    )
    pivoted = source.groupBy("id").pivot("k", ["x", "y"]).agg(max("a"))
    df = pivoted.where("id > 0")
    rows = {1: (1, 9, 2), 2: (2, 1, 3), 3: (3, 5, 1)}

    for column, expected in (
        (pivoted.x, [2, 3, 1]),
        (abs(pivoted.y), [3, 1, 2]),
        (source.id.desc(), [3, 2, 1]),
        (abs(source.id).desc(), [3, 2, 1]),
    ):
        assert_ordered_rows(df.orderBy(column), [rows[id] for id in expected])

    replaced = pivoted.select("id", col("y").alias("x")).where("id > 0")
    assert_ordered_rows(replaced.orderBy(pivoted.x), [(2, 3), (3, 1), (1, 2)])
    assert_ordered_rows(replaced.orderBy(abs(pivoted.y)), [(3, 1), (1, 2), (2, 3)])
    replaced = pivoted.select((col("id") * -1).alias("id"), "x").where("x > 0")
    assert_ordered_rows(replaced.orderBy(abs(pivoted.id)), [(-1, 9), (-2, 1), (-3, 5)])


def test_order_by_original_column_after_an_unpivot(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, _ = get_replaced(session, col)
    unpivoted = source.unpivot("id", ["a", "b"], "k", "a")
    rows = [(2, "a", 1), (3, "b", 1), (1, "b", 2), (2, "b", 3), (3, "a", 5), (1, "a", 9)]
    replaced = unpivoted.select("id", "k", (col("a") * -1).alias("a"))

    for df, factor in ((unpivoted.where("id > 0"), 1), (replaced.where("id > 0"), -1)):
        expected = [(id, k, a * factor) for id, k, a in rows]
        assert_ordered_rows(df.orderBy(unpivoted.a, "id"), expected)
        assert_ordered_rows(df.orderBy(abs(unpivoted.a), "id"), expected)
        assert_ordered_ids(df.orderBy(source.id.desc(), "k"), [3, 3, 2, 2, 1, 1])
    # The new `a` has the values of both columns
    error = UnsupportedOperationError if isinstance(session, _BaseSession) else AnalysisException
    for df in (unpivoted, unpivoted.where("id > 0")):
        with pytest.raises(error):
            df.orderBy(source.a).collect()


def test_order_by_original_column_of_a_query(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, _ = get_replaced(session, col)
    source.createOrReplaceTempView("order_by_original_column")
    query = session.sql("SELECT id, b AS a FROM order_by_original_column")
    projection = session.table("order_by_original_column").select("id", col("b").alias("a"))

    for df in (query, query.where("id > 0"), projection.where("id > 0")):
        assert_ordered_rows(df.orderBy(source.a), [(2, 3), (3, 1), (1, 2)])
        assert_ordered_rows(df.orderBy(abs(source.a)), [(2, 3), (3, 1), (1, 2)])
        assert_ordered_rows(df.orderBy(abs(df.a)), [(3, 1), (1, 2), (2, 3)])


def test_order_by_original_struct_field(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if isinstance(session, PostgresSession):
        pytest.skip("Engine doesn't name the fields of a struct")
    abs, col, struct = (get_func(name, session) for name in ("abs", "col", "struct"))
    df, _ = get_replaced(session, col)
    source = df.select("id", struct(col("a").alias("x")).alias("s")).alias("source")
    replaced = source.select("id", struct(col("id").alias("x")).alias("s"))

    for later in (replaced, replaced.where("id > 0"), replaced.distinct()):
        for column in (source.s.x, source.s.x + 1, abs(source.s["x"])):
            assert_ordered_ids(later.orderBy(column), [2, 3, 1])
        assert_ordered_ids(later.orderBy(abs(replaced.s.x).desc()), [3, 2, 1])


def test_order_by_reused_column(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, _ = get_replaced(session, col)
    # Another method that gets the same column can add the name of a CTE to it, or remove it
    column = source.a
    selected = source.where(column > 0).select("id", column)
    replaced = selected.select("id", (col("a") * -1).alias("a")).where("id > 0")

    for _ in range(2):
        assert_ordered_rows(selected.orderBy(column), [(2, 1), (3, 5), (1, 9)])
        assert_ordered_rows(replaced.orderBy(column), [(2, -1), (3, -5), (1, -9)])
        assert_ordered_rows(replaced.orderBy(abs(column).desc()), [(1, -9), (3, -5), (2, -1)])


def test_order_by_original_column_stays_hidden(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, replaced = get_replaced(session, col)
    other = session.createDataFrame([(1, "x"), (2, "y"), (3, "z")], "id int, n string")
    ordered = replaced.where("id > 0").orderBy(abs(source.a))

    assert ordered.columns == ["id", "a"]
    assert_ordered_rows(ordered.select("*"), [(2, 3), (3, 1), (1, 2)])
    assert_ordered_rows(ordered.alias("x").select("x.*").limit(2), [(2, 3), (3, 1)])
    assert_rows(ordered.join(other, "id"), [(1, 2, "x"), (2, 3, "y"), (3, 1, "z")])
    assert_rows(ordered.union(replaced).distinct(), [(1, 2), (2, 3), (3, 1)])
    # This DataFrame must not have changed
    assert_ordered_rows(replaced.orderBy(abs("a")), [(3, 1), (1, 2), (2, 3)])


def test_order_by_rejects_a_column_that_is_gone(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col, max = (get_func(name, session) for name in ("abs", "col", "max"))
    source, replaced = get_replaced(session, col)
    error = UnsupportedOperationError if isinstance(session, _BaseSession) else AnalysisException
    # This doesn't come from `replaced`
    other = source.select("id", (col("b") * -1).alias("a"))

    for df in (replaced, replaced.where("id > 0")):
        for column in (other.a, abs(other.a), [other.a]):
            with pytest.raises(error):
                df.orderBy(column)
    for df in (
        replaced.groupBy("id").agg(max("a").alias("a")).where("id > 0"),
        replaced.union(replaced),
        replaced.union(replaced).where("id > 0"),
    ):
        for column in (source.a, abs(source.a), abs("source.a").desc(), ["source.a"]):
            with pytest.raises(error):
                df.orderBy(column)
        assert_ordered_ids(df.orderBy(abs("a"), "id").limit(1), [3])
        assert_ordered_ids(df.orderBy(abs(df.a).desc(), "id").limit(1), [2])


def test_order_by_replaced_array(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    col, size = (get_func(name, session) for name in ("col", "size"))
    source = session.createDataFrame(
        [(1, [9, 8], [1]), (2, [9], [1, 2])], "id int, a array<int>, b array<int>"
    )
    df = source.select("id", col("b").alias("a"))

    assert_ordered_rows(df.orderBy(aliased(size(df.a))).limit(1), [(1, [1])])
    assert_ordered_rows(df.orderBy(aliased(size(source.a))).limit(1), [(2, [1, 2])])
    assert_ordered_rows(df.distinct().orderBy(aliased(size("a"))).limit(1), [(1, [1])])


def test_order_by_replaced_array_elements(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    array_max, col = (get_func(name, session) for name in ("array_max", "col"))
    source = session.createDataFrame(
        [(1, [5], [2]), (2, [3], [4, 1])], "id int, a array<int>, x array<int>"
    )
    new_a = source.select("id", col("x").alias("a"))
    new_x = source.select("id", col("a").alias("x"))

    for df, column, expected in (
        (new_a, array_max("a"), [1, 2]),
        (new_a, array_max(new_a.a), [1, 2]),
        (new_a, array_max(source.a), [2, 1]),
        (new_x, array_max("x"), [2, 1]),
    ):
        for ordered, ids in (
            (df.orderBy(aliased(column)), expected),
            (df.orderBy(column.desc()), expected[::-1]),
        ):
            if isinstance(session, PostgresSession):
                # This function is a query over the elements `x` here, and SQLGlot can't optimize that
                assert [row[0] for row in ordered.collect()] == ids
            else:
                assert_ordered_ids(ordered, ids)


def test_order_by_after_distinct(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    col, length = (get_func(name, session) for name in ("col", "length"))
    source = session.createDataFrame([(1, "zz", "b"), (2, "c", "dd")], "id int, a string, b string")
    df = source.select("id", col("b").alias("a")).distinct()

    for column in ("a", df.a):
        by_length = aliased(length(column))
        assert_ordered_rows(df.orderBy(by_length), [(1, "b"), (2, "dd")])
        assert_ordered_rows(df.orderBy(by_length, ascending=False), [(2, "dd"), (1, "b")])
        assert_ordered_rows(df.orderBy(by_length).limit(1), [(1, "b")])


def test_order_by_computed_column(get_engine_session_and_spark, get_func, get_window, aliased):
    session = get_engine_session_and_spark()
    abs, col, length, lit, row_number, sum = (
        get_func(name, session) for name in ("abs", "col", "length", "lit", "row_number", "sum")
    )
    source = get_df(session)
    number = row_number().over(get_window(session).orderBy("id"))
    # These all have a new `n`
    replaced = source.withColumn("n", length("s") - 3)
    cast = source.withColumn("n", col("id").cast("bigint"))
    constant = source.withColumn("n", lit("id"))
    filled = source.fillna(-6, subset=["n"])
    grouped = source.groupBy("id").agg((sum("n") + 6).alias("n"))
    windowed = source.select("id", (number - 3).alias("n"))
    renamed = source.select("id", length("s").alias("size"))

    for column in ("n", replaced.n):
        assert_ordered_ids(replaced.orderBy(aliased(abs(column)), "id"), [1, 3, 2, 4])
        assert_ordered_ids(replaced.orderBy(abs(column).desc(), "id"), [4, 2, 1, 3])
    assert_ordered_ids(replaced.orderBy(aliased(abs("n")), abs(source.n)), [3, 1, 2, 4])
    assert_ordered_ids(cast.orderBy(aliased(abs("n")), ascending=False), [4, 3, 2, 1])
    assert_ordered_ids(constant.orderBy(aliased(length("n")), "id"), [1, 2, 3, 4])
    assert_ordered_ids(filled.orderBy(aliased(abs("n"))), [4, 1, 3, 2])
    assert_ordered_ids(grouped.orderBy(aliased(abs("n"))), [3, 2, 4, 1])
    assert_ordered_ids(windowed.orderBy(aliased(abs("n")), "id"), [3, 2, 4, 1])
    assert_ordered_ids(renamed.orderBy(aliased(abs(renamed["size"])), "id"), [4, 2, 1, 3])


def test_order_by_after_join(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    abs, length, max = (get_func(name, session) for name in ("abs", "length", "max"))
    left = session.createDataFrame([(1, "zz"), (2, "c")], "id int, a string")
    right = session.createDataFrame([(1, "x"), (2, "xyz")], "id int, a string")

    selected = left.join(right, left.id == right.id).select(left.id, right.a)
    renamed = left.join(right.withColumnRenamed("a", "b"), "id")
    grouped = renamed.groupBy("a").agg(max("b").alias("b"))
    # Both sides have an `id` and an `a` here
    computed = left.join(right, left.id != right.id).withColumn("n", length(right.a) - 3)

    assert_ordered_rows(selected.orderBy(aliased(length("a"))), [(1, "x"), (2, "xyz")])
    assert_ordered_rows(grouped.orderBy(aliased(length("a"))), [("c", "xyz"), ("zz", "x")])
    assert_ordered_rows(grouped.orderBy(length("b").desc()), [("c", "xyz"), ("zz", "x")])
    assert_ordered_rows(
        computed.orderBy(aliased(abs("n"))), [(1, "zz", 2, "xyz", 0), (2, "c", 1, "x", -2)]
    )


@pytest.mark.parametrize(
    "how, expected", [("left", [1, -3]), ("right", [1, 2, -4]), ("full", [1, 2, -3, -4])]
)
def test_order_by_join_key(get_engine_session_and_spark, get_func, aliased, how, expected):
    session = get_engine_session_and_spark()
    abs = get_func("abs", session)
    left = session.createDataFrame([(-3, "p"), (1, "q")], "id int, l string")
    right = session.createDataFrame([(1, "r"), (2, "s"), (-4, "t")], "id int, r string")
    df = left.join(right, "id", how)

    assert_ordered_ids(df.orderBy(aliased(abs("id"))), expected)
    assert_ordered_ids(df.orderBy(abs("id").desc()), expected[::-1])


def test_order_by_literal(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, concat, lit, when = (get_func(name, session) for name in ("abs", "concat", "lit", "when"))
    df = get_df(session)
    # SQLGlot turns these into a literal when it optimizes the SQL
    first = when(lit(True), lit(1)).otherwise(lit(2))
    text = concat(lit("s"), lit("t"))

    # A literal with an alias is a constant, and an integer is the position of a column
    for literal in (lit(1), lit(9), lit("s"), lit(1).cast("int"), lit(1) + lit(0), first, text):
        assert_ordered_ids(df.orderBy([literal.alias("id"), "n"]), [3, 2, 4, 1])
        assert_ordered_ids(df.orderBy(literal.alias("id"), abs("n")), [3, 4, 1, 2])
    assert_ordered_ids(df.orderBy(first, text, "n"), [3, 2, 4, 1])
    assert_ordered_ids(df.orderBy(1), [1, 2, 3, 4])
    assert_ordered_ids(df.orderBy([2]), [1, 3, 4, 2])
    assert_ordered_ids(df.orderBy([3, 1], ascending=[False, True]), [1, 4, 2, 3])
    assert_ordered_ids(df.orderBy(2, lit(1).alias("id"), abs("n")), [1, 3, 4, 2])

    # A column with a literal isn't a position either
    for literal in (lit(1), lit(9), lit("s")):
        constant = df.select("id", literal.alias("s"))
        assert_ordered_ids(constant.orderBy(constant.s, constant.id.desc()), [4, 3, 2, 1])


@pytest.mark.parametrize(
    "direction",
    ["asc", "desc", "asc_nulls_first", "asc_nulls_last", "desc_nulls_first", "desc_nulls_last"],
)
def test_order_by_literal_with_a_direction(get_engine_session_and_spark, get_func, direction):
    session = get_engine_session_and_spark()
    abs, expr, lit, order = (get_func(name, session) for name in ("abs", "expr", "lit", direction))
    df = session.createDataFrame([(1, 2), (2, 1)], "id int, n int")
    rows = {"id": [(1, 2), (2, 1)], "n": [(2, 1), (1, 2)]}

    # With an alias, a literal is still a constant, and not the position of a column. In each direction,
    # the position would be wrong for one of the two other keys.
    for key in (
        getattr(lit(1).alias("id"), direction)(),
        order(lit(2).alias("n")),
        order(expr("1 AS id")),
        order((lit(1) + 0).alias("x")),
    ):
        for name, expected in rows.items():
            for keys in ([[key, name]], [key, name], [key, abs(name)]):
                assert_ordered_rows(df.orderBy(*keys), expected)
            assert_table(df.orderBy([key, name]).limit(1), {"id": "int", "n": "int"}, expected[:1])

    # Without one, an integer is a position, but a computed one isn't
    by_position = rows["id"] if direction.startswith("asc") else rows["n"]
    for name, expected in rows.items():
        position = order(lit(1))
        for keys in ([[position, name]], [position, name], [position, abs(name)]):
            assert_ordered_rows(df.orderBy(*keys), by_position)
        for literal in (lit(1) + 0, lit("s")):
            assert_ordered_rows(df.orderBy([order(literal), name]), expected)
            assert_ordered_rows(df.orderBy(order(literal), abs(name)), expected)


def test_order_by_replaces_an_earlier_order(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, replaced = get_replaced(session, col)

    for df in (replaced, replaced.where("id > 0"), replaced.distinct()):
        for first in ("id", abs("id"), ["id"]):
            for second in ("a", ["a"], replaced.a, abs("a"), abs(replaced.a), col("a") * 1):
                assert_ordered_ids(df.orderBy(first).orderBy(second), [3, 1, 2])
                assert_ordered_ids(df.orderBy(second).orderBy(first), [1, 2, 3])
            # The first order is the same as the second one, or the opposite
            for second in ((col("a") * 1).desc(), abs("a").desc()):
                assert_ordered_ids(df.orderBy(first).orderBy(second), [2, 1, 3])
                assert_ordered_ids(df.orderBy(col("a").desc()).orderBy(second), [2, 1, 3])
                assert_ordered_ids(df.orderBy("a").orderBy(second).limit(1), [2])
            for second in (source.a.desc(), abs(source.a).desc()):
                assert_ordered_ids(df.orderBy(first).orderBy(second), [1, 3, 2])


@pytest.mark.parametrize("how", ["inner", "left", "right"])
def test_order_by_replaces_an_earlier_order_after_a_join(
    get_engine_session_and_spark, get_func, how
):
    session = get_engine_session_and_spark()
    abs, col, max = (get_func(name, session) for name in ("abs", "col", "max"))
    left = session.createDataFrame([(1, 9), (2, 1), (3, 5)], "id int, a int").alias("lhs")
    right = session.createDataFrame([(1, 2), (2, 3), (3, 1)], "id int, a int").alias("rhs")
    joined = left.join(right, left.id == right.id, how)
    types = {"id": "int", "a": "int"}
    by_left, by_right = [2, 3, 1], [3, 1, 2]

    for df, rows, expected in (
        (joined.select(left.id, right.a), {1: 2, 2: 3, 3: 1}, by_right),
        (joined.select(right.id, left.a), {1: 9, 2: 1, 3: 5}, by_left),
        (joined.select(left.id, (right.a * -1).alias("a")), {1: -2, 2: -3, 3: -1}, by_right[::-1]),
    ):
        # The rows only have one `a`, whichever column sorted them before
        for ordered in (
            df,
            *(df.orderBy(x) for x in ("id", abs("id"), left.a, right.a, abs(right.a))),
        ):
            for column in ("a", col("a"), ["a"], df.a, col("a") * 1):
                result = ordered.orderBy(column)
                assert_table(result, types, [(id, rows[id]) for id in expected])
                assert_ordered_ids(result.limit(1), expected[:1])
            for column in (col("a").desc(), [col("a").desc()], df.a.desc()):
                assert_ordered_ids(ordered.orderBy(column), expected[::-1])
                assert_ordered_ids(ordered.orderBy(column).limit(1), expected[-1:])
            # The columns of both sides are something else
            for column, ids in ((left.a, by_left), (right.a, by_right), (abs("rhs.a"), by_right)):
                assert_ordered_ids(ordered.orderBy(column), ids)
            assert_ordered_ids(ordered.orderBy(col("lhs.a").desc()), by_left[::-1])

    # The highest value of the group has the name of a column that the group doesn't have
    grouped = joined.groupBy(left.id).agg(max(right.a).alias("a"))
    for df in (grouped, grouped.orderBy("id"), grouped.orderBy(abs("a").desc())):
        assert_ordered_ids(df.orderBy("a"), by_right)
        assert_ordered_ids(df.orderBy(col("a").desc()), by_right[::-1])


def test_order_by_after_a_limited_order(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source, replaced = get_replaced(session, col)

    for df in (replaced, replaced.where("id > 0"), replaced.distinct().where("id > 0")):
        for first in (abs("id"), ["id"], [df.id.asc()]):
            # The limit applies to the first order
            limited = df.orderBy(first).limit(2)
            for column in ("a", limited.a, replaced.a, source.b, abs("a"), col("a") * 1):
                assert_ordered_rows(limited.orderBy(column), [(1, 2), (2, 3)])
            for column in (
                col("a").desc(),
                abs("a").desc(),
                (col("a") * 1).desc(),
                [source.b.desc()],
            ):
                assert_ordered_rows(limited.orderBy(column), [(2, 3), (1, 2)])
            for column in (source.a, abs(source.a), [source.a], source.a * 1):
                assert_ordered_rows(limited.orderBy(column), [(2, 3), (1, 2)])
                assert_ordered_rows(limited.orderBy(column).limit(1), [(2, 3)])
        for first in (source.a, abs(source.a), [source.a]):
            ordered = df.orderBy(first)
            for limited in (ordered.limit(2), ordered.select("id", "a").limit(2)):
                for column in (abs("id"), ["id"], [source.a], source.a * 1):
                    assert_ordered_rows(limited.orderBy(column), [(2, 3), (3, 1)])
                assert_ordered_rows(limited.orderBy(["a"]), [(3, 1), (2, 3)])


def test_order_by_before_a_step_without_the_column(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    _, replaced = get_replaced(session, col)

    for df in (replaced, replaced.where("id > 0"), replaced.distinct()):
        for ordered in (
            df.orderBy(["a"]),
            df.orderBy([df.a]),
            df.orderBy(col("a").alias("key")),
            df.orderBy("id").orderBy("a"),
        ):
            # The next step drops the column, or gives its name to another one
            for result in (
                ordered.select("id"),
                ordered.where("id > 0").drop("a"),
                ordered.withColumnRenamed("a", "n"),
                ordered.withColumn("a", col("id") * 5),
                ordered.select("id", col("a").alias("n"), (col("id") * 5).alias("a")),
            ):
                assert_ordered_ids(result, [3, 1, 2])
                assert_ordered_ids(result.limit(2), [3, 1])
        for first in ("a", col("a") * 1):
            # The limit applies to the first order
            for limited in (
                df.orderBy(first).limit(2).select("id"),
                df.orderBy(first).select("id").limit(2),
            ):
                assert_ordered_ids(limited.orderBy(abs("id")), [1, 3])
                assert_ordered_ids(limited.orderBy([col("id").desc()]), [3, 1])


def test_order_by_list_finds_the_same_columns(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col, lit = (get_func(name, session) for name in ("abs", "col", "lit"))
    source, replaced = get_replaced(session, col)
    other = session.createDataFrame([(1, 2), (2, 3), (3, 1)], "key int, a int")
    # Both sides have an `a`
    joined = source.join(other, source.id == other.key).select(source.id, other.a)
    constant = replaced.select(lit(1).alias("x"), "id", "a")

    for df in (replaced, replaced.where("id > 0"), replaced.distinct(), joined):
        for column in ("a", df.a, col("a") * 1, abs("a")):
            assert_ordered_ids(df.orderBy([column]), [3, 1, 2])
            assert_ordered_ids(df.orderBy(abs(df.id * 0), column), [3, 1, 2])
        for column in (df.a.desc(), (col("a") * 1).desc(), abs("a").desc()):
            assert_ordered_ids(df.orderBy([column]), [2, 1, 3])
            assert_ordered_ids(df.orderBy(abs(df.id * 0), column), [2, 1, 3])
    for df in (constant, constant.where("id > 0"), constant.distinct()):
        # The column `x` isn't a position, even if it always has the same number
        for column in ("x", df.x, df.x.desc()):
            for keys in ([[column, "a"]], [column, abs("a")]):
                assert_ordered_rows(df.orderBy(*keys), [(1, 3, 1), (1, 1, 2), (1, 2, 3)])


def test_order_by_original_column_behind_swapped_names(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    source = session.createDataFrame([(2, 10), (1, 20)], "a int, b int")
    first = source.select((source.b + 0).alias("id"), col("a").alias("b"), col("b").alias("a"))
    # `first.a` is kept as `k` in `with_k` and dropped in `without_k` (both equal `source.b`)
    with_k = first.select("id", col("a").alias("k"), col("id").alias("a")).select("a")
    without_k = first.select("id", col("id").alias("a")).select("a")

    for last in (with_k, without_k):
        for column in ("a", last.a, first.a, abs(first.a), [first.a], abs("a")):
            assert_ordered_rows(last.orderBy(column), [(10,), (20,)])
            assert_ordered_rows(last.orderBy(column).limit(1), [(10,)])
        for column in (first.a.desc(), abs(first.a).desc()):
            assert_ordered_rows(last.orderBy(column), [(20,), (10,)])
            assert_ordered_rows(last.orderBy(column).limit(1), [(20,)])


def test_order_by_keeps_swapped_and_filtered_rows(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col, lit = (get_func(name, session) for name in ("abs", "col", "lit"))
    source = session.createDataFrame([(2, 10), (1, 20)], "a int, b int")
    swapped = source.select(col("a").alias("b"), col("b").alias("a"))
    key = lit(1).alias("x")

    for column in (abs("a"), ["a"]):
        ordered = swapped.orderBy(column)
        assert_ordered_rows(ordered, [(2, 10), (1, 20)])
        assert_ordered_rows(ordered.limit(1), [(2, 10)])
        assert ordered.count() == 2
    for column in (key, [key]):
        ordered = swapped.orderBy(column)
        assert_rows(ordered, [(1, 20), (2, 10)])
        assert ordered.columns == ["b", "a"]
        one = session.createDataFrame([(2, 10)], "a int, b int").select(
            col("a").alias("b"), col("b").alias("a")
        )
        left_s = one.select("b")
        right_s = one.orderBy(column).select("a")
        assert_ordered_rows(left_s.union(right_s).orderBy("b"), [(2,), (10,)])
        assert_ordered_rows(left_s.union(right_s).orderBy(col("b").desc()).limit(1), [(10,)])
        assert_ordered_rows(right_s.union(left_s).orderBy("a"), [(2,), (10,)])

    ids = session.createDataFrame([(1,), (2,), (3,)], "id int")
    for limited in (ids.orderBy(abs("id")).limit(2), ids.orderBy(["id"]).limit(2)):
        filtered = limited.where("id > 1")
        assert_ordered_rows(filtered, [(2,)])
        assert filtered.count() == 1
    empty_limited = ids.orderBy("id").limit(2).where("id > 2")
    for column in (key, [key]):
        filtered = empty_limited.orderBy(column)
        assert_rows(filtered, [])
        assert_rows(empty_limited.union(filtered), [])
        assert_rows(empty_limited.unionByName(filtered), [])
        assert_rows(empty_limited.intersect(filtered), [])

    left = session.createDataFrame([(1,), (2,)], "id int").alias("ll")
    right = ids.alias("rr")
    joined = left.join(right, left.id == right.id, "right").select(right.id).where("id > 1")
    for column in (abs("id"), ["id"], abs(right.id)):
        ordered = joined.orderBy(column)
        assert_ordered_rows(ordered, [(2,), (3,)])
        assert_ordered_rows(ordered.limit(1), [(2,)])
        assert ordered.count() == 2
    for column in (key, [key]):
        ordered = joined.orderBy(column)
        assert_rows(ordered, [(2,), (3,)])
        assert ordered.count() == 2
        assert_ordered_rows(joined.union(ordered).orderBy("id"), [(2,), (2,), (3,), (3,)])

    # Hidden left key on a filtered right join: excluded ID 1 must not reappear
    left2 = session.createDataFrame([(1, 9), (2, 1)], "id int, a int")
    right2 = session.createDataFrame([(1, 2), (2, 4), (4, 5)], "id int, a int")
    filtered_right = (
        left2.join(right2, left2.id == right2.id, "right")
        .select(right2.id, right2.a)
        .where("a > 2")
    )
    for column in (left2.a, abs(left2.a), [left2.a]):
        ordered = filtered_right.orderBy(column)
        assert_ordered_rows(ordered, [(4, 5), (2, 4)])
        assert_ordered_rows(ordered.limit(1), [(4, 5)])
        assert ordered.count() == 2


def test_order_by_after_union(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    abs, col = (get_func(name, session) for name in ("abs", "col"))
    distinct = session.createDataFrame([(2,), (1,), (1,)], "id int").distinct()
    unioned = distinct.union(distinct)

    for ordered in (
        unioned.orderBy("id"),
        unioned.orderBy(["id"]),
        unioned.orderBy(abs("id")),
        unioned.orderBy("id").orderBy("id"),
        unioned.orderBy(["id"]).orderBy("id"),
        unioned.orderBy("id").orderBy(abs("id")),
    ):
        assert_ordered_rows(ordered, [(1,), (1,), (2,), (2,)])
        assert_ordered_rows(ordered.limit(1), [(1,)])
    for ordered in (
        unioned.orderBy(col("id").desc()),
        unioned.orderBy(abs("id").desc()),
        unioned.orderBy("id").orderBy(col("id").desc()),
        unioned.orderBy("id").orderBy(abs("id").desc()),
    ):
        assert_ordered_rows(ordered, [(2,), (2,), (1,), (1,)])
        assert_ordered_rows(ordered.limit(1), [(2,)])

    # Hidden-column sort followed by union and a final sort
    rows = session.createDataFrame([(1, 3), (2, 2), (2, 1), (3, 0)], "id int, b int")
    for hidden, expected in (
        (
            rows.select("id").where("id > 0").orderBy(rows.b),
            [(1,), (1,), (2,), (2,), (2,), (2,), (3,), (3,)],
        ),
        (
            rows.select("id").distinct().orderBy(rows.b),
            [(1,), (1,), (2,), (2,), (3,), (3,)],
        ),
    ):
        hidden_union = hidden.union(hidden)
        for ordered in (
            hidden_union.orderBy("id"),
            hidden_union.orderBy(["id"]),
            hidden_union.orderBy(abs("id")),
        ):
            assert_ordered_rows(ordered, expected)
            assert_ordered_rows(ordered.limit(1), [(1,)])
        for ordered in (
            hidden_union.orderBy(col("id").desc()),
            hidden_union.orderBy(abs("id").desc()),
        ):
            assert_ordered_rows(ordered, expected[::-1])
            assert_ordered_rows(ordered.limit(1), [(3,)])


@pytest.mark.pyspark_session
@pytest.mark.local
def test_order_by_after_union_spark_export_from_duckdb(pyspark_session: PySparkSession):
    from sqlframe.duckdb import functions as DF

    duck_session = DuckDBSession()
    p = duck_session.createDataFrame([(2,), (1,), (1,)], "id int").distinct()
    unioned = p.union(p)
    rows = duck_session.createDataFrame([(1, 3), (2, 2), (2, 1), (3, 0)], "id int, b int")
    hidden = rows.select("id").where("id > 0").orderBy(rows.b)
    hidden_union = hidden.union(hidden)
    hidden_expected = [(1,), (1,), (2,), (2,), (2,), (2,), (3,), (3,)]
    distinct_hidden = rows.select("id").distinct().orderBy(rows.b)
    distinct_hidden_union = distinct_hidden.union(distinct_hidden)
    distinct_hidden_expected = [(1,), (1,), (2,), (2,), (3,), (3,)]

    for ordered, expected in (
        (unioned.orderBy("id"), [(1,), (1,), (2,), (2,)]),
        (unioned.orderBy("id").orderBy("id"), [(1,), (1,), (2,), (2,)]),
        (unioned.orderBy("id").orderBy("id").limit(1), [(1,)]),
        (unioned.orderBy(DF.abs("id")), [(1,), (1,), (2,), (2,)]),
        (unioned.orderBy(DF.abs("id")).limit(1), [(1,)]),
        (unioned.orderBy("id").orderBy(DF.abs("id")), [(1,), (1,), (2,), (2,)]),
        (unioned.orderBy("id").orderBy(DF.col("id").desc()), [(2,), (2,), (1,), (1,)]),
        (unioned.orderBy("id").orderBy(DF.col("id").desc()).limit(1), [(2,)]),
        (hidden_union.orderBy("id"), hidden_expected),
        (hidden_union.orderBy("id").limit(1), [(1,)]),
        (hidden_union.orderBy(DF.abs("id")), hidden_expected),
        (hidden_union.orderBy(DF.col("id").desc()), hidden_expected[::-1]),
        (hidden_union.orderBy(DF.col("id").desc()).limit(1), [(3,)]),
        (distinct_hidden_union.orderBy("id"), distinct_hidden_expected),
        (distinct_hidden_union.orderBy("id").limit(1), [(1,)]),
        (distinct_hidden_union.orderBy(DF.abs("id")), distinct_hidden_expected),
        (distinct_hidden_union.orderBy(DF.col("id").desc()), distinct_hidden_expected[::-1]),
        (distinct_hidden_union.orderBy(DF.col("id").desc()).limit(1), [(3,)]),
    ):
        duck_sql_before = ordered.sql(dialect="duckdb", optimize=True)
        for sql in (
            ordered.sql(),
            ordered.sql(dialect="spark", optimize=True),
            ordered.sql(dialect="spark", optimize=False),
        ):
            spark_df = pyspark_session.sql(sql)
            assert spark_df.columns == ["id"]
            assert [tuple(row) for row in spark_df.collect()] == expected
        # Non-Spark output and DuckDB execution remain unmutated after Spark rendering
        assert ordered.sql(dialect="duckdb", optimize=True) == duck_sql_before
        assert [tuple(row) for row in ordered.collect()] == expected
        assert [tuple(row) for row in duck_session._collect(duck_sql_before)] == expected


def test_order_by_after_filter_of_spark_random_values(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if not isinstance(session, (PySparkSession, SparkSession)):
        pytest.skip("Spark-specific random functions")
    abs, expr, lit = (get_func(name, session) for name in ("abs", "expr", "lit"))
    source = session.createDataFrame([(i,) for i in range(80)], "id int")
    key = lit(1).alias("x")

    for expression, predicate, check in (
        ("uniform(0, 8)", "r > 4", lambda value: value > 4),
        ("randstr(4)", "r > 'P'", lambda value: value > "P"),
        ("shuffle(array(1, 2, 3, 4))[0]", "r < 3", lambda value: value < 3),
    ):
        filtered = source.select("id", expr(expression).alias("r")).where(predicate)
        for ordered in (filtered.orderBy(abs("id")), filtered.orderBy(["id"])):
            for rows in get_results(ordered):
                assert all(check(value) for _, value in rows)
                assert [row[0] for row in rows] == sorted(row[0] for row in rows)
        for ordered in (
            filtered.orderBy(key),
            filtered.orderBy([key]),
            filtered.union(filtered.orderBy(key)),
            filtered.union(filtered.orderBy([key])),
            filtered.orderBy(key).union(filtered),
            filtered.orderBy([key]).union(filtered),
        ):
            results = get_results(ordered)
            if isinstance(ordered, BaseDataFrame):
                results.append([tuple(row) for row in session._collect(ordered.sql())])
            for rows in results:
                assert all(check(value) for _, value in rows)


def test_order_by_aggregate(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    abs, count, length, max = (
        get_func(name, session) for name in ("abs", "count", "length", "max")
    )
    source = session.createDataFrame(
        [(1, "ccc", 5), (2, "bb", -9), (2, "b", -10), (3, "a", 1)], "id int, s string, n int"
    )
    df = source.groupBy("id").agg(max("s").alias("s"))
    largest = aliased(max("n"))

    # An aggregate function uses the columns before the aggregation, and others the ones after it
    assert_ordered_ids(df.orderBy(largest), [2, 3, 1])
    assert_ordered_ids(df.orderBy(largest.desc()), [1, 3, 2])
    assert_ordered_ids(df.orderBy(aliased(max(source.n))), [2, 3, 1])
    assert_ordered_ids(df.orderBy(aliased(count("n")), aliased(length("s"))), [3, 1, 2])
    assert_ordered_ids(df.orderBy(count("n").desc(), length("s").desc()), [2, 1, 3])
    assert_ordered_ids(df.orderBy(aliased(abs(max("n")))), [3, 1, 2])


@pytest.mark.parametrize(
    "name, expected", [("max", [2, 3, 1]), ("first", [2, 3, 1]), ("kurtosis", [3, 1, 2])]
)
def test_order_by_aggregate_and_new_column(
    get_engine_session_and_spark, get_func, aliased, name, expected
):
    session = get_engine_session_and_spark()
    if name != "max" and isinstance(session, PostgresSession):
        pytest.skip("Engine doesn't have this function")
    abs, aggregate, sum, when = (get_func(x, session) for x in ("abs", name, "sum", "when"))
    source = session.createDataFrame(
        [(1, 5), (1, 7), (2, None), (2, -9), (2, -10), (2, -2), (3, 1)], "id int, n int"
    )
    df = source.groupBy("id").agg((sum("n") * -1).alias("total"))
    # SQLGlot wraps a function that ignores nulls, and it doesn't know `kurtosis`
    key = aliased(aggregate("n", ignorenulls=True) if name == "first" else aggregate("n"))

    assert_ordered_ids(df.orderBy(key, aliased(abs("total"))), expected)
    assert_ordered_ids(df.orderBy(aliased(abs("total") > 0), key), expected)
    assert_ordered_ids(df.orderBy(aliased(when(abs("total") > 0, key))), expected)


@pytest.mark.parametrize("name", ["grouping", "grouping_id"])
def test_order_by_after_cube(get_engine_session_and_spark, get_func, aliased, name):
    session = get_engine_session_and_spark()
    abs, grouping, length, sum = (get_func(x, session) for x in ("abs", name, "length", "sum"))
    source = session.createDataFrame([("bb", 5), ("a", -7), ("a", 1)], "s string, n int")
    df = source.cube("s").agg(sum("n").alias("total"))
    level = aliased(grouping("s"))

    # The row with the sum of all rows has no `s`
    rows = {"a": ("a", -6), "bb": ("bb", 5), None: (None, -1)}
    for keys, expected in [
        ([aliased(length("s"))], [None, "a", "bb"]),
        ([level, aliased(length("s"))], ["a", "bb", None]),
        ([level, aliased(abs("total"))], ["bb", "a", None]),
        ([level, "total"], ["a", "bb", None]),
        ([aliased(abs("total"))], [None, "bb", "a"]),
    ]:
        assert_ordered_rows(df.orderBy(*keys), [rows[key] for key in expected])


def test_order_by_struct_field(get_engine_session_and_spark, get_func, aliased):
    session = get_engine_session_and_spark()
    if not isinstance(session, (DuckDBSession, PySparkSession, SparkSession)):
        pytest.skip("Engine doesn't name the fields of a struct")
    abs, col, struct = (get_func(name, session) for name in ("abs", "col", "struct"))
    # The source has `a` and `b`, too
    source = session.createDataFrame([(1, 2, 3), (2, 1, 4)], "id int, a int, b int")
    df = source.select("id", struct(col("a").alias("x")).alias("a"))
    renamed = df.where("id > 0").select("id", col("a").alias("b"))

    for name, result in (("a.x", df), ("a.x", df.where("id > 0")), ("b.x", renamed)):
        assert_ordered_ids(result.orderBy(aliased(abs(name))).select("id"), [2, 1])
        assert_ordered_ids(result.orderBy(aliased(abs(result[name]))).select("id"), [2, 1])
        assert_ordered_ids(result.orderBy(name, aliased(abs("id"))).select("id"), [2, 1])
        assert_ordered_ids(result.orderBy(name).select("id"), [2, 1])
        assert_ordered_ids(result.orderBy(abs(name).desc()).select("id"), [1, 2])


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
    ordered = df.orderBy(when(col("id") == 3, 0).otherwise(1), "id")
    joined = df.join(right, is_third).select("id", "r")

    assert_rows(windowed, [(1, 1), (2, 1), (3, 2), (4, 1)])
    assert_ordered_ids(ordered, [3, 1, 2, 4])
    assert_rows(joined, [(3, 7), (3, 8)])


@pytest.mark.parametrize("name", ["first", "last"])
def test_ignore_nulls(get_engine_session_and_spark, get_func, aliased, name):
    session = get_engine_session_and_spark()
    abs, func = get_func("abs", session), get_func(name, session)
    df = session.createDataFrame([(1, None), (1, -5), (2, -7), (2, None)], "id int, n int")

    result = df.groupBy("id").agg(func(aliased(abs("n")), ignorenulls=True).alias("value"))

    assert_rows(result, [(1, 5), (2, 7)])
