"""
Sorts by the results of functions, constants and replaced columns, checked by the rows.

CI runs these with the oldest supported SQLGlot, too. More engines and cases are in
`test_engine_function_columns.py`.
"""

import duckdb
import pytest

from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


def get_results(df):
    """The rows of the DataFrame, and the ones of its SQL with and without SQLGlot's optimizer"""
    yield [tuple(row) for row in df.collect()]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        yield [tuple(row) for row in df.session._collect(sql)]


def assert_ordered_rows(df, expected):
    for rows in get_results(df):
        assert rows == expected


def get_source_and_calls(values):
    """
    A DataFrame with the IDs 0 to 3, and the IDs that its SQL function `take` was called with.

    Each call returns the next value. SQLGlot doesn't know the function, and DuckDB that it can't repeat it.
    """
    calls = []

    def take(id):
        calls.append(id)
        return values[(len(calls) - 1) % len(values)]

    connection = duckdb.connect(config={"threads": 1})
    connection.create_function("take", take, ["INTEGER"], "INTEGER", side_effects=True)
    source = DuckDBSession(conn=connection).createDataFrame([(i,) for i in range(4)], "id int")
    return source, calls


def assert_called_once(df, calls, expected):
    """The same rows from every query, which calls the function once for each row of the source"""
    for rows in get_results(df):
        assert (rows, calls) == (expected, [0, 1, 2, 3])
        calls.clear()


def test_order_by_original_function_results():
    # The numbers of the first four calls have another order than the ones of the next calls
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    taken = source.select("id", F.expr("take(id)").alias("value"))
    replaced = taken.select("id", F.floor(taken.value / 2).alias("value"))
    by_value = [(3, 0), (1, 0), (2, 1), (0, 1)]

    for df in (replaced.where("id >= 0"), replaced.limit(4)):
        assert_called_once(df.orderBy(taken.value), calls, by_value)
        assert_called_once(df.orderBy(taken.value).limit(1), calls, by_value[:1])


@pytest.mark.parametrize("name", ["id", "value"])
def test_order_by_function_of_function_results(name):
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    taken = source.select(F.col("id").alias("n"), F.expr("take(id)").alias(name))
    expected = [(3, 0), (1, 1), (2, 2), (0, 3)]

    for df in (taken, taken.where("n >= 0"), taken.select("n", name)):
        for column in (F.abs(name), F.abs(df[name])):
            assert_called_once(df.orderBy(column), calls, expected)
            assert_called_once(df.orderBy(F.col("n") * 0, column).limit(2), calls, expected[:2])


@pytest.mark.parametrize("name", ["id", "value"])
@pytest.mark.parametrize("constant", [0, 1, "text", None])
def test_order_by_constant_column(constant, name):
    # The first column has the opposite order, so this fails if the constant 1 is read as its position
    source = DuckDBSession().createDataFrame([(1, 2, 3), (2, 1, 4)], "id int, a int, b int")
    df = source.select("a", F.lit(constant).alias(name), "b")
    without_b = source.select("a", F.lit(constant).alias(name))

    assert_ordered_rows(df.orderBy(df[name], df.b), [(2, constant, 3), (1, constant, 4)])
    assert_ordered_rows(
        without_b.orderBy(without_b[name], source.b), [(2, constant), (1, constant)]
    )


@pytest.mark.parametrize("direction", ["asc", "desc", "asc_nulls_last", "desc_nulls_first"])
def test_order_by_constant_with_a_direction(direction):
    df = DuckDBSession().createDataFrame([(1, 2), (2, 1)], "id int, n int")

    # In each direction, the position of the first column would be wrong for one of the two orders
    for constant in (F.lit(1).alias("id"), F.expr("1 AS id"), (F.lit(1) + 0).alias("id")):
        key = getattr(constant, direction)()
        for name, expected in (("id", [(1, 2), (2, 1)]), ("n", [(2, 1), (1, 2)])):
            for keys in ([[key, name]], [key, name], [key, F.abs(name)]):
                assert_ordered_rows(df.orderBy(*keys), expected)
                assert_ordered_rows(df.orderBy(*keys).limit(1), expected[:1])


def test_order_by_replaces_an_earlier_order():
    source = DuckDBSession().createDataFrame(
        [(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int"
    )
    replaced = source.select("id", F.col("b").alias("a"))
    expected = [(3, 1), (1, 2), (2, 3)]

    for df in (replaced, replaced.where("id > 0"), replaced.distinct()):
        for first in ("id", F.abs("id"), ["id"]):
            ordered = df.orderBy(first)
            for column in ("a", ["a"], df.a, F.abs("a"), F.col("a") * 1):
                assert_ordered_rows(ordered.orderBy(column), expected)
                assert_ordered_rows(ordered.orderBy(column).limit(1), expected[:1])
            for column in (F.col("a").desc(), F.abs("a").desc(), (F.col("a") * 1).desc()):
                assert_ordered_rows(ordered.orderBy(column), expected[::-1])
    for df in (replaced, replaced.where("id > 0")):
        for column in (source.a, F.abs(source.a), source.a * 1):
            assert_ordered_rows(df.orderBy(F.abs("id")).orderBy(column), [(2, 3), (3, 1), (1, 2)])
            assert_ordered_rows(df.orderBy(column).orderBy(["a"]), expected)


@pytest.mark.parametrize("how", ["inner", "left"])
def test_order_by_replaces_an_earlier_order_after_a_join(how):
    session = DuckDBSession()
    left = session.createDataFrame([(1, 9), (2, 1), (3, 7)], "id int, a int").alias("lhs")
    right = session.createDataFrame([(1, 2), (2, 4), (3, 3)], "id int, a int").alias("rhs")
    joined = left.join(right, left.id == right.id, how)

    for df, rows, by_left in (
        (joined.select(left.id, right.a), [(1, 2), (3, 3), (2, 4)], [(2, 4), (3, 3), (1, 2)]),
        (joined.select(right.id, left.a), [(2, 1), (3, 7), (1, 9)], [(2, 1), (3, 7), (1, 9)]),
    ):
        firsts = (None, "id", left.a, right.a, F.abs("id"), F.abs(right.a))
        for ordered in (df if first is None else df.orderBy(first) for first in firsts):
            for column in ("a", F.col("a"), ["a"], df.a, F.col("a") * 1):
                assert_ordered_rows(ordered.orderBy(column), rows)
                assert_ordered_rows(ordered.orderBy(column).limit(1), rows[:1])
            assert_ordered_rows(ordered.orderBy(F.col("a").desc()), rows[::-1])
            assert_ordered_rows(ordered.orderBy(left.a), by_left)
            assert_ordered_rows(ordered.orderBy("lhs.a").limit(1), by_left[:1])
            assert [row.id for row in ordered.orderBy(right.a).collect()] == [1, 3, 2]


def test_order_by_after_a_limited_order():
    source = DuckDBSession().createDataFrame(
        [(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int"
    )
    replaced = source.select("id", F.col("b").alias("a"))

    for df in (replaced, replaced.where("id > 0"), replaced.distinct().where("id > 0")):
        for first in (F.abs("id"), ["id"]):
            limited = df.orderBy(first).limit(2)
            for column in ("a", limited.a, df.a, source.b, F.abs("a"), F.col("a") * 1):
                assert_ordered_rows(limited.orderBy(column), [(1, 2), (2, 3)])
    for df in (replaced, replaced.where("id > 0")):
        for first in (source.a, F.abs(source.a)):
            ordered = df.orderBy(first)
            for limited in (ordered.limit(2), ordered.select("id", "a").limit(2)):
                assert_ordered_rows(limited.orderBy(F.abs("id")), [(2, 3), (3, 1)])
                assert_ordered_rows(limited.orderBy(["a"]), [(3, 1), (2, 3)])


def test_order_by_rejects_an_original_column_after_an_earlier_order():
    source = DuckDBSession().createDataFrame(
        [(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int"
    )
    replaced = source.select("id", F.col("b").alias("a"))

    for df in (replaced.distinct(), replaced.distinct().where("id > 0")):
        by_id, by_name = df.orderBy(F.abs("id")), df.orderBy(source.a)
        # DISTINCT left the old `a` out, and the new one must not take its place
        for ordered in (df.orderBy("id"), by_id, by_id.limit(2), by_id.select("id", "a").limit(2)):
            for column in (source.a, source.a.desc(), F.abs(source.a), [source.a]):
                with pytest.raises(UnsupportedOperationError, match="Cannot sort"):
                    ordered.orderBy(column)
        # A plain sort by the old `a` still uses the new one, so the limit leaves the wrong rows
        for limited in (by_name.limit(2), by_name.select("id").limit(2)):
            for column in (F.abs("id"), ["id"]):
                with pytest.raises(UnsupportedOperationError, match="Cannot sort like this"):
                    limited.orderBy(column)


def test_order_by_before_a_step_without_the_column():
    source = DuckDBSession().createDataFrame(
        [(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int"
    )
    replaced = source.select("id", F.col("b").alias("a"))

    for df in (replaced, replaced.where("id > 0"), replaced.distinct()):
        for ordered in (
            df.orderBy(["a"]),
            df.orderBy([df.a]),
            df.orderBy(F.col("a").alias("key")),
            df.orderBy("id").orderBy("a"),
        ):
            # SQLGlot moves the ORDER BY into the query of the next step
            for result in (ordered.select("id"), ordered.where("id > 0").drop("a")):
                assert_ordered_rows(result, [(3,), (1,), (2,)])
                assert_ordered_rows(result.limit(2), [(3,), (1,)])
            for result in (
                ordered.withColumn("a", F.col("id") * 5),
                ordered.select("id", (F.col("id") * 5).alias("a")),
            ):
                assert_ordered_rows(result, [(3, 15), (1, 5), (2, 10)])
                assert_ordered_rows(result.limit(2), [(3, 15), (1, 5)])
        for first in ("a", F.col("a") * 1):
            # The limit applies to the first order
            limited = df.orderBy(first).select("id").limit(2)
            assert_ordered_rows(limited.orderBy(F.abs("id")), [(1,), (3,)])
            assert_ordered_rows(limited.orderBy([F.col("id").desc()]), [(3,), (1,)])


def test_order_by_list_finds_the_same_columns():
    source = DuckDBSession().createDataFrame(
        [(1, 9, 2), (2, 1, 3), (3, 5, 1)], "id int, a int, b int"
    )
    df = source.select("id", F.col("b").alias("a"), F.lit(1).alias("x")).where("id > 0")
    expected = [(3, 1, 1), (1, 2, 1), (2, 3, 1)]

    for keys in (
        ["a"],
        [df.a],
        [F.abs("a").asc()],
        [df.x, "a"],
        [df.x.desc(), F.abs(df.a)],
        [F.lit(1) + 0, "a"],
    ):
        assert_ordered_rows(df.orderBy(keys), expected)
        assert_ordered_rows(df.orderBy(F.abs(df.id * 0), *keys).limit(1), expected[:1])
