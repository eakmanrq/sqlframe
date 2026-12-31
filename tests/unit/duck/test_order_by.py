"""
Sorts by columns that distinct rows left out or that a later step replaced, checked by the rows.

CI runs these with the oldest supported SQLGlot, too, whose optimizer has bugs that a sort must not run into.
More engines and cases are in `test_engine_function_columns.py`.
"""

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.errors import OptimizeError

from sqlframe.duckdb import DuckDBSession, Window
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


def get_new_sorts(df, name):
    """Every way to sort by a column that `orderBy` didn't accept or that replaces another sort"""
    yield df.orderBy(F.abs(name))
    yield df.orderBy(F.abs(df[name]))
    yield df.orderBy([name])
    yield df.orderBy(F.col(name).alias("key"))
    yield df.orderBy(F.col(name).desc()).orderBy(name)


def assert_new_sorts(df, name, expected):
    for ordered in get_new_sorts(df, name):
        assert_ordered_rows(ordered, expected)
        assert_ordered_rows(ordered.limit(1), expected[:1])
        assert ordered.count() == len(expected)
    for column in ([F.abs(name).desc()], [F.col(name).desc()]):
        assert_ordered_rows(df.orderBy(column), expected[::-1])


def test_order_by_keeps_columns_that_swap_their_names():
    source = DuckDBSession().createDataFrame([(2, 10), (1, 20), (3, 15)], "a int, b int")
    swapped = source.select(F.col("a").alias("b"), F.col("b").alias("a"))
    twice = swapped.select(F.col("a").alias("b"), F.col("b").alias("a"))
    moved = source.select(
        F.col("a").alias("b"), (F.col("b") + 0).alias("a"), (F.col("a") * 2).alias("c")
    )

    # SQLGlot before version 30.22 takes the second `b` for the new one
    assert_new_sorts(swapped, "a", [(2, 10), (3, 15), (1, 20)])
    assert_new_sorts(swapped.where("a > 10"), "a", [(3, 15), (1, 20)])
    assert_new_sorts(swapped.where("a > 10 and b < 3"), "a", [(1, 20)])
    assert_new_sorts(twice, "b", [(10, 2), (15, 3), (20, 1)])
    assert_new_sorts(moved, "a", [(2, 10, 4), (3, 15, 6), (1, 20, 2)])
    assert_new_sorts(
        swapped.groupBy("a").agg(F.max("b").alias("b")), "a", [(10, 2), (15, 3), (20, 1)]
    )


def test_order_by_original_column_behind_swapped_names():
    source = DuckDBSession().createDataFrame([(2, 10), (1, 20)], "a int, b int")
    first = source.select((source.b + 0).alias("id"), F.col("a").alias("b"), F.col("b").alias("a"))
    # `first.a` is kept as `k` in `with_k`, and dropped in `without_k`; both have the same values as `a`
    with_k = first.select("id", F.col("a").alias("k"), F.col("id").alias("a")).select("a")
    without_k = first.select("id", F.col("id").alias("a")).select("a")
    both = first.select(F.col("a").alias("k"), F.col("b").alias("a")).select("a")

    for last in (with_k, without_k):
        for column in ("a", last.a, first.a, F.abs(first.a), [first.a], first.a + 1, F.abs("a")):
            assert_ordered_rows(last.orderBy(column), [(10,), (20,)])
            assert_ordered_rows(last.orderBy(column).limit(1), [(10,)])
        for column in (first.a.desc(), F.abs(first.a).desc()):
            assert_ordered_rows(last.orderBy(column), [(20,), (10,)])
            assert_ordered_rows(last.orderBy(column).limit(1), [(20,)])
    for column in (first.a, F.abs(first.a), [first.a]):
        assert_ordered_rows(both.orderBy(column), [(2,), (1,)])
        assert_ordered_rows(both.orderBy(column).limit(1), [(2,)])


def test_order_by_keeps_a_filter_after_a_limit():
    source = DuckDBSession().createDataFrame([(1,), (2,), (3,), (4,)], "id int")
    by_function = source.orderBy(F.abs("id")).limit(2)

    # SQLGlot before version 30.13 filters the rows before the limit, which returns others then
    assert_ordered_rows(by_function.where("id > 1"), [(2,)])
    assert_ordered_rows(by_function.where("id > 2"), [])
    assert_ordered_rows(source.orderBy([F.col("id").desc()]).limit(3).where("id < 4"), [(3,), (2,)])
    for limited in (by_function, source.orderBy("id").limit(2)):
        assert_new_sorts(limited.where("id > 1"), "id", [(2,)])
        assert_new_sorts(limited.where("id > 0").where("id < 5"), "id", [(1,), (2,)])


def test_order_by_keeps_a_filter_after_a_join():
    session = DuckDBSession()
    left = session.createDataFrame([(1,), (2,)], "id int").alias("lhs")
    right = session.createDataFrame([(1,), (2,), (3,)], "id int").alias("rhs")
    other = session.createDataFrame([(2, 5), (3, 6), (4, 7)], "id int, n int").alias("other")

    # SQLGlot before version 30.18 can move such a filter into the join, which keeps every row of one side
    joined = left.join(right, left.id == right.id, "right").select(right.id)
    assert_new_sorts(joined, "id", [(1,), (2,), (3,)])
    assert_new_sorts(joined.where("id > 1"), "id", [(2,), (3,)])
    assert_new_sorts(joined.where("id = 3"), "id", [(3,)])
    for how, expected in (("full", [(3, 6), (4, 7)]), ("right", [(3, 6), (4, 7)])):
        joined = right.join(other, right.id == other.id, how).select(other.id, "n")
        assert_new_sorts(joined.where("id > 2"), "id", expected)
        assert_new_sorts(joined.where("n = 7"), "id", [(4, 7)])
    joined = left.join(right, left.id == right.id, "right")
    joined = joined.join(other, right.id == other.id, "left").select(right.id, "n")
    assert_new_sorts(joined.where("n is null"), "id", [(1, None)])
    assert_new_sorts(joined.where("id > 1"), "id", [(2, 5), (3, 6)])

    # Hidden left key on a filtered right join: excluded ID 1 must not reappear
    left2 = session.createDataFrame([(1, 9), (2, 1)], "id int, a int")
    right2 = session.createDataFrame([(1, 2), (2, 4), (4, 5)], "id int, a int")
    filtered = (
        left2.join(right2, left2.id == right2.id, "right")
        .select(right2.id, right2.a)
        .where("a > 2")
    )
    for column in (left2.a, F.abs(left2.a), [left2.a]):
        ordered = filtered.orderBy(column)
        assert_ordered_rows(ordered, [(4, 5), (2, 4)])
        assert_ordered_rows(ordered.limit(1), [(4, 5)])
        assert ordered.count() == 2
    for column in (left2.a.desc(), F.abs(left2.a).desc()):
        assert_ordered_rows(filtered.orderBy(column), [(2, 4), (4, 5)])


def test_order_by_keeps_computed_values():
    source = DuckDBSession().createDataFrame(
        [(1, 20, 3), (2, 10, 5), (3, 5, 4), (4, None, 1)], "id int, a int, b int"
    )
    a = F.col("a")

    for value, expected in (
        # The last bugs in SQLGlot that this would run into were in version 30.33
        (F.lit(30) - a <= 15, [True, False, False, None]),
        ((a > 10) & (a < 5), [False, False, False, None]),
        ((a + 1).cast("int") * 2, [42, 22, 12, None]),
        (F.when(F.lit(True), a + 1).otherwise(0) * 2, [42, 22, 12, None]),
        (F.when(a > 9, 1).when(F.lit(True), 2), [1, 1, 2, 2]),
    ):
        df = source.select("id", value.alias("x"))
        assert_new_sorts(df, "id", list(zip([1, 2, 3, 4], expected)))
    # The same with an operator that reads the result of another one in an earlier step
    earlier = source.select("id", ((a > 9) | (F.col("b") > 4)).alias("x"), (a - 1).alias("y"))
    for value, expected in (
        (~F.col("x"), [False, False, True, None]),
        (F.col("x") == F.lit(True), [True, True, False, None]),
        (F.lit(30) - F.col("y"), [11, 21, 26, None]),
        (F.col("y") * 2, [38, 18, 8, None]),
    ):
        df = earlier.select("id", value.alias("x"))
        assert_new_sorts(df, "id", list(zip([1, 2, 3, 4], expected)))
    assert_new_sorts(earlier.where("not x").select("id"), "id", [(3,)])
    assert_new_sorts(earlier.where("30 - y > 20").select("id"), "id", [(2,), (3,)])


def test_order_by_keeps_the_rows_of_an_earlier_step():
    session = DuckDBSession()
    source = session.createDataFrame([(1, 5), (2, 6), (2, 6)], "id int, a int")
    other = session.createDataFrame([(2, 6), (3, 7)], "id int, a int")
    exploded = source.select("id", F.explode(F.array("a", "id")).alias("x"))
    found = other.select("id", F.lit(1).alias("found"), F.col("a").isNull().alias("is_empty"))
    joined = source.distinct().join(found, "id", "left")
    windowed = (
        session.createDataFrame([(1, 10), (2, 20), (3, 30)], "id int, a int")
        .withColumn("rn", F.row_number().over(Window.orderBy("id")))
        .where("id > 1")
    )

    # The columns that a later step drops still decide about the rows
    assert_new_sorts(source.exceptAll(other).select("id"), "id", [(1,), (2,)])
    assert_new_sorts(source.intersectAll(other).select("id"), "id", [(2,)])
    assert_new_sorts(exploded.select("id"), "id", [(1,), (1,), (2,), (2,), (2,), (2,)])
    assert_new_sorts(exploded.where("x > 5").select("id"), "id", [(2,), (2,)])
    # A row without a match doesn't have the constant
    assert_new_sorts(joined, "id", [(1, 5, None, None), (2, 6, 1, False)])
    assert_new_sorts(joined.where("found is null").select("id"), "id", [(1,)])
    # A filter after a window must not run before the window
    assert_new_sorts(windowed, "id", [(2, 20, 2), (3, 30, 3)])


def test_order_by_keeps_swapped_columns_with_catalog_schema():
    session = DuckDBSession()
    session.catalog.add_table("other_tbl", {"x": "int"})
    session.catalog.add_table("known_tbl", {"a": "int", "b": "int"})
    session._execute(
        "CREATE TABLE known_tbl AS SELECT 2 AS a, 10 AS b UNION ALL SELECT 1 AS a, 20 AS b"
    )
    session._execute(
        "CREATE TABLE raw_tbl AS SELECT 2 AS a, 10 AS b UNION ALL SELECT 1 AS a, 20 AS b"
    )
    inline = session.createDataFrame([(2, 10), (1, 20)], "a int, b int")

    # Works across SQLGlot 30.2..30.21 (with infer_schema) and 30.22+ (without it)
    for src in (inline, session.table("known_tbl")):
        swapped = src.select(F.col("a").alias("b"), F.col("b").alias("a"))
        assert_new_sorts(swapped, "a", [(2, 10), (1, 20)])

    # Unknown source schema: SQLGlot 30.2.0 optimizes it and must not leave dangling CTE aliases
    raw_swapped = session.sql("SELECT * FROM raw_tbl").select(
        F.col("a").alias("b"), F.col("b").alias("a")
    )
    ordered = raw_swapped.orderBy(F.abs("a"))
    assert [tuple(r) for r in ordered.collect()] == [(2, 10), (1, 20)]
    try:
        raw_swapped.sql(dialect="duckdb")
    except OptimizeError:
        pass
    else:
        assert_ordered_rows(ordered, [(2, 10), (1, 20)])


def test_order_by_after_a_join_of_function_results():
    source, calls = get_source_and_calls([10, 20, 30, 40])
    other = source.session.createDataFrame([(0, 2), (0, 1), (2, 3)], "id int, x int")
    joined = source.select("id", F.expr("take(id)").alias("r")).join(other, "id")

    # The join must not re-evaluate `take` per matched row
    assert_called_once(joined.orderBy(F.abs("x")), calls, [(0, 10, 1), (0, 10, 2), (2, 30, 3)])
    assert_called_once(joined.orderBy(["x"]).limit(1), calls, [(0, 10, 1)])
    key = F.lit(1).alias("k")
    for k in (key, [key]):
        for rows in get_results(joined.orderBy(k)):
            assert (sorted(rows), calls) == ([(0, 10, 1), (0, 10, 2), (2, 30, 3)], [0, 1, 2, 3])
            calls.clear()


@pytest.mark.parametrize("name", ["id", "value"])
def test_order_by_after_a_filter_of_function_results(name):
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    taken = source.select(F.col("id").alias("n"), F.expr("take(id)").alias(name))
    filtered = taken.where(F.col(name) > 1)

    # The filter and the rows have to use the same call
    for column in (F.abs("n"), ["n"], [F.col("n").asc()]):
        assert_called_once(filtered.orderBy(column), calls, [(0, 3), (2, 2)])
    for column in (F.abs(name), [name], F.abs(filtered[name])):
        assert_called_once(filtered.orderBy(column), calls, [(2, 2), (0, 3)])
        assert_called_once(filtered.orderBy(column).limit(1), calls, [(2, 2)])
    key = F.lit(1).alias("x")
    for column in (key, [key]):
        for rows in get_results(filtered.orderBy(column)):
            assert (sorted(rows), calls) == ([(0, 3), (2, 2)], [0, 1, 2, 3])
            calls.clear()


@pytest.mark.parametrize("function", ["rand()", "random()"])
def test_order_by_after_a_filter_of_random_values(function):
    source = DuckDBSession().createDataFrame([(i,) for i in range(200)], "id int")
    df = source.select("id", F.expr(function).alias("value")).where("value > 0.5")
    key = F.lit(1).alias("x")

    for ordered in (
        df.orderBy(F.abs("id")),
        df.orderBy(["id"]),
        df.orderBy(F.abs("value")),
        df.orderBy(key),
        df.orderBy([key]),
    ):
        for rows in get_results(ordered):
            assert rows and all(value > 0.5 for _, value in rows)


@pytest.mark.parametrize("is_reversed", [False, True])
def test_order_by_original_columns_of_the_same_distinct_row(is_reversed):
    data = [(1, None, 3), (1, 3, None), (2, 2, 2)]
    source = DuckDBSession().createDataFrame(
        data[::-1] if is_reversed else data, "id int, a int, b int"
    )
    total = F.coalesce(source.a, F.lit(0)) + F.coalesce(source.b, F.lit(0))
    ids = source.select("id").distinct()
    replaced = source.select("id", total.alias("a"), F.lit(0).alias("b")).distinct()

    for column in (source.a + source.b, total):
        assert_ordered_rows(ids.orderBy(column), [(1,), (2,)])
        assert_ordered_rows(ids.orderBy(column).limit(1), [(1,)])
        assert_ordered_rows(replaced.where("id > 0").orderBy(column), [(1, 3, 0), (2, 4, 0)])


@pytest.mark.parametrize("name", ["a", "z"])
def test_order_by_original_column_of_a_distinct_literal(name):
    source = DuckDBSession().createDataFrame([(1, 1), (1, 2), (2, 3)], "id int, a int")
    replaced = source.select("id", F.lit(0).alias(name)).distinct().where("id > 0")
    literal = source.select(F.lit(0).alias(name)).distinct()

    assert_ordered_rows(replaced.orderBy(source.a, "id"), [(1, 0), (2, 0)])
    assert_ordered_rows(replaced.orderBy(source.a, "id").limit(2), [(1, 0), (2, 0)])
    assert_ordered_rows(literal.orderBy(source.a), [(0,)])
    assert_ordered_rows(literal.where(f"{name} > 0").orderBy(source.a), [])


def test_order_by_original_column_of_distinct_random_values():
    source = DuckDBSession().createDataFrame([(i,) for i in range(500)], "a int")

    for value, expected in (
        (F.floor(F.rand() * 10), list(range(10))),
        (F.substring(F.expr("uuid()").cast("string"), 1, 1), list("0123456789abcdef")),
    ):
        value = value.alias("value")
        for values in (source.select(value), source.select("a", value).select("value")):
            df = values.distinct().orderBy(source.a)
            for optimize in (True, False):
                rows = df.session._collect(df.sql(dialect="duckdb", optimize=optimize))
                assert sorted(row.value for row in rows) == expected


@pytest.mark.parametrize("name", ["id", "value"])
def test_order_by_original_column_of_distinct_function_results(name):
    source, calls = get_source_and_calls([0, 0, 1, 1, 0, 1, 0, 1])
    df = source.select(F.expr("take(id)").alias(name)).distinct()

    for ordered in (
        df.orderBy(source.id),
        df.orderBy(F.abs(source.id)),
        df.orderBy(source.id).limit(3),
        df.where(F.lit(True)).orderBy(source.id),
    ):
        assert_called_once(ordered, calls, [(0,), (1,)])


def test_order_by_original_column_of_distinct_sequence_values():
    session = DuckDBSession()
    source = session.createDataFrame([(i,) for i in range(25)], "id int")
    value = F.expr("floor((nextval('counter') - 1) / 5) % 5")

    for name in ("id", "value"):
        ordered = source.select(value.alias(name)).distinct().orderBy(source.id)
        for df, expected in (
            (ordered, [(0,), (1,), (2,), (3,), (4,)]),
            (ordered.limit(3), [(0,), (1,), (2,)]),
        ):
            session._conn.execute("CREATE OR REPLACE SEQUENCE counter")
            for rows in get_results(df):
                assert rows == expected
                # The query took a number for each of the 25 rows
                assert session._conn.execute("SELECT nextval('counter')").fetchall() == [(26,)]
                session._conn.execute("CREATE OR REPLACE SEQUENCE counter")


def test_order_by_original_function_results():
    # The numbers of the first four calls have another order than the ones of the next calls
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    taken = source.select("id", F.expr("take(id)").alias("value"))
    replaced = taken.select("id", F.floor(taken.value / 2).alias("value"))
    by_value = [(3, 0), (1, 0), (2, 1), (0, 1)]

    for df, expected in (
        (replaced.where("id >= 0"), by_value),
        (replaced.limit(4), by_value),
        (replaced.distinct(), by_value),
        (replaced.where("id >= 0").distinct(), by_value),
        (replaced.distinct().where("id >= 0"), by_value),
        (replaced.select("value").distinct(), [(0,), (1,)]),
    ):
        assert_called_once(df.orderBy(taken.value), calls, expected)
        assert_called_once(df.orderBy(taken.value).limit(1), calls, expected[:1])

    # Two columns with the same value keep it, too
    twice = taken.select("value", F.col("value").alias("other")).distinct()
    assert_called_once(twice.orderBy(source.id), calls, [(3, 3), (1, 1), (2, 2), (0, 0)])


@pytest.mark.parametrize("name", ["id", "value"])
def test_order_by_function_of_function_results(name):
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    taken = source.select(F.col("id").alias("n"), F.expr("take(id)").alias(name))
    expected = [(3, 0), (1, 1), (2, 2), (0, 3)]

    for df in (taken, taken.where("n >= 0"), taken.select("n", name), taken.distinct()):
        for column in (F.abs(name), F.abs(df[name])):
            assert_called_once(df.orderBy(column), calls, expected)
            assert_called_once(df.orderBy(source.id * 0, column).limit(2), calls, expected[:2])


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
        for first in ("id", F.abs("id"), ["id"], source.a):
            ordered = df.orderBy(first)
            for column in ("a", ["a"], df.a, F.abs("a"), F.col("a") * 1):
                assert_ordered_rows(ordered.orderBy(column), expected)
                assert_ordered_rows(ordered.orderBy(column).limit(1), expected[:1])
            for column in (F.col("a").desc(), F.abs("a").desc(), (F.col("a") * 1).desc()):
                assert_ordered_rows(ordered.orderBy(column), expected[::-1])
            for column in (source.a, F.abs(source.a), source.a * 1):
                assert_ordered_rows(ordered.orderBy(column), [(2, 3), (3, 1), (1, 2)])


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
            for column in (source.a, [source.a], F.abs(source.a), source.a * 1):
                assert_ordered_rows(limited.orderBy(column), [(2, 3), (1, 2)])
                assert_ordered_rows(limited.orderBy(column).limit(1), [(2, 3)])
        for first in (source.a, F.abs(source.a)):
            ordered = df.orderBy(first)
            for limited in (ordered.limit(2), ordered.select("id", "a").limit(2)):
                assert_ordered_rows(limited.orderBy(F.abs("id")), [(2, 3), (3, 1)])
                assert_ordered_rows(limited.orderBy(["a"]), [(3, 1), (2, 3)])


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


def test_order_by_constant_only_keeps_optimizer_safeguards():
    session = DuckDBSession()
    ids = session.createDataFrame([(1,), (2,), (3,)], "id int")
    f = session.createDataFrame([(2, 10)], "a int, b int")
    left = session.createDataFrame([(1,), (2,)], "id int").alias("lhs")
    right = ids.alias("rhs")
    cast_src = session.createDataFrame([(1, 20), (2, 10)], "id int, a int")

    limited = ids.orderBy("id").limit(2).where("id > 2")
    swapped = f.select(F.col("a").alias("b"), F.col("b").alias("a"))
    right_filtered = left.join(right, left.id == right.id, "right").select(right.id).where("id > 1")
    casted = cast_src.select("id", F.expr("cast(a + 1 as int) * 2").alias("v"))

    def check_all_modes(df, expected_sorted, expected_cols):
        assert df.columns == expected_cols
        results = list(get_results(df))
        # Also test default sql(dialect="duckdb") with no explicit optimize flag
        default_sql = df.sql(dialect="duckdb")
        results.append([tuple(row) for row in df.session._collect(default_sql)])
        for rows in results:
            assert sorted(rows) == expected_sorted
            assert len(rows) == len(expected_sorted)

    key = F.lit(1).alias("x")
    for k in (key, [key], key.desc()):
        # Limit then filter returns [] instead of excluded ID 3
        x = limited.orderBy(k)
        check_all_modes(x, [], ["id"])
        check_all_modes(x.select("id"), [], ["id"])

        # Swapped columns keep (b, a) = (2, 10) instead of (2, 2), including across later steps
        y = swapped.orderBy(k)
        check_all_modes(y, [(2, 10)], ["b", "a"])
        check_all_modes(y.select("b", "a"), [(2, 10)], ["b", "a"])
        check_all_modes(y.where("a > 5"), [(2, 10)], ["b", "a"])

        # Right join with filter keeps only 2 and 3 (never excluded ID 1)
        z = right_filtered.orderBy(k)
        check_all_modes(z, [(2,), (3,)], ["id"])
        check_all_modes(z.select("id"), [(2,), (3,)], ["id"])

        # Cast arithmetic yields 42 and 22 (not 22 and 12 on SQLGlot 30.24)
        c = casted.orderBy(k)
        check_all_modes(c, [(1, 42), (2, 22)], ["id", "v"])
        check_all_modes(c.select("id", "v"), [(1, 42), (2, 22)], ["id", "v"])

        # Constant key must not become an ordinal in SQL
        assert "ORDER BY" not in y.sql(dialect="duckdb").upper()

    # Unrelated plans and genuine ordinals are not mutated or altered
    assert not swapped.expression.meta.get("is_changed")
    assert_ordered_rows(cast_src.select("a", "id").orderBy(1), [(10, 2), (20, 1)])
    assert_ordered_rows(cast_src.select("a", "id").orderBy(key, "id"), [(20, 1), (10, 2)])


def test_order_by_constant_only_keeps_safeguards_across_shared_ctes():
    session = DuckDBSession()
    p = session.createDataFrame([(2, 10)], "a int, b int").select(
        F.col("a").alias("b"), F.col("b").alias("a")
    )
    p_sql_before = p.sql(dialect="duckdb", optimize=True)
    left = p.select("b")
    left_sql_before = left.sql(dialect="duckdb", optimize=True)

    ids = session.createDataFrame([(1,), (2,), (3,)], "id int")
    d = ids.orderBy("id").limit(2).where("id > 2")
    d_sql_before = d.sql(dialect="duckdb", optimize=True)

    left_j = session.createDataFrame([(1,), (2,)], "id int").alias("lhs")
    right_j = ids.alias("rhs")
    rj = left_j.join(right_j, left_j.id == right_j.id, "right").select(right_j.id).where("id > 1")

    cast_src = session.createDataFrame([(1, 20), (2, 10)], "id int, a int")
    ca = cast_src.select("id", F.expr("cast(a + 1 as int) * 2").alias("v"))

    def check_modes(df, expected, expected_cols, ordered=True):
        assert df.columns == expected_cols
        results = list(get_results(df))
        results.append([tuple(row) for row in df.session._collect(df.sql(dialect="duckdb"))])
        for rows in results:
            if ordered:
                assert rows == expected
            else:
                assert sorted(rows) == sorted(expected)
            assert len(rows) == len(expected)

    key = F.lit(1).alias("x")
    for k in (key, [key]):
        right = p.orderBy(k).select("a")
        # Both operand orders, both protected, nested reuse, and join reuse on swapped aliases
        check_modes(left.union(right).orderBy("b"), [(2,), (10,)], ["b"])
        check_modes(left.union(right).orderBy(F.col("b").desc()).limit(1), [(10,)], ["b"])
        check_modes(right.union(left).orderBy("a"), [(2,), (10,)], ["a"])
        check_modes(p.orderBy(k).select("b").union(right).orderBy("b"), [(2,), (10,)], ["b"])
        check_modes(
            p.select("b", "a").where("a < 0").union(p.orderBy(k)).orderBy("b"),
            [(2, 10)],
            ["b", "a"],
        )
        nested = left.union(p.select("a")).limit(0).union(left.union(right)).orderBy("b")
        check_modes(nested, [(2,), (10,)], ["b"])
        joined = (
            left.alias("lx")
            .join(right.alias("rx"), F.lit(True))
            .select(F.col("lx.b"), F.col("rx.a"))
        )
        check_modes(joined, [(2, 10)], ["b", "a"], ordered=False)

        # Filtered limit: excluded ID 3 must stay out across union, unionByName, intersect, empty left, count
        for df in (
            d.union(d.orderBy(k)),
            d.orderBy(k).union(d),
            d.unionByName(d.orderBy(k)),
            d.intersect(d.orderBy(k)),
            d.select("id").select("id").limit(0).union(d.orderBy(k)),
        ):
            check_modes(df, [], ["id"], ordered=False)
            assert df.count() == 0
        check_modes(
            d.union(d.orderBy(k)).select(F.count("*").alias("c")),
            [(0,)],
            ["c"],
            ordered=False,
        )

        # Explicit right join + filter: excluded ID 1 must stay out
        check_modes(rj.union(rj.orderBy(k)).orderBy("id"), [(2,), (2,), (3,), (3,)], ["id"])
        check_modes(rj.orderBy(k).union(rj).orderBy("id"), [(2,), (2,), (3,), (3,)], ["id"])
        check_modes(
            rj.select("id").where("id < 0").union(rj.orderBy(k)).orderBy("id"),
            [(2,), (3,)],
            ["id"],
        )

        # Cast arithmetic: 42 and 22, not 22 and 12
        check_modes(
            ca.select("id", "v").where("id < 0").union(ca.orderBy(k)).orderBy("id"),
            [(1, 42), (2, 22)],
            ["id", "v"],
        )
        check_modes(
            ca.orderBy(k).union(ca.select("id", "v").where("id < 0")).orderBy("id"),
            [(1, 42), (2, 22)],
            ["id", "v"],
        )

    # Surviving plain ORDER BY on left + changed ORDER BY on right sharing a CTE keeps safeguards
    check_modes(
        p.orderBy("a").select("b").union(p.orderBy(["a"]).select("a")).orderBy("b"),
        [(2,), (10,)],
        ["b"],
    )

    # Unmodified sources/siblings and neither-protected unions stay untouched
    assert p.sql(dialect="duckdb", optimize=True) == p_sql_before
    assert left.sql(dialect="duckdb", optimize=True) == left_sql_before
    assert d.sql(dialect="duckdb", optimize=True) == d_sql_before
    assert not p.expression.meta.get("is_changed")
    assert not left.expression.meta.get("is_changed")
    assert not any(cte.this.meta.get("is_changed") for cte in left.expression.ctes)
    assert not d.expression.meta.get("is_changed")
    neither = left.union(p.select("a")).orderBy("b")
    assert not any(node.meta.get("is_changed") for node in neither.expression.find_all())


def test_order_by_constant_only_shared_cte_evaluates_udf_once():
    source, calls = get_source_and_calls([3, 1, 2, 0, 0, 2, 3, 1])
    p = source.select("id", F.expr("take(id)").alias("r")).where("r > 1")
    empty_left = p.select("id", "r").where("id < 0")
    key = F.lit(1).alias("x")

    for k in (key, [key]):
        for df in (
            p.orderBy(k),
            empty_left.union(p.orderBy(k)),
            p.orderBy(k).union(empty_left),
        ):
            assert df.columns == ["id", "r"]
            for mode in ("collect", "raw", "default", "opt"):
                calls.clear()
                if mode == "collect":
                    rows = [tuple(row) for row in df.collect()]
                elif mode == "raw":
                    rows = [
                        tuple(row)
                        for row in df.session._collect(df.sql(dialect="duckdb", optimize=False))
                    ]
                elif mode == "default":
                    rows = [tuple(row) for row in df.session._collect(df.sql(dialect="duckdb"))]
                else:
                    rows = [
                        tuple(row)
                        for row in df.session._collect(df.sql(dialect="duckdb", optimize=True))
                    ]
                assert (sorted(rows), calls) == ([(0, 3), (2, 2)], [0, 1, 2, 3])


def test_order_by_after_union_spark_export_from_duckdb_session():
    session = DuckDBSession()
    source = session.createDataFrame([(2, 5), (1, 6), (1, 6)], "id int, b int")
    distinct = source.select("id").distinct()
    unioned = distinct.union(distinct)

    for ordered in (
        unioned.orderBy("id").orderBy("id"),
        unioned.orderBy("id").orderBy("id").limit(1),
        unioned.orderBy(F.abs("id")),
        unioned.orderBy("id").orderBy(F.col("id").desc()),
    ):
        duck_before = ordered.sql(dialect="duckdb", optimize=True)
        duck_query_before = sqlglot.parse_one(duck_before, read="duckdb").assert_is(exp.Select)
        # Default output dialect on DuckDBSession is Spark; explicit dialect="spark" matches
        for spark_sql in (ordered.sql(), ordered.sql(dialect="spark", optimize=True)):
            spark_query = sqlglot.parse_one(spark_sql, read="spark").assert_is(exp.Select)
            order_cols = list(spark_query.args["order"].find_all(exp.Column))
            assert order_cols and all(not col.table for col in order_cols)
        # Rendering Spark SQL must not mutate subsequent DuckDB renders or execution
        duck_after = ordered.sql(dialect="duckdb", optimize=True)
        assert duck_after == duck_before
        assert all(col.table for col in duck_query_before.args["order"].find_all(exp.Column))

    # Guards stay intact on Spark exports from DuckDBSession: case collision, rename, join
    distinct_ab = source.distinct()
    unioned_ab = distinct_ab.union(distinct_ab)
    colliding = unioned_ab.select(F.col("id"), F.col("b").alias("ID")).orderBy(F.abs("id"))
    colliding_query = sqlglot.parse_one(colliding.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in colliding_query.args["order"].find_all(exp.Column))

    renamed = unioned.select(F.col("id").alias("k")).orderBy(F.abs("k"))
    renamed_query = sqlglot.parse_one(renamed.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in renamed_query.args["order"].find_all(exp.Column))

    joined = (
        unioned.alias("x")
        .join(distinct.alias("y"), F.col("x.id") == F.col("y.id"))
        .select(F.col("x.id"))
        .orderBy(F.abs("id"))
    )
    joined_query = sqlglot.parse_one(joined.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in joined_query.args["order"].find_all(exp.Column))
