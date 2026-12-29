import logging

import pytest

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


@pytest.mark.parametrize(
    "method, args, kwargs",
    [
        ("cache", (), {}),
        ("persist", ("DISK_ONLY",), {}),
        ("checkpoint", (), {"eager": False}),
        ("localCheckpoint", (), {"eager": False, "storageLevel": "MEMORY_AND_DISK"}),
    ],
)
def test_unsupported_cache_methods_are_ignored_with_warning(caplog, method, args, kwargs):
    df = DuckDBSession().createDataFrame([(1,)], ["id"])

    with caplog.at_level(logging.WARNING):
        assert getattr(df, method)(*args, **kwargs) is df

    assert f"Ignoring {method}() call." in caplog.text


def assert_ordered_rows(df, expected):
    """The rows of the DataFrame, and the ones of its SQL with and without SQLGlot's optimizer"""
    assert [tuple(row) for row in df.collect()] == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert [tuple(row) for row in df.session._collect(sql)] == expected


# More engines and cases are in `test_engine_function_columns.py`. CI only runs these with the oldest SQLGlot.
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
    digit = F.floor(F.rand() * 10).alias("digit")

    for digits in (source.select(digit), source.select("a", digit).select("digit")):
        df = digits.distinct().orderBy(source.a)
        for optimize in (True, False):
            rows = df.session._collect(df.sql(dialect="duckdb", optimize=optimize))
            assert sorted(row.digit for row in rows) == list(range(10))
