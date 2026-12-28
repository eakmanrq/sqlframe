"""
Python lambdas whose parameters share a name with something else in the query.

PySpark runs these cases too, in tests/integration/engines/test_int_lambda.py, so the expected rows
are what Spark returns.
"""

from __future__ import annotations

import typing as t

import pytest

from sqlframe.base.util import get_func_from_session

LEFT = ["id", "a", "b", "m", "n"]
RIGHT = ["x", "y", "k", "v", "v2"]
LEFT_ROW = (1, [1, 2], [6, 5], {"p": 1, "q": 2}, {"p": 5, "q": 6})
RIGHT_ROW = (10, 20, 30, 40, 50)


class Functions:
    """The functions of an engine. A case that needs one the engine doesn't have is skipped."""

    def __init__(self, session):
        self.session = session

    def __getattr__(self, name: str) -> t.Callable:
        try:
            return get_func_from_session(name, self.session, fallback=False)
        except AttributeError:
            pytest.skip(f"{type(self.session).__module__} does not support {name}")


def table(session):
    return session.createDataFrame([LEFT_ROW + RIGHT_ROW], LEFT + RIGHT)


def join(session):
    left = session.createDataFrame([LEFT_ROW], LEFT)
    right = session.createDataFrame([LEFT_ROW[:1] + RIGHT_ROW], LEFT[:1] + RIGHT)
    return left.join(right, "id")


def nested(session):
    return session.createDataFrame([(10, 20, [[1, 2], [3]])], ["x", "y", "a"])


def zero(F):
    return F.lit(0).cast("bigint")


# Every parameter below is also a column of both sources.
FUNCTIONS: t.Dict[str, t.Tuple[t.Callable, t.Any]] = {
    "transform": (lambda F: F.transform("a", lambda x: x + 1), [2, 3]),
    "filter": (lambda F: F.filter("a", lambda x: x > 1), [2]),
    "exists": (lambda F: F.exists("a", lambda x: x == 10), False),
    "forall": (lambda F: F.forall("a", lambda x: x < 3), True),
    "aggregate": (lambda F: F.aggregate("a", zero(F), lambda x, y: x * 10 + y), 12),
    "reduce": (lambda F: F.reduce("a", zero(F), lambda x, y: x * 10 + y), 12),
    "zip_with": (lambda F: F.zip_with("a", "b", lambda x, y: x * 10 + y), [16, 25]),
    "array_sort": (
        lambda F: F.array_sort("a", lambda x, y: F.when(x > y, -1).when(x < y, 1).otherwise(0)),
        [2, 1],
    ),
    "transform_keys": (
        lambda F: F.transform_keys("m", lambda k, v: F.concat(k, v.cast("string"))),
        {"p1": 1, "q2": 2},
    ),
    "transform_values": (lambda F: F.transform_values("m", lambda k, v: v * 2), {"p": 2, "q": 4}),
    "map_filter": (lambda F: F.map_filter("m", lambda k, v: v > 1), {"q": 2}),
    "map_zip_with": (
        lambda F: F.map_zip_with("m", "n", lambda k, v, v2: v * 10 + v2),
        {"p": 15, "q": 26},
    ),
    "transform_position": (lambda F: F.transform("a", lambda x, y: x * 10 + y), [10, 21]),
    "aggregate_finish": (
        lambda F: F.aggregate("a", zero(F), lambda x, y: x + y, lambda x: x * 100),
        300,
    ),
    # A column with the parameter's name, used on purpose
    "parameter_and_column": (lambda F: F.transform("a", lambda x: x + F.col("x")), [11, 12]),
    "parameter_and_expr": (lambda F: F.transform("a", lambda x: x + F.expr("x * 2")), [21, 22]),
    "other_column": (lambda F: F.transform("a", lambda e: e + F.col("x")), [11, 12]),
    "only_column": (lambda F: F.transform("a", lambda x: F.col("x")), [10, 10]),
    "two_parameters_and_column": (
        lambda F: F.aggregate("a", zero(F), lambda x, y: F.when(y < F.col("y"), x + y)),
        3,
    ),
    "column_in_branch": (
        lambda F: F.transform("a", lambda x: F.when(x > 1, x).otherwise(F.col("x"))),
        [10, 2],
    ),
    "column_named_like_new_name": (
        lambda F: F.transform("a", lambda v: v + F.col("v") + F.col("v2")),
        [91, 92],
    ),
    "upper_case_parameter": (lambda F: F.transform("a", lambda X: X + F.col("x")), [11, 12]),
    "parameters_that_differ_by_case": (
        lambda F: F.aggregate("a", zero(F), lambda x, X: x * 10 + X),
        12,
    ),
    "column_function": (lambda F: F.transform("a", F.negative), [-1, -2]),
    # A lambda inside another
    "nested": (
        lambda F: F.transform("a", lambda x: F.size(F.filter("b", lambda y: y > x + 4)) + x),
        [2, 2],
    ),
    "nested_same_name": (
        lambda F: F.transform("a", lambda x: x + F.size(F.filter("b", lambda x: x > 5))),
        [2, 3],
    ),
    "nested_and_columns": (
        lambda F: F.transform(
            "a",
            lambda x: F.size(
                F.filter("b", lambda y: y + F.col("y") > x * F.col("x") + 15),
            ),
        ),
        [1, 0],
    ),
}

# Engines that differ from Spark in something other than the names
NOT_SUPPORTED = {
    "array_sort": ["bigquery", "duckdb", "snowflake"],  # They ignore the comparator
    "transform_position": ["duckdb"],  # Its positions start at 1
    "aggregate_finish": ["duckdb"],  # It has no finish function
}


def _nested_helper(session, F):
    def add(array, value):
        return F.transform(array, lambda x: x + value)

    return nested(session).select(F.transform("a", lambda x: add(x, F.size(x) * 100)).alias("r"))


def _index_of_parameter(session, F):
    # The column is a map, and the parameter must not get its type: a map's keys don't start at 1.
    df = session.createDataFrame([([[1, 2], [3, 4]],)], ["a"])
    df = df.withColumn("x", F.create_map(F.lit(1), F.lit(9)))
    return df.select(F.transform("a", lambda x: x[0]).alias("r"))


def _same_select_alias(session, F):
    return table(session).select(
        F.col("x").alias("e"), F.transform("a", lambda e: e + 1).alias("r"), F.lit(5).alias("z")
    )


def _where_on_renamed_column(session, F):
    df = table(session).select("id", "a", F.col("x").alias("e"))
    return df.where(F.size(F.filter("a", lambda e: e > 1)) == 1).select("id")


def _group_and_order(session, F):
    count = F.size(F.filter("a", lambda x: x < F.col("x")))
    df = join(session).groupBy(count.alias("matches")).agg(F.max(count).alias("r"))
    return df.orderBy("matches")


def _with_column(session, F):
    return (
        join(session).withColumn("x", F.transform("a", lambda x: x + F.col("x"))).select("id", "x")
    )


def _join_condition(session, F):
    left = session.createDataFrame([(1, [1, 2]), (2, [3, 1])], ["id", "a"])
    right = session.createDataFrame([(1, 10), (2, 20)], ["k", "x"])
    matches = F.size(F.filter("a", lambda x: x > 2)) == 1
    return left.join(right, (F.col("id") == F.col("k")) & matches).select("id", "x")


def _parameters_named_like_dataframes(session, F):
    left = session.createDataFrame([(1, [1, 2])], ["id", "a"]).alias("p")
    right = session.createDataFrame([(1, 10)], ["k", "z"]).alias("q")
    return left.join(right, F.col("p.id") == F.col("q.k")).select(
        F.aggregate("a", zero(F), lambda p, q: p * 10 + q).alias("r"),
        F.transform("a", lambda q: q + F.col("q.z")).alias("s"),
    )


def _reserved_name(session, F):
    df = session.createDataFrame([(10, [1, 2])], ["end", "a"])
    return df.select(
        F.transform("a", lambda end: end + 1).alias("r"),
        F.transform("a", lambda end: end + F.col("end")).alias("s"),
    )


def _struct_field(session, F):
    df = session.createDataFrame([(1, 100)], ["item", "price"])
    df = df.withColumn("items", F.array(F.struct(F.lit(2).alias("price"))))
    return df.select(
        F.transform("items", lambda item: item["price"] * F.col("item") + F.col("price")).alias("r")
    )


QUERIES: t.Dict[str, t.Tuple[t.Callable, t.List[t.Tuple]]] = {
    "nested_helper": (_nested_helper, [([[201, 202], [103]],)]),
    "index_of_parameter": (_index_of_parameter, [([1, 3],)]),
    "same_select_alias": (_same_select_alias, [(10, [2, 3], 5)]),
    "where_on_renamed_column": (_where_on_renamed_column, [(1,)]),
    "group_and_order": (_group_and_order, [(2, 2)]),
    "with_column": (_with_column, [(1, [11, 12])]),
    "join_condition": (_join_condition, [(2, 20)]),
    "parameters_named_like_dataframes": (_parameters_named_like_dataframes, [(12, [11, 12])]),
    "reserved_name": (_reserved_name, [([2, 3], [11, 12])]),
    "struct_field": (_struct_field, [([102],)]),
}


def _select(name: str, source: t.Callable, function: t.Callable) -> t.Callable:
    def build(session, F):
        engine = getattr(session, "execution_dialect_name", "pyspark")
        if engine in NOT_SUPPORTED.get(name, []):
            pytest.skip(f"{engine} does not support {name}")
        return source(session).select(function(F).alias("r"))

    return build


CASES = [
    pytest.param(_select(name, source, function), [(expected,)], id=f"{name}-{source.__name__}")
    for name, (function, expected) in FUNCTIONS.items()
    for source in (table, join)
] + [pytest.param(build, expected, id=name) for name, (build, expected) in QUERIES.items()]


def rows(result: t.Iterable) -> t.List[t.Tuple]:
    return [tuple(row) for row in result]


def assert_rows(session, df, expected: t.List[t.Tuple]) -> None:
    """Both collect() and the exported SQL have to return the expected rows."""
    dialect = session.execution_dialect_name
    if dialect == "duckdb":
        import duckdb

        # The syntax of a lambda depends on the DuckDB release.
        dialect = f"duckdb, version={duckdb.__version__}"

    assert rows(df.collect()) == expected
    for optimize in (True, False):
        sql = df.sql(dialect=dialect, optimize=optimize)
        assert rows(session._collect(sql)) == expected, sql
