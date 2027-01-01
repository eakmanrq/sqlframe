"""
Lookups such as `x[1]`, inside Python lambdas and in the results of functions.

A whole number is a position in an array, which some engines count from 1, or a map's key. PySpark
runs these cases too, in tests/integration/engines/test_int_lambda.py, so the expected rows are what
Spark returns.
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


def words(F):
    return F.create_map(F.lit(1), F.lit("uno"), F.lit(2), F.lit("dos"))


# The parameters x, y, v and v2 are also columns of the table.
FUNCTIONS: t.Dict[str, t.Tuple[t.Callable, t.Any]] = {
    "array_position": (lambda F: F.transform(F.array("a", "b"), lambda x: x[0]), [1, 6]),
    "array_position_without_clash": (
        lambda F: F.transform(F.array("a", "b"), lambda e: e[0]),
        [1, 6],
    ),
    "map_key": (lambda F: F.transform(F.array(words(F)), lambda x: x[1]), ["uno"]),
    "map_key_without_clash": (lambda F: F.transform(F.array(words(F)), lambda e: e[1]), ["uno"]),
    "map_text_key": (lambda F: F.transform(F.array("m", "n"), lambda x: x["p"]), [1, 5]),
    "map_key_filter": (lambda F: F.size(F.filter(F.array(words(F)), lambda x: x[1] == "uno")), 1),
    "map_key_nested": (
        lambda F: F.transform(F.array(F.array(words(F))), lambda x: F.transform(x, lambda y: y[1])),
        [["uno"]],
    ),
    "map_key_of_transformed_array": (
        lambda F: F.transform(F.transform("a", lambda x: words(F)), lambda x: x[1]),
        ["uno", "uno"],
    ),
    "map_key_of_concatenated_array": (
        lambda F: F.transform(F.concat(F.array(words(F)), F.array(words(F))), lambda x: x[1]),
        ["uno", "uno"],
    ),
    "map_key_aggregate": (
        lambda F: F.aggregate(
            F.array(words(F), words(F)),
            F.create_map(F.lit(1), F.lit("")),
            lambda x, y: F.create_map(F.lit(1), F.concat(x[1], y[1])),
        ),
        {1: "unouno"},
    ),
    "map_key_of_new_map": (
        lambda F: F.transform("a", lambda x: F.create_map(F.lit(1), x, F.lit(2), F.lit(0))[1]),
        [1, 2],
    ),
    "map_key_after_array_compact": (
        lambda F: F.transform(F.array_compact(F.array(words(F))), lambda x: x[1]),
        ["uno"],
    ),
    "map_key_after_nvl2": (
        lambda F: F.transform(F.nvl2("x", F.array(words(F)), F.array(words(F))), lambda x: x[1]),
        ["uno"],
    ),
    "map_key_after_slice": (
        lambda F: F.transform(F.slice(F.array(words(F), words(F)), 1, 2), lambda x: x[1]),
        ["uno", "uno"],
    ),
    "map_key_in_struct_field": (
        lambda F: F.transform(F.array(F.struct(words(F).alias("f"))), lambda x: x["f"][1]),
        ["uno"],
    ),
    "map_key_after_struct_field": (
        lambda F: F.transform(F.struct(F.array(words(F)).alias("f"))["F"], lambda x: x[1]),
        ["uno"],
    ),
    # A position or a key in the result. Spark concatenates arrays with the function for text.
    "position_in_filtered_concat": (
        lambda F: F.filter(F.concat("a", "b"), lambda x: x > 1)[1],
        6,
    ),
    "position_in_filtered_concat_without_clash": (
        lambda F: F.filter(F.concat("a", "b"), lambda e: e > 1).getItem(1),
        6,
    ),
    "position_in_filtered_concat_expr": (
        # Looking up F.filter skips the engines that don't have it.
        lambda F: F.filter and F.expr("filter(concat(a, b), x -> x > 1)[1]"),
        6,
    ),
    "position_in_transformed_concat": (
        lambda F: F.transform(F.array("a", "b"), lambda x: F.concat(x, F.col("b")))[0][1],
        2,
    ),
    "position_in_each_transformed_concat": (
        lambda F: F.transform(
            F.transform(F.array("a", "b"), lambda x: F.concat(x, F.col("b"))), lambda x: x[0]
        ),
        [1, 6],
    ),
    # SQLGlot has no type for the result of sort_array.
    "position_in_untyped_concat": (
        lambda F: F.transform(
            F.transform(F.array("a", "b"), lambda x: F.concat(F.sort_array(x), F.sort_array(x))),
            lambda x: F.when(F.size(x) > 0, x)[0],
        ),
        [1, 5],
    ),
    "position_in_untyped_concat_without_clash": (
        lambda F: F.transform(
            F.transform(F.array("a", "b"), lambda e: F.concat(F.sort_array(e), F.sort_array(e))),
            lambda e: F.coalesce(e, e)[0],
        ),
        [1, 5],
    ),
    # Next to the result of a lambda function, the type of the other array counts.
    "position_in_untyped_concat_or_filtered": (
        lambda F: F.coalesce(
            F.array(F.concat(F.sort_array("a"), F.sort_array("b"))),
            F.filter(F.array("a", "b"), lambda e: F.size(e) > 0),
        )[0][1],
        2,
    ),
    # DuckDB joins arrays with `||`, which binds less tightly than a position.
    "position_in_concat_with_filtered": (
        lambda F: F.concat(F.filter("a", lambda x: x > 0), F.array(F.lit(5), F.lit(6)))[2],
        5,
    ),
    "position_in_concat_in_lambda": (
        lambda F: F.transform(F.array("a", "b"), lambda x: F.concat(x, F.array(F.lit(5)))[2]),
        [5, 5],
    ),
    "position_in_transformed_concat_with_constant": (
        lambda F: F.transform(F.array("a", "b"), lambda x: F.concat(x, F.array(F.lit(5))))[0][2],
        5,
    ),
    "map_keys_in_text_concat": (
        lambda F: F.transform(F.array(words(F)), lambda x: F.concat(x[1], F.lit("-"), x[2])),
        ["uno-dos"],
    ),
    "map_key_in_filtered_concat": (
        lambda F: F.filter(
            F.concat(F.array(words(F)), F.array(words(F))), lambda x: x[1].isNotNull()
        )[1][2],
        "dos",
    ),
    "map_key_in_filtered_concat_without_clash": (
        lambda F: F.filter(
            F.concat(F.array(words(F)), F.array(words(F))), lambda e: e[1].isNotNull()
        )[1][2],
        "dos",
    ),
    "map_key_in_aggregate": (
        lambda F: F.aggregate(F.array(words(F), words(F)), words(F), lambda x, y: y)[1],
        "uno",
    ),
    "map_key_in_reduce_without_clash": (
        lambda F: F.reduce(F.array(words(F), words(F)), words(F), lambda e, f: f)[1],
        "uno",
    ),
}


def _index_of_parameter(session, F):
    # The column is a map, and the parameter must not get its type: a map's keys don't start at 1.
    df = session.createDataFrame([([[1, 2], [3, 4]],)], ["a"])
    df = df.withColumn("x", F.create_map(F.lit(1), F.lit(9)))
    return df.select(F.transform("a", lambda x: x[0]).alias("r"))


def _where_on_position(session, F):
    first = F.filter(F.concat("a", "b"), lambda x: x > 1)[0]
    return table(session).where(first == 2).select("id")


def _position_in_sql_query(session, F):
    assert F.filter  # Skips the engines that don't have it.
    table(session).createOrReplaceTempView("position_in_sql_query")
    return session.sql("SELECT filter(concat(a, b), x -> x > 1)[1] AS r FROM position_in_sql_query")


def _position_in_filtered_percentiles(session, F):
    df = session.createDataFrame([(3,), (4,)], ["x"])
    return df.select(F.filter(F.percentile("x", [0.0, 1.0]), lambda x: x > 3)[0].alias("r"))


def _position_in_percentiles_or_transformed(session, F):
    df = session.createDataFrame([(3,), (4,)], ["x"])
    percentiles = F.array(F.percentile("x", [0.0, 1.0]))
    lists = F.transform(F.array(F.collect_list("x")), lambda e: e)
    return df.select(F.coalesce(percentiles, lists)[0][1].alias("r"))


def _map_key_after_aggregates(session, F):
    df = table(session).withColumn("maps", F.array(words(F)))
    chosen = [F.first("maps"), F.last("maps"), F.mode("maps")]
    chosen += [F.max_by("maps", "x"), F.min_by("maps", "x")]
    keys = [F.transform(maps, lambda x: x[1]).alias(f"r{n}") for n, maps in enumerate(chosen)]
    return df.groupBy("id").agg(*keys, F.first("maps")[0][1].alias("s"))


def _map_key_in_next_select(session, F):
    maps = F.concat(F.array(words(F)), F.array(words(F)))
    df = table(session).select(F.filter(maps, lambda x: x.isNotNull()).alias("maps"))
    return df.select(F.col("maps")[0][1].alias("r"))


def _index_in_map_functions(session, F):
    lists = F.create_map(F.lit("a"), F.array(F.lit(3), F.lit(4)))
    maps = F.create_map(F.lit("a"), words(F))
    same_lists = F.map_filter(lists, lambda k, v: v[1] > 3)
    same_maps = F.map_filter(maps, lambda k, v: v[1] == "uno")
    results = [
        F.map_zip_with(same_lists, lists, lambda k, v, v2: v[1])["a"],
        F.map_zip_with(lists, same_lists, lambda k, v, v2: v[0] + v2[0])["a"],
        F.map_zip_with(same_maps, maps, lambda k, v, v2: v[1])["a"],
        F.map_zip_with(maps, same_maps, lambda k, v, v2: v2[2])["a"],
        F.transform_values(same_maps, lambda k, v: v)["a"][1],
        F.transform(F.map_values(same_maps), lambda v: v[2])[0],
        F.aggregate(F.array(words(F)), words(F), lambda v, v2: v2, lambda v: v)[1],
    ]
    return table(session).select(*(result.alias(f"r{n}") for n, result in enumerate(results)))


QUERIES: t.Dict[str, t.Tuple[t.Callable, t.List[t.Tuple]]] = {
    "index_of_parameter": (_index_of_parameter, [([1, 3],)]),
    "where_on_position": (_where_on_position, [(1,)]),
    "position_in_sql_query": (_position_in_sql_query, [(6,)]),
    "position_in_filtered_percentiles": (_position_in_filtered_percentiles, [(4.0,)]),
    "position_in_percentiles_or_transformed": (_position_in_percentiles_or_transformed, [(4.0,)]),
    "map_key_after_aggregates": (_map_key_after_aggregates, [(1, *[["uno"]] * 5, "uno")]),
    "map_key_in_next_select": (_map_key_in_next_select, [("uno",)]),
    "index_in_map_functions": (
        _index_in_map_functions,
        [(4, 6, "uno", "dos", "uno", "dos", "uno")],
    ),
}


def _select(function: t.Callable) -> t.Callable:
    return lambda session, F: table(session).select(function(F).alias("r"))


CASES = [
    pytest.param(_select(function), [(expected,)], id=name)
    for name, (function, expected) in FUNCTIONS.items()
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
    sql = df.sql(dialect=dialect, optimize=False)
    assert rows(session._collect(sql)) == expected, sql
