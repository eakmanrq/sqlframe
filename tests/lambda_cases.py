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

    def __init__(self, session, request: t.Optional[pytest.FixtureRequest] = None):
        self.session = session
        self.request = request

    def __getattr__(self, name: str) -> t.Callable:
        try:
            return get_func_from_session(name, self.session, fallback=False)
        except AttributeError:
            pytest.skip(f"{type(self.session).__module__} does not support {name}")

    def expect_failure(self, reason: str) -> None:
        # A mark on the parameter itself would remove the case from `make local-test`.
        assert self.request
        self.request.node.add_marker(pytest.mark.xfail(reason=reason, strict=True))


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


def words(F):
    return F.create_map(F.lit(1), F.lit("uno"), F.lit(2), F.lit("dos"))


# The parameters x, y, k, v and v2 are also columns of both sources.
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
    # In `x -> {'f': x}`, DuckDB before 2.0.1 reads the column `x`.
    "struct": (lambda F: F.transform("a", lambda x: F.struct(x.alias("f"))), [(1,), (2,)]),
    # The exported SQL reads local data from a table that is called a1.
    "struct_and_table_alias": (
        lambda F: F.transform("a", lambda a1: F.struct(a1.alias("f"))),
        [(1,), (2,)],
    ),
    "struct_of_two_lambdas": (
        lambda F: F.transform(
            "a", lambda x: F.transform("b", lambda y: F.struct(x.alias("f"), y.alias("g")))
        ),
        [[(1, 6), (1, 5)], [(2, 6), (2, 5)]],
    ),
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
    # A whole number is a position in an array, which some engines count from 1, or a map's key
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

# BigQuery and Snowflake ignore the comparator.
NOT_SUPPORTED = {"array_sort": ["bigquery", "snowflake"]}

# Cases that fail for a reason other than the names
KNOWN_FAILURES = {
    "duckdb": {
        "array_sort": "The comparator is ignored",
        "transform_position": "Positions start at 1",
        "aggregate_finish": "The finish function is ignored",
    }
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


def _parameters_named_like_joined_dataframes(session, F):
    # Both names stand for the join here. The optimizer drops one of two conditions that are equal.
    left = session.createDataFrame([(1, [2, 1])], ["id", "a"]).alias("p")
    right = session.createDataFrame([(1, 10)], ["k", "z"]).alias("q")
    df = left.join(right, F.col("p.id") == F.col("q.k")).select("a")
    return df.select(
        F.aggregate("a", zero(F), lambda p, q: F.when((p > 1) & (q > 1), p).otherwise(p + q)).alias(
            "r"
        )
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


def _struct_before_join(session, F):
    left = session.createDataFrame([(1, [1, 2])], ["id", "a"])
    left = left.select("id", F.transform("a", lambda x: F.struct(x.alias("f"))).alias("r"))
    right = session.createDataFrame([(1, 10)], ["k", "x"])
    return left.join(right, F.col("id") == F.col("k")).select("r")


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
    "nested_helper": (_nested_helper, [([[201, 202], [103]],)]),
    "index_of_parameter": (_index_of_parameter, [([1, 3],)]),
    "same_select_alias": (_same_select_alias, [(10, [2, 3], 5)]),
    "where_on_renamed_column": (_where_on_renamed_column, [(1,)]),
    "group_and_order": (_group_and_order, [(2, 2)]),
    "with_column": (_with_column, [(1, [11, 12])]),
    "join_condition": (_join_condition, [(2, 20)]),
    "parameters_named_like_dataframes": (_parameters_named_like_dataframes, [(12, [11, 12])]),
    "parameters_named_like_joined_dataframes": (
        _parameters_named_like_joined_dataframes,
        [(3,)],
    ),
    "reserved_name": (_reserved_name, [([2, 3], [11, 12])]),
    "struct_field": (_struct_field, [([102],)]),
    "struct_before_join": (_struct_before_join, [([(1,), (2,)],)]),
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


def _select(name: str, source: t.Callable, function: t.Callable) -> t.Callable:
    def build(session, F):
        engine = getattr(session, "execution_dialect_name", "pyspark")
        if engine in NOT_SUPPORTED.get(name, []):
            pytest.skip(f"{engine} does not support {name}")
        if reason := KNOWN_FAILURES.get(engine, {}).get(name):
            F.expect_failure(reason)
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
