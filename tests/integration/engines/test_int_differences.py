"""
What sqlframe/base/differences.py knows about the list functions, checked in the engines.

PySpark runs these cases too, so the expected values are what Spark returns. If a case fails because
DuckDB or Postgres returns the same now, its rule can go.
"""

from __future__ import annotations

import typing as t

import duckdb
import pytest
from pyspark.sql import SparkSession as PySparkSession
from sqlglot import exp
from sqlglot.schema import MappingSchema

from sqlframe.base.differences import (
    SQLGLOT_VERSION,
    get_difference,
    mark_positions_of_lambdas,
)
from sqlframe.base.transforms import ContainerTypeAnnotator
from sqlframe.duckdb import DuckDBSession
from sqlframe.postgres import PostgresSession
from tests.lambda_cases import Functions

pytest_plugins = ["tests.integration.fixtures"]

TYPES = {
    "id": "int",
    "a": "array<int>",
    "b": "array<int>",
    "e": "array<int>",
    "z": "array<int>",
    "n": "int",
    "v": "array<array<int>>",
}
# get_result() empties `z`, because Postgres can't create a DataFrame with an empty array.
ROW = (1, [30, 10, 20], [701, None], None, [7], None, [[10, 20], [30, 40], [50, 60]])

BOTH = ("duckdb", "postgres")
DUCKDB_VERSION = tuple(map(int, duckdb.__version__.split(".")[:3]))
DUCKDB_BEFORE_2 = ("duckdb",) if DUCKDB_VERSION < (2,) else ()
DUCKDB_FROM_2_0_1 = ("duckdb",) if DUCKDB_VERSION >= (2, 0, 1) else ()
FIVE = lambda F: F.array(F.lit(5))


def only(F, *engines: str):
    """Skip a case for the other engines, but not for PySpark."""
    if not isinstance(F.session, PySparkSession):
        if F.session.execution_dialect_name not in engines:
            pytest.skip("This case is for another engine")
    return F


def exists(F, arguments: str):
    if SQLGLOT_VERSION < (30, 32) and not isinstance(F.session, PySparkSession):
        pytest.skip("SQLGlot leaves the condition of exists() out before 30.32")
    return F.expr(f"exists({arguments})")


# (function, what Spark returns, the engines that return something else, a part of the reason)
DIFFERENT: t.Dict[str, t.Tuple[t.Callable, t.Any, t.Tuple[str, ...], str]] = {
    "slice": (lambda F: F.slice("a", 1, 1), [30], BOTH, "`slice`"),
    "arrays_overlap": (lambda F: F.arrays_overlap("b", FIVE(F)), None, BOTH, "`arrays_overlap`"),
    "array_position in NULL": (lambda F: F.array_position("e", 5), None, BOTH, "0 instead of NULL"),
    "array_position of NULL": (
        lambda F: F.array_position("b", F.col("n")),
        None,
        BOTH,
        "the value is NULL",
    ),
    "order of arrays": (
        lambda F: F.col("b") < F.array(F.lit(701), F.lit(5)),
        True,
        BOTH,
        "in another order",
    ),
    "array as text": (lambda F: F.col("b").cast("string"), "[701, null]", BOTH, "as text"),
    "exists": (lambda F: exists(F, "b, x -> x = 5"), None, BOTH, "`exists`"),
    "split with a limit": (
        lambda F: F.split(F.lit("a,b,c"), ",", 2),
        ["a", "b,c"],
        BOTH,
        "the limit of `split`",
    ),
    "split by nothing": (
        lambda F: F.split(F.lit("a,b"), ",?"),
        ["a", "", "b", ""],
        BOTH,
        "an empty text",
    ),
    "concat_ws of an array": (
        lambda F: F.concat_ws("-", F.array(F.lit("a"), F.lit("b"))),
        "a-b",
        ("postgres", *DUCKDB_BEFORE_2),
        "`concat_ws`",
    ),
    "collect_list": (lambda F: F.size(F.collect_list("n")), 0, BOTH, "`collect_list`"),
    "collect_set": (lambda F: F.size(F.collect_set("n")), 0, BOTH, "`collect_list`"),
    "collect_list in SQL": (
        lambda F: F.expr("collect_list(n)"),
        [],
        BOTH,
        "NULL instead of an empty array",
    ),
    "array_remove of NULL": (
        lambda F: F.array_remove("a", F.col("n")),
        None,
        BOTH,
        "`array_remove`",
    ),
    "concat with NULL": (lambda F: F.concat("a", "e"), None, ("postgres",), "`concat`"),
    "element_at from the end": (
        lambda F: F.element_at("a", -1),
        20,
        ("postgres",),
        "a position below 0",
    ),
    "position in slice": (
        lambda F: F.slice("a", 1, 2)[1],
        10,
        ("postgres",),
        "another dimension",
    ),
    "array_contains of NULL": (
        lambda F: only(F, "postgres").array_contains("z", F.col("n")),
        None,
        ("postgres",),
        "the value is NULL",
    ),
    "element_at from the end in SQL": (
        lambda F: F.expr("element_at(a, -1)"),
        20,
        ("postgres",),
        "a position below 0",
    ),
    "array_contains in SQL": (
        lambda F: only(F, "postgres").expr("array_contains(e, 5)"),
        None,
        ("postgres",),
        "`array_contains`",
    ),
    "filter in SQL": (
        lambda F: F.expr("filter(e, x -> x = 5)"),
        None,
        ("postgres",),
        "`filter`",
    ),
    "sequence in SQL": (
        lambda F: F.expr("sequence(1, 1)"),
        [1],
        ("postgres",),
        "`sequence` returns rows",
    ),
    "size of an empty array": (
        lambda F: F.size("z"),
        0,
        ("postgres",) if SQLGLOT_VERSION < (30, 33) else (),
        "`size`",
    ),
    "array in array": (lambda F: F.col("v")[0].isNull(), False, ("postgres",), "is NULL"),
    "array_max of arrays": (
        lambda F: only(F, "postgres").array_max("v"),
        [50, 60],
        ("postgres",),
        "all elements",
    ),
    "position in transform": (
        lambda F: F.transform("a", lambda v, i: i),
        [0, 1, 2],
        ("duckdb",),
        "from 1 instead of 0",
    ),
    "position in filter": (
        lambda F: F.filter("a", lambda v, i: i > 1),
        [20],
        ("duckdb",),
        "from 1 instead of 0",
    ),
    "aggregate": (
        lambda F: F.aggregate("a", F.lit(5), lambda x, y: x + y),
        65,
        ("duckdb",),
        "initial value",
    ),
    "aggregate with finish": (
        lambda F: F.aggregate("a", F.lit(0), lambda x, y: x + y, lambda x: x * 2),
        120,
        ("duckdb",),
        "finish function",
    ),
    "array_sort with comparator": (
        lambda F: F.array_sort("a", lambda x, y: y - x),
        [30, 20, 10],
        ("duckdb",),
        "comparator",
    ),
    "sequence that counts down": (
        lambda F: F.sequence(F.lit(3), F.lit(1)),
        [3, 2, 1],
        ("duckdb",),
        "count down",
    ),
    "array_prepend to NULL": (
        lambda F: F.array_prepend("e", 7),
        None,
        ("duckdb",),
        "`array_prepend`",
    ),
    "flatten with NULL": (
        lambda F: F.flatten(F.array("a", "e")),
        None,
        ("duckdb",),
        "`flatten`",
    ),
    "array_contains": (lambda F: F.array_contains("b", 5), None, ("duckdb",), "`array_contains`"),
    "array_max": (lambda F: F.array_max("b"), 701, ("duckdb",), "`array_max`"),
    "array_contains of NULL in an empty array": (
        lambda F: F.array_contains(F.array_compact("z"), F.col("n")),
        None,
        DUCKDB_FROM_2_0_1,
        "the value is NULL",
    ),
    "arrays_zip": (
        lambda F: F.size(F.arrays_zip("z", "z")),
        0,
        ("duckdb",),
        "`arrays_zip`",
    ),
    "split into characters": (
        lambda F: F.split(F.lit(""), ""),
        [""],
        DUCKDB_FROM_2_0_1,
        "`split`",
    ),
    "regexp_extract_all": (
        lambda F: F.regexp_extract_all(F.lit("a"), F.lit("(a)(b)?"), 2),
        [""],
        ("duckdb",),
        "`regexp_extract_all`",
    ),
    "json_object_keys": (
        lambda F: F.json_object_keys(F.lit("[1]")),
        None,
        ("duckdb",),
        "`json_object_keys`",
    ),
    "json_array_length": (
        lambda F: only(F, "duckdb").expr("json_array_length('{}')"),
        None,
        ("duckdb",),
        "`json_array_length`",
    ),
    "get_json_object of an array": (
        lambda F: only(F, "duckdb").get_json_object(F.lit('{"a": [5, 6]}'), "$.a[*]"),
        "[5,6]",
        ("duckdb",),
        "`get_json_object`",
    ),
    "map_concat with NULL": (
        lambda F: only(F, "duckdb").expr("map_concat(map(1, 2), CAST(NULL AS MAP<INT, INT>))"),
        None,
        ("duckdb",),
        "`map_concat`",
    ),
    "array_insert after the end": (
        lambda F: only(F, "duckdb").expr("array_insert(z, 2, 7)"),
        [None, 7],
        ("duckdb",),
        "`array_insert`",
    ),
    "LATERAL VIEW OUTER": (
        lambda F: only(F, "duckdb").expr(
            "(SELECT count(*) FROM (SELECT 1) "
            "LATERAL VIEW OUTER explode(filter(array(1), x -> x > 1)) v AS e)"
        ),
        1,
        ("duckdb",) if SQLGLOT_VERSION < (30, 32) else (),
        "`LATERAL VIEW OUTER`",
    ),
    "sort_array in SQL": (
        lambda F: only(F, "duckdb").expr("sort_array(b)"),
        [None, 701],
        ("duckdb",) if SQLGLOT_VERSION < (30, 25) else (),
        "`sort_array`",
    ),
    "sort_array of arrays": (
        lambda F: F.sort_array(F.array(F.array(F.lit(5), F.lit(1)), F.array(F.lit(5), F.col("n")))),
        [[5, None], [5, 1]],
        ("duckdb",),
        "in another order",
    ),
    "array_join": (
        lambda F: F.array_join(F.array(F.lit(None).cast("string")), ","),
        "",
        ("duckdb",),
        "`array_join`",
    ),
    "array_distinct": (
        lambda F: F.array_distinct(F.array(F.lit(5), F.lit(10), F.lit(5))),
        [5, 10],
        ("duckdb",),
        "`array_distinct`",
    ),
    "size of array_distinct in SQL": (
        lambda F: only(F, "duckdb").expr("size(array_distinct(b))"),
        2,
        ("duckdb",),
        "leaves out NULL",
    ),
    "array_union": (
        lambda F: F.array_union("b", FIVE(F)),
        [701, None, 5],
        ("duckdb",),
        "`array_union`",
    ),
    "array_except": (
        lambda F: F.array_except("b", FIVE(F)),
        [701, None],
        ("duckdb",),
        "`array_except`",
    ),
    "array_intersect": (
        lambda F: F.array_intersect("b", "b"),
        [701, None],
        ("duckdb",),
        "`array_intersect`",
    ),
}
# DuckDB and Postgres return the same as Spark for these.
SAME: t.Dict[str, t.Tuple[t.Callable, t.Any]] = {
    "position in lookup": (lambda F: F.transform("a", lambda v, i: F.col("a")[i]), [30, 10, 20]),
    "unused position": (lambda F: F.transform("a", lambda v, i: v), [30, 10, 20]),
    "array_position without NULL": (
        lambda F: F.coalesce(F.array_position("a", 20), F.lit(0)),
        3,
    ),
    "array_remove": (lambda F: F.array_remove(F.array(F.lit(5), F.lit(10)), 10), [5]),
    "array_append": (lambda F: F.array_append("a", 7), [30, 10, 20, 7]),
    "concat": (lambda F: F.concat(FIVE(F), FIVE(F)), [5, 5]),
    "concat_ws": (lambda F: F.concat_ws("-", F.lit("a"), F.lit("b")), "a-b"),
    "split": (lambda F: F.split(F.lit("a,b"), ",", -1), ["a", "b"]),
    "exists without NULL": (lambda F: exists(F, "array(1, 2), x -> x = 5"), False),
    "exists with coalesce": (
        lambda F: exists(F, "coalesce(b, array(1)), x -> coalesce(x, 0) = 5"),
        False,
    ),
    "arrays_zip with an element": (lambda F: F.size(F.arrays_zip("z", FIVE(F))), 1),
    "array_contains of NULL with an element": (
        lambda F: F.array_contains(FIVE(F), F.col("n")),
        None,
    ),
    "regexp_extract_all": (
        lambda F: F.regexp_extract_all(F.lit("a1b"), F.lit("([a-z])([0-9])"), 2),
        ["1"],
    ),
    "array_insert": (
        lambda F: only(F, "duckdb").expr("array_insert(a, 1, 7)"),
        [7, 30, 10, 20],
    ),
    "element_at": (lambda F: F.element_at("a", 3), 20),
    "element of array in array": (lambda F: F.col("v")[1][0], 30),
    "sequence": (lambda F: F.sequence(F.lit(1), F.lit(3)), [1, 2, 3]),
    "array_max without NULL": (lambda F: F.array_max(F.array_compact("b")), 701),
    "array_contains without NULL": (lambda F: F.array_contains(F.array_compact("b"), 5), False),
    "sorted array_distinct": (
        lambda F: F.sort_array(F.array_distinct(F.array(F.lit(5), F.lit(10), F.lit(5)))),
        [5, 10],
    ),
}
# (condition, whether Spark selects the row, the engines that do the opposite)
CONDITIONS: t.Dict[str, t.Tuple[t.Callable, bool, t.Tuple[str, ...]]] = {
    "false or NULL": (
        lambda F: F.array_contains("b", 5) | F.arrays_overlap("b", FIVE(F)),
        False,
        (),
    ),
    "not NULL": (lambda F: ~F.array_contains("b", 5), False, ("duckdb",)),
    "not coalesce": (
        lambda F: ~F.coalesce(F.array_contains("b", 5), F.lit(False)),
        True,
        (),
    ),
    "exists": (lambda F: exists(F, "b, x -> x = 5"), False, ()),
    "not exists": (lambda F: ~exists(F, "b, x -> x = 5"), False, BOTH),
    "not coalesce exists": (
        lambda F: ~F.coalesce(exists(F, "b, x -> x = 5"), F.lit(False)),
        True,
        (),
    ),
    "not exists in NULL": (lambda F: ~exists(F, "e, x -> x IS NULL"), False, ("postgres",)),
    "one pair": (lambda F: F.size(F.arrays_zip("z", "z")) == 1, False, ("duckdb",)),
    "two pairs": (lambda F: F.size(F.arrays_zip("z", "z")) > 1, False, ()),
    "no keys": (
        lambda F: F.size(F.json_object_keys(F.lit("[1]"))) == 0,
        False,
        ("duckdb",),
    ),
    "one key": (lambda F: F.size(F.json_object_keys(F.lit("[1]"))) == 1, False, ()),
    "size on the right": (
        lambda F: F.lit(1) > F.size(F.json_object_keys(F.lit("[1]"))),
        False,
        ("duckdb",),
    ),
    "empty match": (
        lambda F: F.regexp_extract_all(F.lit("a"), F.lit("(a)(b)?"), 2)[0] == "",
        True,
        ("duckdb",),
    ),
    "another match": (
        lambda F: F.regexp_extract_all(F.lit("a"), F.lit("(a)(b)?"), 2)[0] == "b",
        False,
        (),
    ),
    "position above 0": (lambda F: F.array_position("e", 5) > 0, False, ()),
    "position of 0": (lambda F: F.array_position("e", 5) == 0, False, BOTH),
}


def get_result(session, value, condition=None):
    names, types = zip(*TYPES.items())
    df = session.createDataFrame([ROW], ", ".join(f"{n} {x}" for n, x in zip(names, types)))
    df = df.withColumn("z", Functions(session).array_remove("z", 7))
    df = df if condition is None else df.where(condition)
    try:
        return [row[0] for row in df.select(value.alias("r")).collect()]
    except duckdb.Error:
        if DUCKDB_VERSION >= (2,) and SQLGLOT_VERSION >= (30, 41):
            raise
        pytest.skip("DuckDB raises an error for this function with an older version")


def get_differences(session, value, is_condition: bool = False) -> t.List[str]:
    """Get the differences that are known for a column or for the query of a DataFrame."""
    expression = value.expression.unalias().copy()
    for column in expression.find_all(exp.Column):
        if column.name in TYPES:
            column.type = exp.DataType.build(TYPES[column.name], dialect="spark")
    annotator = ContainerTypeAnnotator(schema=MappingSchema(), overwrite_types=False)
    expression = annotator.annotate(expression)
    if session._is_duckdb:
        mark_positions_of_lambdas(expression)
    condition = expression if is_condition else None
    differences = (get_difference(node, session, condition) for node in expression.walk())
    return [difference for difference in differences if difference]


def check_query(session, df, expected, engines) -> None:
    result = [tuple(row) for row in df.collect()]
    is_different = session.__class__ is not PySparkSession and (
        session.execution_dialect_name in engines
    )
    assert (result != expected) == is_different
    if session.__class__ is not PySparkSession:
        assert bool(get_differences(session, df)) == is_different


@pytest.fixture
def session(get_engine_session_and_spark):
    session = get_engine_session_and_spark()
    if not isinstance(session, (PySparkSession, DuckDBSession, PostgresSession)):
        pytest.skip("Only the functions of DuckDB and Postgres are known")
    return session


@pytest.mark.parametrize("function, expected, engines, reason", DIFFERENT.values(), ids=DIFFERENT)
def test_function_with_another_result(session, function, expected, engines, reason):
    value = function(Functions(session))
    result = get_result(session, value)

    if isinstance(session, PySparkSession):
        assert result == [expected]
    elif session.execution_dialect_name in engines:
        assert result != [expected]
        assert reason in " ".join(get_differences(session, value))
    else:
        assert result == [expected]
        assert get_differences(session, value) == []


@pytest.mark.parametrize("function, expected", SAME.values(), ids=SAME)
def test_function_with_the_same_result(session, function, expected):
    value = function(Functions(session))

    assert get_result(session, value) == [expected]
    if not isinstance(session, PySparkSession):
        assert get_differences(session, value) == []


@pytest.mark.parametrize("position, expected", [(1, "a"), (2, "b,c"), (3, None)])
def test_element_of_split_with_a_limit(session, position, expected):
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres can't look up an element in the result of a function")
    F = Functions(session)
    value = F.try_element_at(F.split(F.lit("a,b,c"), ",", 2), F.lit(position))
    result = get_result(session, value)

    if isinstance(session, PySparkSession):
        assert result == [expected]
    else:
        assert bool(get_differences(session, value)) == (result != [expected])


@pytest.mark.parametrize(
    "rows, get_value, expected, engines",
    [
        ([None, 5], lambda F: F.collect_list("n"), [5], BOTH),
        ([None, 5], lambda F: F.collect_list(F.coalesce("n", F.lit(5))), [5, 5], ()),
        ([5, 5], lambda F: F.collect_list(F.lit(1)), [1, 1], ()),
        ([None], lambda F: F.expr("collect_list(n)"), [], BOTH),
        ([5], lambda F: F.expr("collect_list(1) FILTER (WHERE n > 5)"), [], BOTH),
    ],
)
def test_collect_list_of_groups(session, rows, get_value, expected, engines):
    df = session.createDataFrame([(1, n) for n in rows], "id int, n int")
    df = df.groupBy("id").agg(get_value(Functions(session)).alias("r"))
    check_query(session, df, [(1, expected)], engines)


def test_collect_list_after_a_filter(session):
    F = Functions(session)
    df = session.createDataFrame([(1, None), (1, 5)], "id int, n int")
    df = df.where(F.col("n").isNotNull() & (F.col("id") > 0))
    df = df.groupBy("id").agg(F.collect_list("n").alias("r"))
    check_query(session, df, [(1, [5])], ())


def test_collect_list_of_no_rows(session):
    F = Functions(session)
    df = session.createDataFrame([(1,)], "id int").where(F.col("id") > 1)
    check_query(session, df.agg(F.collect_list(F.lit(1)).alias("r")), [([],)], BOTH)


@pytest.mark.parametrize(
    "get_result, expected",
    [
        (lambda df, F: df.select(F.max("a")), [5, 1]),
        (lambda df, F: df.select(F.min("a")), [5, None]),
        (lambda df, F: df.orderBy("a").limit(1).select("a"), [5, None]),
    ],
)
def test_order_of_arrays(session, get_result, expected):
    df = session.createDataFrame([([5, None],), ([5, 1],)], "a array<int>")
    check_query(session, get_result(df, Functions(session)), [(expected,)], BOTH)


@pytest.mark.parametrize("condition, expected, engines", CONDITIONS.values(), ids=CONDITIONS)
def test_condition(session, condition, expected, engines):
    F = Functions(session)
    is_selected = get_result(session, F.col("id"), condition(F)) == [1]

    if isinstance(session, PySparkSession):
        assert is_selected == expected
    else:
        is_different = session.execution_dialect_name in engines
        assert is_selected == (expected != is_different)
        assert bool(get_differences(session, condition(F), is_condition=True)) == is_different
