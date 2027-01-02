"""
What sqlframe/base/differences.py knows about functions and operators, checked in the engines.

PySpark runs these cases too, so the expected values are what Spark returns. If a case fails because
DuckDB or Postgres returns the same now, its rule can go.
"""

from __future__ import annotations

import datetime
import re
import typing as t

import duckdb
import pytest
import sqlglot
from pyspark.sql import SparkSession as PySparkSession
from sqlglot import exp
from sqlglot.optimizer.qualify import qualify
from sqlglot.schema import MappingSchema

from sqlframe.base.differences import (
    SQLGLOT_VERSION,
    _is_double,
    _is_integer_result,
    get_difference,
    get_unverified_function_difference,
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
    "d": "double",
    "s": "string",
    "k": "decimal(10, 2)",
}
# get_result() empties `z`, because Postgres can't create a DataFrame with an empty array, and adds
# `k`, because SQLFrame's createDataFrame() can't read a type with a comma.
ROW = (1, [30, 10, 20], [701, None], None, [7], None, [[10, 20], [30, 40], [50, 60]], 2.7, "2.7")

BOTH = ("duckdb", "postgres")
DUCKDB_VERSION = tuple(map(int, duckdb.__version__.split(".")[:3]))
DUCKDB_BEFORE_2 = ("duckdb",) if DUCKDB_VERSION < (2,) else ()
DUCKDB_FROM_2_0_1 = ("duckdb",) if DUCKDB_VERSION >= (2, 0, 1) else ()
# Some versions of SQLGlot write a check for lengths below 0.
CHECKS_LENGTH = "negative_length_returns_empty" in sqlglot.parse_one("left(s, 1)", "spark").args
FIVE = lambda F: F.array(F.lit(5))
ZERO = lambda F: F.col("id") - 1
JANUARY_5 = lambda F: F.lit("2024-01-05").cast("date")
DAYS = lambda F: F.datediff(F.lit("2024-01-12").cast("date"), JANUARY_5(F))
# 1.7 seconds after midnight
TIME = lambda F: F.lit("2024-01-05 00:00:01.7").cast("timestamp")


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
    "arrays in between": (
        lambda F: F.col("b").between(F.array(F.lit(701), F.lit(5)), F.array(F.lit(702))),
        False,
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
    "initcap": (lambda F: F.initcap(F.lit("a  b")), "A  B", ("duckdb",), "`initcap`"),
    "initcap with underscore": (
        lambda F: only(F, "postgres").initcap(F.lit("a_b")),
        "A_b",
        ("postgres",),
        "`initcap`",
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
    "regexp_extract_all with a pattern in a column": (
        lambda F: F.regexp_extract_all(F.lit("2\r7"), F.col("s"), 0),
        [],
        ("duckdb",),
        "in a pattern",
    ),
    "split with a pattern in a column": (
        lambda F: F.split(F.lit("2\r72.7"), F.col("s")),
        ["2\r7", ""],
        BOTH,
        "pattern",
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
    "structs with other fields": (
        lambda F: only(F, "duckdb").struct("id") == F.struct(F.col("id").alias("x")),
        True,
        ("duckdb",),
        "names of their fields",
    ),
    "structs with other fields in a list": (
        lambda F: only(F, "duckdb").struct("id").isin(F.struct(F.col("id").alias("x"))),
        True,
        ("duckdb",),
        "names of their fields",
    ),
    "structs with other fields in nullif": (
        lambda F: only(F, "duckdb").nullif(F.struct("id"), F.struct(F.col("id").alias("x"))),
        None,
        ("duckdb",),
        "names of their fields",
    ),
    "structs with other fields in arrays": (
        lambda F: (
            only(F, "duckdb").array(F.struct("id")) == F.array(F.struct(F.col("id").alias("x")))
        ),
        True,
        ("duckdb",),
        "names of their fields",
    ),
    "order of structs": (
        lambda F: only(F, "duckdb").struct("n") < F.struct(F.col("id").alias("n")),
        True,
        ("duckdb",),
        "in another order",
    ),
    "order of structs with other fields": (
        lambda F: only(F, "duckdb").struct("n") < F.struct("id"),
        True,
        ("duckdb",),
        "the names of their fields",
    ),
    "greatest struct": (
        lambda F: (
            only(F, "duckdb")
            .greatest(F.struct("n"), F.struct(F.col("id").alias("n")))
            .getField("n")
        ),
        1,
        ("duckdb",),
        "in another order",
    ),
    "array_max of structs": (
        lambda F: (
            only(F, "duckdb")
            .array_max(F.array(F.struct("n"), F.struct(F.col("id").alias("n"))))
            .getField("n")
        ),
        1,
        ("duckdb",),
        "in another order",
    ),
    "order of rows in SQL": (lambda F: F.expr("(id, n) < (1, 5)"), True, BOTH, "field"),
    "rows in SQL": (
        lambda F: only(F, "postgres").expr("(id, n) = (id, n)"),
        True,
        ("postgres",),
        "is NULL",
    ),
    "row that isn't the same in SQL": (
        lambda F: only(F, "postgres").expr("(id, n) != (1, 5)"),
        True,
        ("postgres",),
        "is NULL",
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
    "double as int": (lambda F: F.col("d").cast("int"), 2, BOTH, "rounds a fraction"),
    "decimal as bigint": (lambda F: F.col("k").cast("bigint"), 5, BOTH, "rounds a fraction"),
    "quotient as int": (lambda F: (F.lit(5) / F.lit(3)).cast("int"), 1, BOTH, "rounds a fraction"),
    "doubles as ints": (
        lambda F: F.array("d", "d").cast("array<int>"),
        [2, 2],
        BOTH,
        "rounds a fraction",
    ),
    "map of doubles as ints": (
        lambda F: only(F, "duckdb").create_map(F.lit("x"), F.col("d")).cast("map<string,int>")["x"],
        2,
        ("duckdb",),
        "rounds a fraction",
    ),
    "field of a struct as int": (
        lambda F: only(F, "duckdb").struct(F.col("d").alias("x")).cast("struct<x:int>")["x"],
        2,
        ("duckdb",),
        "rounds a fraction",
    ),
    "int in round in SQL": (
        lambda F: F.expr("round(int(d), 1)"),
        2,
        BOTH,
        "rounds a fraction",
    ),
    "round of a double in SQL": (
        lambda F: F.expr("round(d - 0.2)"),
        3.0,
        ("postgres",),
        "to the even number",
    ),
    "cast of round in SQL": (
        lambda F: F.expr("CAST(round(d - 0.2) AS INT)"),
        3,
        ("postgres",),
        "to the even number",
    ),
    "text as int": (
        lambda F: only(F, "duckdb").col("s").cast("int"),
        2,
        ("duckdb",),
        "rounds a fraction",
    ),
    "text with underscore as int on Postgres": (
        lambda F: only(F, "postgres").lit("1_000").cast("int"),
        None,
        ("postgres",),
        "1_000",
    ),
    "text with hex as int on Postgres": (
        lambda F: only(F, "postgres").lit("0x10").cast("int"),
        None,
        ("postgres",),
        "0x10",
    ),
    "text with underscore as double on DuckDB": (
        lambda F: only(F, "duckdb").lit("1_000").cast("double"),
        None,
        ("duckdb",),
        "1_000",
    ),
    "text with hex as double on Postgres": (
        lambda F: only(F, "postgres").lit("0x10").cast("double"),
        None,
        ("postgres",),
        "0x10",
    ),
    "text with underscore as decimal": (
        lambda F: F.lit("1_000").cast("decimal(10, 2)"),
        None,
        BOTH,
        "1_000",
    ),
    "text compared with an int": (
        lambda F: only(F, "duckdb").col("s") == 3,
        False,
        ("duckdb",),
        "is rounded",
    ),
    "text compared with a decimal": (
        lambda F: only(F, "duckdb").lit("2.74") == 2.7,
        False,
        ("duckdb",),
        "is rounded",
    ),
    "float compared with a number": (
        lambda F: only(F, "duckdb").col("s").cast("float") == 2.7,
        False,
        ("duckdb",),
        "`float`",
    ),
    "float compared with a decimal": (
        lambda F: only(F, "duckdb").col("k") > F.col("k").cast("float"),
        True,
        ("duckdb",),
        "`float`",
    ),
    "text in ints": (
        lambda F: only(F, "duckdb").col("s").isin(1, 3),
        False,
        ("duckdb",),
        "is rounded",
    ),
    "text in nullif with an int": (
        lambda F: only(F, "duckdb").nullif(F.col("s"), F.lit(3)),
        "2.7",
        ("duckdb",),
        "is rounded",
    ),
    "text in a case with an int in SQL": (
        lambda F: only(F, "duckdb").expr("CASE s WHEN 3 THEN 1 ELSE 0 END"),
        0,
        ("duckdb",),
        "is rounded",
    ),
    "int as tinyint": (
        lambda F: only(F, "postgres").lit(300).cast("tinyint"),
        44,
        ("postgres",),
        "`tinyint`",
    ),
    "int as smallint in SQL": (
        lambda F: only(F, "duckdb").expr("CAST(id * 40000 AS SMALLINT)"),
        -25536,
        ("duckdb",),
        "too large",
    ),
    "quotient of days as int": (lambda F: (DAYS(F) / 4).cast("int"), 1, BOTH, "rounds a fraction"),
    "double as decimal": (
        lambda F: F.col("d").cast("decimal").cast("string"),
        "3",
        BOTH,
        "`decimal(10, 0)`",
    ),
    "bigint as decimal": (
        lambda F: F.lit(12345678901).cast("bigint").cast("decimal"),
        None,
        BOTH,
        "`decimal(10, 0)`",
    ),
    "double as decimal(10, 2)": (
        lambda F: only(F, "duckdb").lit(1.005).cast("double").cast("decimal(10, 2)").cast("string"),
        "1.01",
        ("duckdb",),
        "last digit",
    ),
    "double as decimal(10, 2) on Postgres": (
        lambda F: (
            only(F, "postgres")
            .lit(0.8049999999999999)
            .cast("double")
            .cast("decimal(10, 2)")
            .cast("string")
        ),
        "0.80",
        ("postgres",),
        "last digit",
    ),
    "double as text": (
        lambda F: F.lit(1e7).cast("double").cast("string"),
        "1.0E7",
        BOTH,
        "as text",
    ),
    "double in concat": (
        lambda F: F.concat(F.lit(1e7).cast("double"), F.lit("%")),
        "1.0E7%",
        BOTH,
        "as text",
    ),
    "double in || in SQL": (
        lambda F: F.expr("(d * 1e7) || '%'"),
        "2.7E7%",
        BOTH,
        "as text",
    ),
    "doubles in array_join": (
        lambda F: only(F, "postgres").array_join(F.array(F.col("d") * 1e7), ","),
        "2.7E7",
        ("postgres",),
        "as text",
    ),
    "signums in array_join": (
        lambda F: only(F, "postgres").array_join(F.array(F.signum("d")), ","),
        "1.0",
        ("postgres",),
        "as text",
    ),
    "decimal and double as text": (
        lambda F: F.greatest("k", F.col("d") * 1e7).cast("string"),
        "2.7E7",
        BOTH,
        "as text",
    ),
    "decimal and constant as text": (
        lambda F: (F.col("k") + 1.5).cast("string"),
        "7.2",
        BOTH,
        "as text",
    ),
    "decimal or int as text": (
        lambda F: only(F, "postgres").greatest("k", F.lit(6)).cast("string"),
        "6.00",
        ("postgres",),
        "digits",
    ),
    "decimal or int in concat": (
        lambda F: only(F, "postgres").concat(
            F.when(F.col("id") > 1, F.col("k")).otherwise(F.lit(0)) * 2, F.lit("%")
        ),
        "0.00%",
        ("postgres",),
        "digits",
    ),
    "quotient of days as text": (
        lambda F: (DAYS(only(F, "postgres")) / 7).cast("string"),
        "1.0",
        ("postgres",),
        "as text",
    ),
    "decimal in texts": (lambda F: F.col("k").isin("5.7"), False, BOTH, "as text"),
    "double in texts": (lambda F: F.round("d").isin("3"), False, BOTH, "as text"),
    "ceil as text": (
        lambda F: only(F, "duckdb").ceil("d").cast("string"),
        "3",
        ("duckdb",),
        "as text",
    ),
    "absolute value of ceil as text": (
        lambda F: only(F, "duckdb").abs(F.ceil("d")).cast("string"),
        "3",
        ("duckdb",),
        "as text",
    ),
    "floor in concat": (
        lambda F: only(F, "duckdb").concat(F.floor("id"), F.lit("%")),
        "1%",
        ("duckdb",),
        "as text",
    ),
    "signum as text": (lambda F: F.signum("d").cast("string"), "1.0", BOTH, "as text"),
    "boolean in concat_ws": (
        lambda F: only(F, "postgres").concat_ws("-", F.col("id") == 1, F.lit("%")),
        "true-%",
        ("postgres",),
        "`t` instead of `true`",
    ),
    "timestamp as text": (
        lambda F: F.lit("2024-01-05 01:02:03").cast("timestamp").cast("string"),
        "2024-01-05 01:02:03",
        BOTH,
        "as text",
    ),
    "binary as text": (
        lambda F: F.expr("CAST(X'C3A9' AS STRING)"),
        "é",
        BOTH,
        "as text",
    ),
    "text as varchar(2)": (
        lambda F: only(F, "postgres").col("s").cast("varchar(2)"),
        "2.7",
        ("postgres",),
        "a longer text",
    ),
    "unix_timestamp": (
        lambda F: F.unix_timestamp(TIME(F)) - F.unix_timestamp(JANUARY_5(F)),
        1,
        BOTH,
        "rounds a fraction",
    ),
    "second as int": (
        lambda F: F.second(TIME(F)).cast("int"),
        1,
        ("postgres",),
        "rounds a fraction",
    ),
    "second as int in SQL": (
        lambda F: F.expr(
            "CAST(extract(SECOND FROM CAST('2024-01-05 00:00:01.7' AS TIMESTAMP)) AS INT)"
        ),
        1,
        ("postgres",),
        "rounds a fraction",
    ),
    "text as date": (
        lambda F: F.lit("2024/01/05").cast("date"),
        None,
        BOTH,
        "`2024/01/05`",
    ),
    "text as timestamp": (
        lambda F: F.lit("2024/01/05").cast("timestamp"),
        None,
        BOTH,
        "`2024/01/05`",
    ),
    "to_date": (lambda F: F.to_date(F.lit("2024/01/05")), None, BOTH, "`2024/01/05`"),
    "text compared with a date": (
        lambda F: F.lit(datetime.date(2024, 1, 5)) == "2024/01/05",
        None,
        BOTH,
        "`2024/01/05`",
    ),
    "text as boolean": (
        lambda F: only(F, "postgres").lit("on").cast("boolean"),
        None,
        ("postgres",),
        "`on`",
    ),
    "substring from 0": (lambda F: F.substring("s", 0, 2), "2.", BOTH, "`substring`"),
    "substring from a column": (
        lambda F: F.col("s").substr(ZERO(F), F.lit(2)),
        "2.",
        BOTH,
        "`substring`",
    ),
    "substring from the end": (
        lambda F: F.substring("s", -2, 2),
        ".7",
        ("postgres",),
        "`substring`",
    ),
    "substring with a length below 0": (
        lambda F: only(F, "duckdb").substring("s", 2, -1),
        "",
        ("duckdb",),
        "`substring`",
    ),
    "substring in SQL": (
        lambda F: F.expr("substring(s, 0, 2)"),
        "2.",
        BOTH if SQLGLOT_VERSION < (30, 31) else ("postgres",),
        "`substring`",
    ),
    "substring from the end in SQL": (
        lambda F: F.expr("substring(s, -2)"),
        ".7",
        ("postgres",),
        "`substring`",
    ),
    "left of a text that isn't found": (
        lambda F: F.left(F.col("s"), F.instr("s", ",") - 1),
        "",
        BOTH,
        "`left`",
    ),
    "right with a length below 0": (
        lambda F: F.right(F.col("s"), F.lit(-1)),
        "",
        BOTH,
        "`right`",
    ),
    "left with a length below 0 in SQL": (
        lambda F: F.expr("left(s, id - 2)"),
        "",
        () if CHECKS_LENGTH else BOTH,
        "`left`",
    ),
    "division by 0": (
        lambda F: only(F, "duckdb").col("d") / ZERO(F),
        None,
        ("duckdb",),
        "division by 0",
    ),
    "division by 0 in SQL": (
        lambda F: only(F, "duckdb").expr("d / (id - 1)"),
        None,
        ("duckdb",) if SQLGLOT_VERSION < (30, 15) else (),
        "division by 0",
    ),
    "division by 0 in a case with a value in SQL": (
        lambda F: only(F, "duckdb").expr("CASE false WHEN id - 1 != 0 THEN d / (id - 1) END"),
        None,
        ("duckdb",) if SQLGLOT_VERSION < (30, 15) else (),
        "division by 0",
    ),
    "division by 0 in the default of a case with a value in SQL": (
        lambda F: only(F, "duckdb").expr("CASE false WHEN id - 1 = 0 THEN d ELSE d / (id - 1) END"),
        None,
        ("duckdb",) if SQLGLOT_VERSION < (30, 15) else (),
        "division by 0",
    ),
    "remainder of 0": (
        lambda F: only(F, "duckdb").col("d") % ZERO(F),
        None,
        ("duckdb",),
        "division by 0",
    ),
    "remainder of ceil and 0": (
        lambda F: only(F, "duckdb").ceil("d") % ZERO(F),
        None,
        ("duckdb",),
        "division by 0",
    ),
    "remainder of a decimal or double and 0": (
        lambda F: only(F, "duckdb").greatest("k", "d") % ZERO(F),
        None,
        ("duckdb",),
        "division by 0",
    ),
    "remainder of 0 in SQL": (
        lambda F: only(F, "duckdb").expr("d % (id - 1)"),
        None,
        ("duckdb",) if SQLGLOT_VERSION < (30, 31) else (),
        "division by 0",
    ),
    "div of a decimal": (
        lambda F: only(F, "duckdb").expr("k div 2"),
        2,
        ("duckdb",),
        "decimal",
    ),
    "div of a rounded decimal": (
        lambda F: only(F, "duckdb").expr("round(k, 1) div 2"),
        2,
        ("duckdb",),
        "`div`",
    ),
    "div of floor": (
        lambda F: only(F, "duckdb").expr("floor(id) div 2"),
        0,
        ("duckdb",),
        "`div`",
    ),
    "div with a constant that is a decimal": (
        lambda F: only(F, "duckdb").expr("5 div 1.5"),
        3,
        ("duckdb",),
        "decimal",
    ),
    "round of a double with decimal places": (
        lambda F: only(F, "duckdb").round(F.lit(1.005).cast("double"), 2),
        1.01,
        ("duckdb",),
        "`round`",
    ),
    "rint": (
        lambda F: F.rint(F.lit(2.5).cast("double")),
        2.0,
        BOTH,
        "`rint`",
    ),
    "signum of NaN": (
        lambda F: F.signum(F.lit(float("nan"))) == 0,
        False,
        BOTH,
        "`signum`",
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
    "structs with the same fields": (
        lambda F: only(F, "duckdb").struct("id", "n") == F.struct("id", F.col("n").alias("N")),
        True,
    ),
    "rows on DuckDB": (lambda F: only(F, "duckdb").expr("(id, n) = struct(id, n)"), True),
    "struct that is NULL": (
        lambda F: only(F, "duckdb").struct("id").eqNullSafe(F.lit(None)),
        False,
    ),
    "rows with <=>": (lambda F: F.expr("(id, n) <=> (id, n)"), True),
    "int as other types": (
        lambda F: F.concat(F.col("id").cast("bigint").cast("string"), F.col("id").cast("string")),
        "11",
    ),
    "int as decimal": (lambda F: F.col("id").cast("decimal"), 1),
    "decimal as double": (lambda F: F.col("k").cast("double"), 5.7),
    "decimal as decimal(10, 1)": (
        lambda F: F.col("k").cast("decimal(10, 1)").cast("string"),
        "5.7",
    ),
    "decimal as text": (lambda F: F.col("k").cast("string"), "5.70"),
    "decimal and int as text": (lambda F: (F.col("k") + 1).cast("string"), "6.70"),
    "boolean as text": (lambda F: (F.col("id") == 1).cast("string"), "true"),
    "boolean in concat": (
        lambda F: F.concat(F.coalesce(F.col("id") == 1, F.lit(False)), F.lit("%")),
        "true%",
    ),
    "boolean in concat_ws on DuckDB": (
        lambda F: only(F, "duckdb").concat_ws("-", F.col("id") == 1, F.lit("%")),
        "true-%",
    ),
    "ints in array_join": (
        lambda F: only(F, "postgres").array_join(F.array("id", "id"), ","),
        "1,1",
    ),
    "int in texts": (lambda F: F.col("id").isin("1", "3"), True),
    "int as bigint in SQL": (lambda F: F.expr("CAST(id AS BIGINT)"), 1),
    "length as int in SQL": (lambda F: F.expr("CAST(length(s) AS INT)"), 3),
    "decimals as text": (lambda F: F.coalesce("k", F.col("k") * 2).cast("string"), "5.70"),
    "decimal or int as decimal as text": (
        lambda F: F.greatest("k", F.lit(6)).cast("decimal(10, 2)").cast("string"),
        "6.00",
    ),
    "days as int": (lambda F: DAYS(F).cast("int"), 7),
    "days as text": (lambda F: DAYS(F).cast("string"), "7"),
    "plain decimal text as double": (lambda F: F.lit("2.7").cast("double"), 2.7),
    "date_format as int": (
        lambda F: F.date_format(F.lit(datetime.date(2024, 1, 5)), "yyyyMM").cast("int"),
        202401,
    ),
    "text of an int as int": (lambda F: F.col("id").cast("string").cast("int"), 1),
    "plain decimal text as decimal": (
        lambda F: F.lit("2.70").cast("decimal(10, 2)").cast("string"),
        "2.70",
    ),
    "floor as int": (lambda F: F.floor("d").cast("int"), 2),
    "floor_plus_int as int": (lambda F: (F.floor("d") + 0).cast("int"), 2),
    "ascii_plus_int as int": (lambda F: (F.ascii("s") + F.col("id")).cast("int"), 51),
    "ascii as text": (lambda F: F.ascii("s").cast("string"), "50"),
    "ceil as int": (lambda F: F.ceil("d").cast("int"), 3),
    "floor as decimal": (lambda F: F.floor("d").cast("decimal(10, 2)").cast("string"), "2.00"),
    "round as int": (lambda F: F.round("d").cast("int"), 3),
    "round of a half": (lambda F: F.round(F.col("d") - 0.2), 3.0),
    "round of a half as int": (lambda F: F.round(F.col("d") - 0.2).cast("int"), 3),
    "round of a decimal in SQL": (lambda F: F.expr("round(k - 0.2)").cast("int"), 6),
    # `id` is an int so it cannot hold NaN; `signum(d)` on a double is in `DIFFERENT` (`signum of NaN`).
    "signum as int": (lambda F: F.signum("id").cast("int"), 1),
    "round of a decimal": (lambda F: F.round("k", 1).cast("double"), 5.7),
    "round of a double to 0 decimals": (lambda F: F.round("d", 0).cast("double"), 3.0),
    "constant as date": (JANUARY_5, datetime.date(2024, 1, 5)),
    "date_trunc": (
        lambda F: F.date_trunc("month", TIME(F)).cast("date"),
        datetime.date(2024, 1, 1),
    ),
    "add_months": (lambda F: F.add_months(JANUARY_5(F), 1), datetime.date(2024, 2, 5)),
    "date_add of a column": (
        lambda F: F.date_add(JANUARY_5(F), F.col("id")),
        datetime.date(2024, 1, 6),
    ),
    "date_sub of a column": (
        lambda F: F.date_sub(JANUARY_5(F), F.col("id")),
        datetime.date(2024, 1, 4),
    ),
    "day of a timestamp": (lambda F: only(F, "duckdb").day(TIME(F)), 5),
    "unix_timestamp of dates": (
        lambda F: F.unix_timestamp(F.date_add(JANUARY_5(F), 1)) - F.unix_timestamp(JANUARY_5(F)),
        86400,
    ),
    "unix_timestamp of a text": (
        lambda F: (
            F.unix_timestamp(F.lit("6.1.2024"), "d.M.yyyy")
            - F.unix_timestamp(F.lit("5.1.2024"), "d.M.yyyy")
        ),
        86400,
    ),
    "date compared with a constant": (
        lambda F: F.lit(datetime.date(2024, 1, 5)) == "2024-01-05",
        True,
    ),
    "int compared with a constant": (lambda F: F.col("id") == "1", True),
    "float compared with other numbers": (
        lambda F: (F.col("d").cast("float") > 2.5) & (F.col("d").cast("float") != F.col("d")),
        True,
    ),
    "decimal(10, 0) as int": (lambda F: F.col("k").cast("decimal(10, 0)").cast("int"), 6),
    "NULL as int": (lambda F: F.lit(None).cast("int"), None),
    "substring": (lambda F: F.substring("s", 1, 2), "2."),
    "substring from the end on DuckDB": (
        lambda F: only(F, "duckdb").substring("s", -2, 2),
        ".7",
    ),
    "substring after a text": (
        lambda F: F.col("s").substr(F.instr("s", ".") + 1, F.length("s")),
        "7",
    ),
    "left and right": (
        lambda F: F.concat(F.left(F.col("s"), F.lit(1)), F.right(F.col("s"), F.length("s"))),
        "22.7",
    ),
    "overlay": (lambda F: F.overlay("s", F.lit("x"), F.lit(2)), "2x7"),
    "division": (lambda F: F.col("id") / F.lit(2), 0.5),
    "division by a fraction": (lambda F: F.col("d") / F.lit(0.5), 5.4),
    "division by a constant with a cast": (lambda F: F.col("d") / F.lit(0.5).cast("double"), 5.4),
    "division by a size": (
        lambda F: F.col("id") / (F.size(F.array(F.lit(5), F.lit(6), F.lit(7))) + 1),
        0.25,
    ),
    "division by greatest": (lambda F: F.col("d") / F.greatest(ZERO(F), F.lit(1)), 2.7),
    "try_divide": (lambda F: F.try_divide(F.col("d"), ZERO(F)), None),
    "try_divide of ints": (lambda F: F.try_divide(F.col("id"), F.lit(2)), 0.5),
    "division by nullif": (lambda F: F.col("d") / F.nullif(ZERO(F), F.lit(0)), None),
    "checked division": (lambda F: F.when(ZERO(F) != 0, F.col("d") / ZERO(F)), None),
    "checked division by a double": (
        lambda F: F.when(ZERO(F) != 0, F.col("d") / ZERO(F).cast("double")),
        None,
    ),
    "checked division in otherwise": (
        lambda F: F.when(ZERO(F) == 0, 5.5).otherwise(F.col("d") / ZERO(F)).cast("double"),
        5.5,
    ),
    "checked division in SQL": (
        lambda F: F.expr("CAST(if(id - 1 = 0, 5.5, d / (id - 1)) AS DOUBLE)"),
        5.5,
    ),
    "remainder of ints": (lambda F: F.col("id") % F.lit(2), 1),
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
    "ints in array_join": (lambda F: F.array_join("a", ",") == "30,10,20", True, ()),
    "doubles in array_join": (
        lambda F: F.array_join(F.array(F.col("d") * 1e7), ",") == "2.7E7",
        True,
        BOTH,
    ),
    "position above 0": (lambda F: F.array_position("e", 5) > 0, False, ()),
    "position of 0": (lambda F: F.array_position("e", 5) == 0, False, BOTH),
    "position of 0 as text": (lambda F: F.array_position("e", 5) == "0", False, BOTH),
    "false as text": (lambda F: F.arrays_overlap("b", FIVE(F)) == "false", False, BOTH),
    "row in a list": (lambda F: F.expr("(id, n) in ((1, 5), (2, 6))"), False, ()),
    "row that isn't in a list with NULL": (
        lambda F: F.expr("(id, n) in ((1, 5), (id, n))"),
        True,
        ("postgres",),
    ),
    "row not in a list": (lambda F: ~F.expr("(id, n) in ((1, 5), (2, 6))"), True, ("postgres",)),
    "quotient of a decimal": (lambda F: F.col("k") / 3 == 1.9, True, BOTH),
    "quotient of a rounded decimal": (lambda F: F.round("k", 1) / 3 == 1.9, True, BOTH),
    "try_divide of a decimal": (lambda F: F.try_divide(F.col("k"), F.lit(3)) == 1.9, True, BOTH),
    "quotient of a constant that is a decimal in SQL": (
        lambda F: F.expr("id / 3.0 = 0.333333"),
        True,
        BOTH,
    ),
    "quotient of a number that is a decimal in SQL": (
        lambda F: F.expr("id * 1.0 / 3 = 0.333333"),
        True,
        BOTH,
    ),
    "quotient of a double and a decimal in SQL": (lambda F: F.expr("d / 2.5 > 1"), True, ()),
    "quotient of a decimal and a double in SQL": (lambda F: F.expr("100.0 * d / 3 > 1"), True, ()),
    "quotient above a number": (
        lambda F: only(F, "duckdb").col("d") / ZERO(F) > 25,
        False,
        ("duckdb",),
    ),
    "quotient below a number": (
        lambda F: -only(F, "duckdb").col("d") / ZERO(F) < 25,
        False,
        ("duckdb",),
    ),
    "quotient that is a number": (
        lambda F: only(F, "duckdb").col("d") / ZERO(F) == 25,
        False,
        (),
    ),
    "quotient that isn't a number": (
        lambda F: ~(only(F, "duckdb").col("d") / ZERO(F) == 25),
        False,
        ("duckdb",),
    ),
    "checked quotient": (
        lambda F: (ZERO(only(F, "duckdb")) != 0) & (F.col("id") > 0) & (F.col("d") / ZERO(F) > 25),
        False,
        (),
    ),
    "checked quotient on the left": (
        lambda F: ~((only(F, "duckdb").col("d") / ZERO(F) > 25) & (ZERO(F) > 0)),
        True,
        (),
    ),
    "checked quotient with a cast": (
        lambda F: (ZERO(only(F, "duckdb")).cast("double") != 0) & (F.col("d") / ZERO(F) > 25),
        False,
        (),
    ),
    "quotient or check": (
        lambda F: (ZERO(only(F, "duckdb")) == 0) | ~(F.col("d") / ZERO(F) > 25),
        True,
        (),
    ),
    "quotient with a negated check": (
        lambda F: ~(ZERO(only(F, "duckdb")) == 0) & (F.col("d") / ZERO(F) > 25),
        False,
        (),
    ),
    # `n` is NULL, so these checks are too.
    "quotient or an unknown check": (
        lambda F: (only(F, "duckdb").col("d") / ZERO(F) > 25) | ~(F.col("n") > F.col("id")),
        False,
        ("duckdb",),
    ),
    "quotient or a check and an unknown one": (
        lambda F: (only(F, "duckdb").col("d") / ZERO(F) > 25) | ((ZERO(F) == 0) & (F.col("n") > 1)),
        False,
        ("duckdb",),
    ),
    "quotient with another check": (
        lambda F: (F.col("id") != 0) & (only(F, "duckdb").col("d") / ZERO(F) > 25),
        False,
        ("duckdb",),
    ),
    "quotient with a check for a text": (
        lambda F: (ZERO(F) < "5") & (only(F, "duckdb").col("d") / ZERO(F) > 25),
        False,
        ("duckdb",),
    ),
    "quotient or a check for a text": (
        lambda F: (ZERO(F) != "0") | (only(F, "duckdb").col("d") / ZERO(F) > 25),
        False,
        ("duckdb",),
    ),
    "quotient with a check for 0": (
        lambda F: (ZERO(F) >= 0) & (only(F, "duckdb").col("d") / ZERO(F) > 25),
        False,
        ("duckdb",),
    ),
    "remainder above a number": (
        lambda F: only(F, "duckdb").col("d") % ZERO(F) > 25,
        False,
        ("duckdb",),
    ),
}


def get_result(session, value, condition=None):
    F, schema = Functions(session), [f"{name} {type_}" for name, type_ in TYPES.items()]
    df = session.createDataFrame([ROW], ", ".join(schema[: len(ROW)]))
    df = df.withColumn("z", F.array_remove("z", 7))
    df = df.withColumn("k", F.lit("5.70").cast(TYPES["k"]))
    df = df if condition is None else df.where(condition)
    try:
        return [row[0] for row in df.select(value.alias("r")).collect()]
    except duckdb.Error:
        if DUCKDB_VERSION >= (2,) and SQLGLOT_VERSION >= (30, 41):
            raise
        pytest.skip("DuckDB raises an error for this function with an older version")


def get_differences(session, value, is_condition: bool = False, **kwargs) -> t.List[str]:
    """Get the differences that are known for a column or for the query of a DataFrame."""
    expression = value.expression.unalias().copy()
    if isinstance(expression, exp.Select):
        expression = qualify(expression, validate_qualify_columns=False)
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(expression)
    else:
        for column in expression.find_all(exp.Column):
            if column.name in TYPES:
                column.type = exp.DataType.build(TYPES[column.name], dialect="spark")
        annotator = ContainerTypeAnnotator(schema=MappingSchema(), overwrite_types=False)
        # It skips what has a type, and with a cast everything below it.
        for part in (*(cast.this for cast in expression.find_all(exp.Cast)), expression):
            annotator.annotate(part)
    if session._is_duckdb:
        mark_positions_of_lambdas(expression)
    condition = expression if is_condition else None
    differences = (get_difference(x, session, condition, **kwargs) for x in expression.walk())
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
    if not isinstance(session, PySparkSession):
        if not isinstance(session, (DuckDBSession, PostgresSession)):
            pytest.skip("Only the functions of DuckDB and Postgres are known")
        yield session
        return
    # In ANSI mode, Spark raises an error where it otherwise returns NULL, such as for `x / 0`.
    settings = ("spark.sql.ansi.enabled", "spark.sql.legacy.sizeOfNull")
    before = [session.conf.get(setting) for setting in settings]
    for setting in settings:
        session.conf.set(setting, "false")
    yield session
    for setting, value in zip(settings, before):
        session.conf.set(setting, value)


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


# DuckDB raises an error for these patterns, so they only need to be right on Postgres.
NOT_ON_DUCKDB = re.compile(r"\(\?<?[=!x]|\\Z")


@pytest.mark.parametrize(
    "pattern, text, expected, engines",
    [
        (r"\s*,\s*", "a , b", ["a", "b"], ()),
        ("[^a-z]+", "a, b", ["a", "b"], ()),
        (",|;", "a;b,c", ["a", "b", "c"], ()),
        (r"[.$\[]", "a.b$c[d", ["a", "b", "c", "d"], ()),
        (r"\.|\$", "a.b$c", ["a", "b", "c"], ()),
        (r"\\B", r"a\Bb", ["a", "b"], ()),
        (r"\\b", r"a\bb", ["a", "b"], ()),
        (r"\\s", r"a\sb", ["a", "b"], ()),
        (r"[a\\s]", "b\x0b\\sb", ["b\x0b", "", "b"], ()),
        ("[(?i)]", "a?b", ["a", "b"], ()),
        (r"\(\?i", "a(?ib", ["a", "b"], ()),
        ("(?=[A-Z])", "aBcD", ["a", "Bc", "D"], ()),
        ("(?<=[a-z])(?=[A-Z])", "aBCd", ["a", "BCd"], ()),
        ("(?<!^)(?=[A-Z])", "ABc", ["A", "Bc"], ()),
        ("(?<=,)a", "a,ab", ["a,", "b"], ()),
        ("(?=(B|C))", "aBC", ["a", "B", "C"], ()),
        ("(?<=,)", "a,b,", ["a,", "b,", ""], ("postgres",)),
        ("(?<=(,|;))", "a,b;", ["a,", "b;", ""], ("postgres",)),
        ("(?<!a)", "ab", ["ab", ""], ("postgres",)),
        ("(?!a)", "ba", ["ba", ""], ("postgres",)),
        ("(?=b|$)", "ab", ["a", "b", ""], ("postgres",)),
        (",|(?=b)", "a,b", ["a", "", "b"], ("postgres",)),
        (r"\b", "a", ["a", ""], BOTH),
        (r"\B", ",", [",", ""], BOTH),
        ("^,", ",,a", ["", ",a"], DUCKDB_BEFORE_2),
        # DuckDB's `\s` doesn't include vertical tab `\x0b`, unlike Java and Postgres.
        (r"\s+", "a\x0bb", ["a", "b"], ("duckdb",)),
        (r"\S+", "a\x0bb", ["", "\x0b", ""], ("duckdb",)),
        (r"[\s,]+", "a\x0bb", ["a", "b"], ("duckdb",)),
        (r"[^\s]+", "a\x0bb", ["", "\x0b", ""], ("duckdb",)),
        # What is a line break?
        ("-.*", "a-b\rc", ["a", "\rc"], BOTH),
        (",$", "a,\n", ["a", "\n"], BOTH),
        (r",\Z", "a,\n", ["a", "\n"], ("postgres",)),
        (r"\v", "a\nb", ["a", "b"], BOTH),
        ("[a-c&&b]", "abc", ["a", "c"], BOTH),
        ("[a-c&&[^b]]", "abc", ["", "b", ""], BOTH),
        ("[[a]b]", "ab", ["", "", ""], BOTH),
        # Postgres takes the longest match, and the others take the first one.
        ("ab|a", "xab", ["x", ""], ()),
        (r",|\s+", "a,b  c", ["a", "b", "c"], ()),
        (r"\s*,\s*|\s+", "a , b c", ["a", "b", "c"], ()),
        (r"(,|;)\s*", "a, b;c", ["a", "b", "c"], ()),
        (" and | or ", "a and b or c", ["a", "b", "c"], ()),
        (r"\r\n|\n", "a\r\nb\nc", ["a", "b", "c"], ()),
        ("(Mr|Mrs) ", "Mrs a", ["", "a"], ()),
        (",|, ", "a, b", ["a", " b"], ("postgres",)),
        (r"\s|\s+", "a  b", ["a", "", "b"], ("postgres",)),
        (r"\r|\r\n", "a\r\nb", ["a", "\nb"], ("postgres",)),
        (r"\*|\*\*", "a**b", ["a", "", "b"], ("postgres",)),
        ("and|and then", "x and then y", ["x ", " then y"], ("postgres",)),
        (r"\d{4}|\d+", "a12345b", ["a", "", "b"], ("postgres",)),
        (r"\d\d|\d{5}", "a12345b", ["a", "", "5b"], ("postgres",)),
        ("xa?(ab)?", "xab", ["", "b"], ("postgres",)),
        ("a+?b+", "aabb", ["", ""], ("postgres",)),
        ("(?<=a)b|bc", "abc", ["a", "c"], ("postgres",)),
        ("[^,]|[^,],", ",a,b", [",", ",", ""], ("postgres",)),
        (",[^,]?([^,],)?", ",a,b", ["", "", ""], ("postgres",)),
        ("[ab]c|[ab]c[cd]1", "acd1", ["", "d1"], ("postgres",)),
        ("x+,|x+[,] or", "x, or", ["", " or"], ("postgres",)),
        (r"a\s\d\t|a\s\d\t\n\r", "a 1\t\n\r", ["", "\n\r"], ("postgres",)),
        ("(?m)^b", "a\rb", ["a\r", ""], BOTH),
        ("(?x)[ ,]", "a b", ["a b"], ("postgres",)),
        ("(?x)[ ,]+", "a b", ["a b"], ("postgres",)),
        (r"\x41b", "Ab", ["", ""], ("postgres",)),
        (r"\x2Cb", ",b", ["", ""], ("postgres",)),
        (r"[\x41b]", "a b", ["a ", ""], ("postgres",)),
        (r"\\x41b", r"a\x41bc", ["a", "c"], ()),
        (r"\x41", "aAb", ["a", "b"], ()),
    ],
)
def test_pattern_of_split(session, pattern, text, expected, engines):
    if isinstance(session, DuckDBSession) and NOT_ON_DUCKDB.search(pattern):
        pytest.skip("DuckDB raises an error for this pattern")
    F = Functions(session)
    value = F.split(F.lit(text), pattern)
    result = get_result(session, value)

    if isinstance(session, PySparkSession):
        assert result == [expected]
    else:
        is_different = session.execution_dialect_name in engines
        assert (result != [expected]) == is_different
        assert bool(get_differences(session, value)) == is_different


@pytest.mark.parametrize("pattern", [r"\W+", r"\w", r"[\w-]+", r"[^\w]"])
def test_letters_in_pattern_of_split(session, pattern):
    if not isinstance(session, PostgresSession):
        pytest.skip("Only Postgres takes other letters than a to z for a part of a word")
    # Whether it does depends on the locale of the database.
    F = Functions(session)
    (difference,) = get_differences(session, F.split(F.lit("élan vital"), pattern))
    assert difference == "`\\w` in a pattern also matches letters such as `é`"


@pytest.mark.parametrize(
    "pattern, text, expected",
    [
        ("(?i)é", "É,é", ["É,", ""]),
        ("(?i)k", "a\u212ab", ["a\u212ab"]),
        ("(?mi)é", "É,é", ["É,", ""]),
    ],
)
def test_case_insensitive_pattern_of_split(session, pattern, text, expected):
    F = Functions(session)
    value = F.split(F.lit(text), pattern)
    if isinstance(session, PySparkSession):
        assert get_result(session, value) == [expected]
    elif isinstance(session, DuckDBSession):
        assert get_result(session, value) != [expected]
        assert "uppercase and lowercase" in " ".join(get_differences(session, value))
    else:
        # On Postgres, whether `(?i)` folds non-ASCII letters depends on the locale of the database.
        assert "uppercase and lowercase" in " ".join(get_differences(session, value))


@pytest.mark.parametrize(
    "pattern, text, expected",
    [
        (r"\bb", "a b", ["a ", ""]),
        (r"\Bb", "ab", ["a", ""]),
    ],
)
def test_word_edge_in_pattern(session, pattern, text, expected):
    F = Functions(session)
    value = F.split(F.lit(text), pattern)
    if isinstance(session, PySparkSession):
        assert get_result(session, value) == [expected]
    elif isinstance(session, PostgresSession):
        # In Postgres, `\b` is backspace and `\B` is a literal backslash.
        assert get_result(session, value) != [expected]
        assert "the edge of a word" in " ".join(get_differences(session, value))
    else:
        # On DuckDB, `\b`/`\B` are ASCII-only (differing from Java 17 Spark on letters like `é`),
        # and `\B` crashes DuckDB 1.5 in regexp_extract_all().
        assert "the edge of a word" in " ".join(get_differences(session, value))
        extract = F.regexp_extract_all(F.lit("a b"), F.lit(pattern), 0)
        assert "the edge of a word" in " ".join(get_differences(session, extract))


@pytest.mark.parametrize(
    "pattern, text, expected",
    [
        (r"\s+", "a\u00a0b", ["a\u00a0b"]),
        (r"\S+", "a\u00a0b", ["", ""]),
        (r"[\s,]+", "a\u00a0b", ["a\u00a0b"]),
        (r"[^\s]+", "a\u00a0b", ["", ""]),
    ],
)
def test_whitespace_in_pattern_of_split(session, pattern, text, expected):
    F = Functions(session)
    literal_value = F.split(F.lit(text), pattern)
    if isinstance(session, PySparkSession):
        assert get_result(session, literal_value) == [expected]
        return
    if isinstance(session, DuckDBSession):
        assert get_result(session, literal_value) == [expected]
        assert get_differences(session, literal_value) == []
    else:
        # On Postgres, whether `\s` matches Unicode whitespace depends on the locale of the database.
        assert "whitespace characters" in " ".join(get_differences(session, literal_value))
    # On a column, either vertical tab (DuckDB) or Unicode whitespace (Postgres) can occur.
    column_value = F.split(F.col("s"), pattern)
    assert "whitespace characters" in " ".join(get_differences(session, column_value))


@pytest.mark.parametrize(
    "pattern, text, expected, is_different",
    [
        ("-.*", "a-b\r", ["-b"], True),
        ("-$", "a-\r", ["-"], True),
        (r"\v", "a-b\r", ["\r"], True),
        ("[a-c&&[^b]]", "a-b\r", ["a"], True),
        (r"\s+", "a\x0bb", ["\x0b"], True),
        (r"\S+", "a\x0bb", ["a", "b"], True),
        (r"[\s]+", "a\x0bb", ["\x0b"], True),
        ("(?i)é", "É,é", ["é"], True),
        (r"\z", "a,b", [""], DUCKDB_VERSION < (2,)),
        ("[a-c]", "a-b\r", ["a", "b"], False),
        (r"\w-|[.$]", "a-b\r", ["a-"], False),
        (r"\\b", r"a\bb", [r"\b"], False),
        (r"\\s", r"a\sb", [r"\s"], False),
        ("(?-i)a", "aA", ["a"], False),
        ("(?-m)^b", "a\nb", [], False),
        ("(?m)^b", "a\rb", ["b"], True),
        ("(?m:^b)", "a\rb", ["b"], True),
        (r"(?U)\w+", "é b", ["é", "b"], True),
        (r"(?U)\d+", "a٣b", ["٣"], True),
        (r"(?U)\s+", "a\x0bb", ["\x0b"], True),
        (r"\s*", "a😀b", ["", "", "", "", ""], True),
        ("a*", "a😀b", ["a", "", "", "", ""], True),
        ("a?", "a😀b", ["a", "", "", "", ""], True),
        ("(?:)", "a😀b", ["", "", "", "", ""], True),
        ("", "a😀b", ["", "", "", "", ""], True),
        ("a*", "abc", ["a", "", "", ""], False),
        ("[a-z]+", "a😀b", ["a", "b"], False),
    ],
)
def test_pattern_of_regexp_extract_all(session, pattern, text, expected, is_different):
    if isinstance(session, PostgresSession):
        pytest.skip("Postgres has no regexp_extract_all()")
    F = Functions(session)
    value = F.regexp_extract_all(F.lit(text), F.lit(pattern), 0)
    result = get_result(session, value)

    if isinstance(session, PySparkSession):
        assert result == [expected]
    else:
        assert (result != [expected]) == is_different
        assert bool(get_differences(session, value)) == is_different


@pytest.mark.parametrize(
    "name, is_list_function",
    [
        ("slice", True),
        ("order of arrays", True),
        ("order of rows in SQL", False),
        ("double as int", False),
        ("substring from 0", False),
        ("double as decimal", False),
    ],
)
def test_list_functions_only(session, name, is_list_function):
    if isinstance(session, PySparkSession):
        pytest.skip("This is about the check in SQLFrame")
    value = DIFFERENT[name][0](Functions(session))
    assert get_differences(session, value) != []
    assert bool(get_differences(session, value, only_lists=True)) == is_list_function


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
    "value, expected, engines",
    [
        ("substring(s, -5, 3)", "2", DUCKDB_BEFORE_2),
        ("substring(s, id - 6, 3)", "2", DUCKDB_BEFORE_2),
        ("substring(s, -5, 5)", "2.7", ()),
        ("substring(s, -5)", "2.7", ()),
        ("substring(s, 2, 1)", ".", ()),
    ],
)
def test_substring_that_starts_before_the_text(session, value, expected, engines):
    if isinstance(session, PostgresSession):
        pytest.skip("Every start below 1 is different on Postgres")
    df = session.createDataFrame([(1, "2.7")], "id int, s string")
    if isinstance(session, DuckDBSession):
        # Before 2.0, DuckDB is only wrong for the columns of a table.
        session._execute("CREATE TABLE texts AS SELECT 1 AS id, '2.7' AS s")
        df = session.table("texts")
    check_query(
        session, df.select(Functions(session).expr(value).alias("r")), [(expected,)], engines
    )


def test_rows_in_subquery(session):
    if isinstance(session, DuckDBSession):
        pytest.skip("This checks an exception to a rule for Postgres")
    rows = [(1, 5), (2, None), (3, 7)]
    session.createDataFrame(rows, "id int, n int").createOrReplaceTempView("rows")
    df = session.sql(
        "SELECT id FROM rows WHERE NOT (id, n) IN (SELECT id, n FROM rows WHERE id = 1) ORDER BY id"
    )
    check_query(session, df, [(2,), (3,)], ())


def test_casts_of_create_dataframe(session):
    # The type of a column is only known from its values, and the first one is NULL here.
    rows = [(1, None, None, None), (2, 5, "a", datetime.date(2024, 1, 5))]
    df = session.createDataFrame(rows, "id int, n int, s string, d date")
    check_query(session, df, rows, ())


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


@pytest.mark.parametrize("name", ["max", "min"])
def test_order_of_texts(session, name):
    if not isinstance(session, PostgresSession):
        pytest.skip("Only Postgres has a locale that says whether `a` comes before `B`")
    df = session.createDataFrame([(["a", "B"], [1, 2])], "s array<string>, a array<int>")
    F = Functions(session)
    # An UPDATE, DELETE or MERGE has this for array_max() and array_min().
    query = f"(SELECT {name}(x) FROM unnest(%s) AS t(x))"

    (difference,) = get_differences(session, df.select(F.expr(query % "s")))
    assert difference == "`array_max` and `array_min` order texts by the locale of the database"
    for value in (F.expr(query % "a"), F.expr(f"{name}(s[0])")):
        assert get_differences(session, df.select(value)) == []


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


def test_division_guarded_by_where(session):
    if not isinstance(session, DuckDBSession):
        pytest.skip("Only DuckDB returns infinity instead of NULL for division by 0")
    df = session.createDataFrame([(1, 0, [30]), (2, 2, [30])], "id int, n int, a array<int>")
    assert get_differences(session, df.where(df["n"] != 0).select(df["a"][0] / df["n"])) == []
    assert (
        get_differences(
            session, df.where((df["n"] != 0) & (df["id"] == 2)).select(df["a"][0] / df["n"])
        )
        == []
    )
    (diff,) = get_differences(
        session, df.where((df["n"] != 0) | (df["id"] == 1)).select(df["a"][0] / df["n"])
    )
    assert "division by 0" in diff


def test_inline_flags_and_digit_class_in_pattern(session):
    if isinstance(session, PySparkSession):
        pytest.skip("Checks SQLFrame pattern detection directly")
    F = Functions(session)
    df = session.createDataFrame([("a1b",)], "s string")
    for pattern in ("(?m)^b", "(?m)[^a]", "(?m)[^a]+", "(?x)[ ,]", r"(?U)\w+", "(?d)^b"):
        diffs = get_differences(session, df.select(F.split("s", pattern)))
        assert any("flags" in d for d in diffs), (pattern, diffs)
    if isinstance(session, PostgresSession):
        assert get_result(session, F.split(F.lit("a\nb"), "(?m)[^a]")) == [["a\n", ""]]
    for pattern in (r"\d", r"\d+", r"\D+", r"[\d,]+", r"[\D,]+", r"[^\d]+"):
        diffs = get_differences(session, df.select(F.split("s", pattern)))
        if isinstance(session, PostgresSession):
            assert any("\\d" in d for d in diffs), (pattern, diffs)
        else:
            assert diffs == [], (pattern, diffs)
    assert get_differences(session, df.select(F.split(F.lit("a1b"), r"\d+"))) == []
    assert get_differences(session, df.select(F.split("s", r"\\d"))) == []


def test_multidimensional_unnest_and_contains_on_postgres(session):
    if not isinstance(session, PostgresSession):
        pytest.skip("Postgres-specific multidimensional array rules")
    F = Functions(session)
    df2d = session.createDataFrame([([[1, 2], [3, 4]],)], "v array<array<int>>")
    df1d = session.createDataFrame([([1, 2],)], "v array<int>")
    for expr in (
        F.expr("(SELECT max(x) FROM unnest(v) AS t(x))"),
        F.expr("(SELECT min(x) FROM unnest(v) AS t(x))"),
        F.array_contains("v", F.lit(1)),
    ):
        assert get_differences(session, df2d.select(expr)) != []
        assert get_differences(session, df1d.select(expr)) == []


def test_verified_and_unverified_functions_for_affected_write_conditions(session):
    if isinstance(session, PySparkSession):
        pytest.skip("Checks SQLFrame positive function allowlist directly")
    F = Functions(session)
    df = session.createDataFrame(
        [(1, 2.5, 1, "ab", datetime.date(2024, 1, 5), [1, 2], '{"a":"hello"}')],
        "id int, d double, k int, s string, dt date, a array<int>, js string",
    )

    def unverified_reasons(col):
        query = qualify(df.select(col).expression.copy(), validate_qualify_columns=False)
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(query)
        expr = query.expressions[0].unalias()
        return [
            reason
            for node in expr.walk()
            if (
                reason := get_difference(node, session, expr)
                or get_unverified_function_difference(node, session)
            )
        ]

    # Reviewer-named, unrecognized, nested, and input-unsafe functions must be refused with their name.
    is_pg = isinstance(session, PostgresSession)
    unverified = [
        (F.ln("d"), "ln"),
        (F.log("d"), "ln"),
        (F.log(2.0, "d"), "log"),
        (F.log2("d"), "log"),
        (F.log10("d"), "log"),
        (F.dayofweek("dt"), "dayofweek"),
        (F.months_between("dt", "dt"), "age" if is_pg else "months_between"),
        (F.expr("rint(d)"), "rint"),
        (F.typeof("id"), "typeof"),
        (F.expr("hash(id)"), "hash"),
        (F.md5("s"), "md5"),
        (F.expr("my_custom_fn(id)"), "my_custom_fn"),
        (F.abs(F.ln("d")), "ln"),
        (F.expr("ln(d) + 1 > 0"), "ln"),
        (F.expr("EXTRACT(DOW FROM dt) > 1"), ("dayofweek", "extract(dow)")),
        (F.expr("EXTRACT(QUARTER FROM dt) > 1"), ("quarter", "extract(quarter)")),
        # Audited functions that silently differ from Spark on edge inputs:
        (F.signum("d"), "sign"),
        (F.overlay("s", F.lit("XY"), F.lit(2), F.lit(-1)), "overlay"),
        (F.format_string("%s!", "s"), ("format_string", "format")),
        (F.endswith("s", F.lit("%")), ("endswith", "ends_with")),
        (F.locate("a", "s", 0), ("str_position", "strpos", "locate")),
        (F.date_format("dt", "SSS"), ("date_format", "time_to_str", "strftime", "to_char")),
        (F.to_date("s", "dd-MM-yyyy"), ("ts_or_ds_to_date", "str_to_date", "to_date")),
        (F.to_timestamp("s", "yyyy-MM-dd"), ("str_to_time", "to_timestamp")),
        (F.unix_timestamp("s"), ("str_to_unix", "time_to_unix", "unix_timestamp", "extract")),
        (F.date_trunc("week", "dt"), ("timestamp_trunc", "date_trunc")),
        (F.current_date(), "current_date"),
        (F.current_timestamp(), "current_timestamp"),
        (F.get_json_object("js", "$.a"), ("json_extract", "get_json_object")),
        (
            F.expr("EXTRACT(SECOND FROM CAST('2024-01-05 14:05:09.5' AS TIMESTAMP))"),
            ("second", "extract(second)"),
        ),
        (F.expr("EXTRACT(EPOCH FROM CAST('2024-01-05 14:05:09' AS TIMESTAMP))"), "extract(epoch)"),
        # Non-ASCII / ordering / risky-preimage case folding must be refused:
        (F.upper("s") == "SS", "upper"),
        (F.upper("s") == "É", "upper"),
        (F.upper("s") == "HI", "upper"),
        (F.upper("s") > "A", "upper"),
        (F.length(F.upper("s")) == 2, "upper"),
        (F.lower("s") == "i", "lower"),
        (F.lower("s") == "k", "lower"),
        (F.lower("s") == "é", "lower"),
        # Date functions on string inputs parse '2024/01/05' differently than Spark:
        (F.expr("year(s) = 2024"), ("year", "extract(year)")),
        (F.expr("date_add(s, 1) > dt"), ("date_add", "ts_or_ds_add")),
    ]
    if isinstance(session, DuckDBSession):
        # DuckDB 1-arg TRIM strips Unicode spaces like U+00A0 while Spark only strips ASCII space.
        unverified.append((F.trim("s") == "a", "trim"))
    for col, expected_names in unverified:
        names = (expected_names,) if isinstance(expected_names, str) else expected_names
        reasons = unverified_reasons(col)
        assert reasons, f"Expected unverified refusal for {names}"
        assert any(any(nm in r for nm in names) for r in reasons), (names, reasons)

    # Known-safe verified controls, DATE-typed date ops, provably equivalent ASCII upper/lower
    # comparisons, and PostgreSQL text ordering must pass the positive check.
    verified = [
        F.abs("d"),
        F.floor("d"),
        F.ceil("d"),
        F.round("d"),
        F.round("k", 1),
        F.length("s"),
        F.upper("s") == "AB",
        F.upper(F.lower("s")) == "ONE",
        F.lower("s") == "ab",
        F.upper(F.lit("ab")),
        F.ascii("s"),
        F.instr("s", "a"),
        F.substring("s", 1, 2),
        F.left("s", 1),
        F.right("s", 1),
        F.coalesce("k", F.lit(0)),
        F.nullif("id", F.lit(0)),
        F.size("a"),
        F.date_add("dt", 1),
        F.datediff("dt", "dt"),
        F.year("dt"),
        F.month("dt"),
        F.dayofmonth("dt"),
        F.array_append("a", F.lit(3)),
        F.col("s") > "a",
    ]
    if is_pg:
        verified.append(F.trim("s") == "a")
        verified.append(F.upper(F.trim("s")) == "B")
    else:
        verified.append(F.slice("a", 1, 2)[0])
    for col in verified:
        assert unverified_reasons(col) == [], (col, unverified_reasons(col))


def test_review_18a356d_rules_in_get_difference_and_allowlist(session):
    if isinstance(session, PySparkSession):
        pytest.skip("Checks SQLFrame difference and allowlist rules directly")
    F = Functions(session)
    is_pg = isinstance(session, PostgresSession)
    is_duck = isinstance(session, DuckDBSession)
    df = session.createDataFrame(
        [
            (
                1,
                2.5,
                0.1,
                "ab",
                "new",
                datetime.date(2024, 1, 7),
                datetime.datetime(2024, 1, 7, 10, 0, 59),
                '{"a":"hello"}',
            )
        ],
        "id int, d double, f float, s string, c5 char(5), dt date, ts timestamp, js string",
    )
    df = df.withColumn("dec", F.lit("0.1").cast("decimal(10, 2)"))

    def annotate_expr(col):
        query = qualify(df.select(col).expression.copy(), validate_qualify_columns=False)
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(query)
        return query.expressions[0].unalias()

    def value_diffs(col):
        expr = annotate_expr(col)
        return [d for node in expr.walk() if (d := get_difference(node, session))]

    def cond_reasons(col):
        expr = annotate_expr(col)
        return [
            r
            for node in expr.walk()
            if (
                r := get_difference(node, session, expr)
                or get_unverified_function_difference(node, session)
            )
        ]

    # 1. Confirmed Spark-differing functions must be caught by `get_difference` (for stored values).
    confirmed_both = [
        F.months_between("dt", "dt"),
        F.factorial("id"),
        F.typeof("id"),
        F.soundex("s"),
        F.chr("id"),
        F.get_json_object("js", "$.a"),
        F.locate("a", "s", 0),
        F.overlay("s", F.lit("XY"), F.lit(2), F.lit(-1)),
        F.upper("s"),
        F.lower("s"),
        F.col("s").rlike("a$"),
        F.regexp_replace("s", ".", "x"),
        F.date_format("ts", "SSS"),
        F.date_format("ts", "h a"),
        F.to_date("s", "dd-MM-yyyy"),
        F.to_timestamp("s", "yyyy-MM-dd"),
        F.unix_timestamp("s", "dd-MM-yyyy"),
        F.format_string("%s!", "s"),
        F.signum("d"),
        F.expr("floor(d, 1)"),
        F.expr("ceil(d, 1)"),
    ]
    if is_duck:
        confirmed_both.extend(
            [
                F.ln("d"),
                F.log("d"),
                F.log2("d"),
                F.log10("d"),
                F.log1p("d"),
                F.dayname("dt"),
                F.monthname("dt"),
                F.bit_count("id"),
                F.hash("id"),
                F.to_json(F.struct("id")),
                F.trim("s"),
                F.ltrim("s"),
                F.rtrim("s"),
                F.split_part("s", F.lit("."), F.lit(0)),
                F.expr("datediff(month, dt, dt)"),
                F.expr("datediff(quarter, dt, dt)"),
                F.expr("datediff(year, dt, dt)"),
                ~F.col("s").like("a\\_b"),
                F.col("s").like("a\\%b"),
                F.col("s").ilike("a\\_b"),
                F.col("s").like(F.col("s")),
                F.expr("f = 0.1"),
                F.expr("f IN (0.1, 0.2)"),
                F.col("f") == F.col("dec"),
            ]
        )
    if is_pg:
        confirmed_both.extend(
            [
                F.dayofweek("dt"),
                F.second("ts") + 0,
                (F.minute("ts") * 60 + F.second("ts")).cast("int"),
                F.initcap("s"),
                F.endswith("s", F.lit("_b")),
                F.format_number("d", 0),
                F.base64("s"),
                F.unbase64("s"),
                F.round("d", 1),
                F.expr("datediff(week, dt, dt)"),
                F.expr("datediff(quarter, dt, dt)"),
                F.expr("f IN (0.1, 0.2)"),
                F.col("f") == F.col("dec"),
                F.col("s").ilike("é"),
                F.col("s").ilike("k"),
                F.col("s").ilike(F.col("s")),
                F.length("c5"),
                F.array_contains(F.array("c5"), F.col("s")),
                F.concat("c5", F.lit("!")),
                F.right("c5", F.lit(2)),
            ]
        )
    for col in confirmed_both:
        assert value_diffs(col), f"Expected get_difference refusal for {col.expression.sql()}"

    # 2. Safe controls that MUST stay allowed: Python dates, verified datediff units, safe LIKE/ILIKE,
    # Python float literals tagged `is_double`, SQL `date_add(dt, 3)`.
    safe_conds = [
        F.col("dt") == F.lit(datetime.date(2024, 1, 7)),
        F.col("dt") >= F.lit(datetime.date(2024, 1, 7)),
        F.col("dt").isin(datetime.date(2024, 1, 7)),
        F.expr("date_add(dt, 3) > dt"),
        F.expr("datediff(day, dt, dt) = 0"),
        F.col("s").like("a%"),
        F.col("s").ilike("ab"),
        F.col("f") == F.lit(0.1),
        F.col("f").isin(0.1, 0.2),
        F.col("id") * F.lit(0.1) == F.lit(0.3),
    ]
    if is_duck:
        safe_conds.append(F.expr("datediff(week, dt, dt) = 0"))
    if is_pg:
        safe_conds.append(F.expr("datediff(month, dt, dt) = 0"))
        safe_conds.append(F.expr("datediff(year, dt, dt) = 0"))
        assert value_diffs(F.floor(F.second("ts")).cast("int")) == []
    for col in safe_conds:
        assert cond_reasons(col) == [], (col.expression.sql(), cond_reasons(col))

    # 3. Public actionable function names in `get_unverified_function_difference` (no internal SQLGlot names).
    for col, public_name, banned_internal in [
        (F.locate("a", "s", 0), "locate", "str_position"),
        (F.date_format("dt", "SSS"), "date_format", "time_to_str"),
        (F.to_date("s", "dd-MM-yyyy"), "to_date", "ts_or_ds_to_date"),
        (F.to_timestamp("s", "yyyy-MM-dd"), "to_timestamp", "str_to_time"),
        (F.date_trunc("week", "dt"), "date_trunc", "timestamp_trunc"),
        (F.get_json_object("js", "$.a"), "get_json_object", "json_extract"),
        (F.typeof("id"), "typeof", "pg_typeof"),
        (F.expr("date_add(s, 1) > dt"), "date_add", "ts_or_ds_add"),
    ]:
        expr = annotate_expr(col)
        reasons = [
            r for node in expr.walk() if (r := get_unverified_function_difference(node, session))
        ]
        assert reasons, (public_name, expr.sql())
        assert any(f"`{public_name}`" in r for r in reasons), (public_name, reasons)
        assert all(banned_internal not in r for r in reasons), (banned_internal, reasons)


def test_stored_value_allowlist_and_floor_ceil_extremes(session):
    """Verify positive stored-value allowlist messages, Postgres floor(second(timestamp)), and floor/ceil policy."""
    if isinstance(session, PySparkSession):
        pytest.skip("Checks SQLFrame difference and allowlist rules directly")
    F = Functions(session)
    is_pg = isinstance(session, PostgresSession)
    is_duck = isinstance(session, DuckDBSession)
    df = session.createDataFrame(
        [(1, 2.5, "ab", datetime.date(2024, 1, 7), datetime.datetime(2024, 1, 7, 10, 0, 59))],
        "id int, d double, s string, dt date, ts timestamp",
    )

    def annotate_expr(col, extra_types=None):
        query = qualify(df.select(col).expression.copy(), validate_qualify_columns=False)
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(query)
        expr = query.expressions[0].unalias()
        if extra_types:
            for c in expr.find_all(exp.Column):
                if c.name in extra_types:
                    dtype, dialect = extra_types[c.name]
                    c.type = exp.DataType.build(dtype, dialect=dialect)
        return expr

    def stored_unverified(col, extra_types=None):
        expr = annotate_expr(col, extra_types=extra_types)
        return [
            r
            for node in expr.walk()
            if (r := get_unverified_function_difference(node, session, is_condition=False))
        ]

    if is_pg or is_duck:
        membership = F.expr("exists(array(floor(d)), x -> x = 1)")
        reasons = stored_unverified(membership)
        if SQLGLOT_VERSION < (30, 32):
            assert any("`exists`" in reason and "lambda" in reason for reason in reasons)
        else:
            assert not reasons

    # 1. Unverified functions in stored values must report `for affected stored values` (not `conditions`).
    unverified_vals = [
        (F.md5("s"), "md5"),
        (F.sin("d"), "sin"),
        (F.exp("d"), "exp"),
        (F.reverse("s"), "reverse"),
        (F.call_function("same", F.col("s")), "same"),
        (F.expr("custom_macro(id)"), "custom_macro"),
    ]
    if is_duck or is_pg:
        unverified_vals.append((F.unix_seconds("ts"), "unix_seconds"))
    for col, name in unverified_vals:
        reasons = stored_unverified(col)
        assert reasons, (name, col.expression.sql())
        assert any(f"`{name}`" in r and "for affected stored values" in r for r in reasons), (
            name,
            reasons,
        )

    # 2. Postgres FLOOR(EXTRACT(SECOND FROM ts)) is verified ONLY for timezone-free TIMESTAMP,
    # NOT for raw EXTRACT(SECOND) or TIMESTAMPTZ.
    if is_pg:
        assert (
            stored_unverified(
                F.floor(F.second("ts")), extra_types={"ts": ("timestamp_ntz", "spark")}
            )
            == []
        )
        assert (
            stored_unverified(
                F.floor(F.second("ts")), extra_types={"ts": ("timestamp", "postgres")}
            )
            == []
        )
        assert stored_unverified(F.second("ts"), extra_types={"ts": ("timestamp_ntz", "spark")})
        assert stored_unverified(
            F.floor(F.second("ts")), extra_types={"ts": ("timestamptz", "postgres")}
        )

    # 3. Unscaled floor/ceil stay allowed on extreme float/double values (native engine result on
    # ±Infinity and out-of-BIGINT-range values per owner policy; NaN rewritten to 0 in statements.py),
    # while scaled floor/ceil remain refused.
    for val in (
        F.lit(float("inf")),
        F.lit(float("-inf")),
        F.lit("Infinity").cast("double"),
        F.lit("-Infinity").cast("double"),
        F.lit(1e30),
        F.lit(-1e30),
        F.lit(9223372036854775808.0),
    ):
        for fn in (F.floor, F.ceil):
            col = fn(val)
            expr = annotate_expr(col)
            assert [
                r
                for node in expr.walk()
                if (
                    r := get_difference(node, session)
                    or get_unverified_function_difference(node, session, is_condition=False)
                )
            ] == []
    for bad_col in (F.expr("floor(d, 1)"), F.expr("ceil(d, 1)")):
        expr = annotate_expr(bad_col)
        assert [r for node in expr.walk() if (r := get_difference(node, session))]

    # 4. date_add / date_sub on a real DATE column return a DATE (not text), so storing into a DATE
    # column must not be falsely refused as IS_OTHER_DATE; text inputs remain refused.
    for expr_sql in ("date_add(dt, 1)", "date_sub(dt, 1)"):
        expr = annotate_expr(F.expr(expr_sql), extra_types={"dt": ("date", "spark")})
        assert get_difference(exp.Cast(this=expr, to=exp.DataType.build("date")), session) is None
    bad_date_add = annotate_expr(F.expr("date_add(s, 1)"), extra_types={"s": ("varchar", "spark")})
    assert (
        get_difference(exp.Cast(this=bad_date_add, to=exp.DataType.build("date")), session)
        is not None
    )

    # 5. Storing floor(double) + 0 into VARCHAR must still be detected as a double-to-text mismatch
    # even on older SQLGlot versions where Add(Floor(...), 0) has UNKNOWN annotated type.
    floor_plus_zero = annotate_expr(F.floor("d") + 0, extra_types={"d": ("double", "spark")})
    diff = get_difference(exp.Cast(this=floor_plus_zero, to=exp.DataType.build("varchar")), session)
    assert diff is not None and "as text" in diff

    # Indexing a transform preserves its result: integral for BIGINT, still a float for text.
    if is_duck:
        for fn in (F.floor, F.ceil, F.round):
            element = annotate_expr(F.transform(F.array("d"), lambda x: fn(x))[0])
            assert (
                get_difference(
                    exp.Cast(this=element.copy(), to=exp.DataType.build("bigint")), session
                )
                is None
            )
            reason = get_difference(
                exp.Cast(this=element.copy(), to=exp.DataType.build("varchar")), session
            )
            assert reason is not None and "as text" in reason
        fraction = annotate_expr(F.transform(F.array("d"), lambda x: x / 4)[0])
        assert get_difference(exp.Cast(this=fraction, to=exp.DataType.build("bigint")), session)


@pytest.mark.parametrize(
    "sql, engines, reason",
    [
        ("s ILIKE '_stanbul'", BOTH, "ILIKE"),
        ("s ILIKE 'i%'", BOTH, "ILIKE"),
        ("s ILIKE 'οδοσ'", BOTH, "ILIKE"),
        ("s ILIKE 'ab%'", BOTH, None),
        ("'istanbul' ILIKE '_stanbul'", BOTH, None),
        ("s LIKE 'a!_%' ESCAPE '!'", BOTH, None),
        ("s LIKE 'a!x' ESCAPE '!'", BOTH, "escape"),
        ("c = s", ("postgres",), "char"),
        ("upper(c) = 'AB'", ("postgres",), "char"),
        ("cast(c as string)", ("postgres",), "char"),
        ("coalesce(f, 0.1) = 0.1", ("duckdb",), "float"),
        ("f + 0.1 > 0.2", ("duckdb",), "float"),
        ("greatest(f, 0.1) = 0.1", ("duckdb",), "float"),
        ("if(id > 0, f, 0.1) = 0.1", ("duckdb",), "float"),
        ("array_contains(array(0.1, 0.2), f)", ("duckdb",), "float"),
        ("coalesce(f, 0.5) = 0.5", ("duckdb",), None),
        ("if(f = 0.5, 0.1, 0.2)", ("duckdb",), None),
    ],
)
def test_composed_write_differences(session, sql, engines, reason):
    if isinstance(session, PySparkSession) or session.execution_dialect_name not in engines:
        pytest.skip("Checks SQLFrame's engine-specific expression rules")
    expr = sqlglot.parse_one(sql, read="spark")
    for column in expr.find_all(exp.Column):
        column.type = exp.DataType.build(
            {"f": "float", "id": "int", "s": "text", "c": "char(5)"}[column.name]
        )
    for condition in (expr, None):
        reasons = [r for n in expr.walk() if (r := get_difference(n, session, condition))]
        if reason is None:
            assert not reasons
        else:
            assert any(reason in r for r in reasons), reasons


@pytest.mark.parametrize("number", [0.1, 0.5])
def test_array_comparison_precision(session, number):
    if not isinstance(session, DuckDBSession):
        pytest.skip("DuckDB array element coercion")
    F = Functions(session)
    f = F.col("f")
    fa = F.col("fa")
    other = F.array(F.lit(number))

    def check(column, loses_precision):
        expr = column.expression.unalias()
        for c in expr.find_all(exp.Column):
            c.type = exp.DataType.build("float" if c.name == "f" else "array<float>")
        reason = get_difference(expr, session, expr)
        if loses_precision:
            assert reason and "float" in reason, expr
        else:
            assert reason is None, expr

    check(F.expr(f"array_contains(fa, {number})"), number == 0.1)
    for comparison in (fa == other, other == fa, F.array(f) == other, fa.isin(other)):
        check(comparison, number == 0.1 and DUCKDB_VERSION < (2,))
    check(F.expr(f"array(fa) = array(array({number}))"), number == 0.1)
    check(F.expr(f"array_contains(array(fa),array({number}))"), number == 0.1)
    check(f == number, False)
    check(F.array_contains(fa, number), False)
    check(F.array(f.cast("double")) == other, False)


def test_rounded_lookup_type(session):
    if not isinstance(session, DuckDBSession):
        pytest.skip("Check the Spark type used when preparing a DuckDB write")
    F = Functions(session)
    d = F.col("d")
    for item in (
        F.array(F.floor(d))[0],
        F.array(F.array(F.ceil(d)))[0][0],
        F.when(d > 0, F.array(F.floor(d))).otherwise(F.array(F.lit(1)))[0],
        F.coalesce(F.array(F.ceil(d)), F.array(F.floor(d)))[0],
        F.coalesce(F.transform(F.array(d), lambda x: F.floor(x)), F.array(F.lit(0)))[0],
        F.transform(F.transform(F.array(d), lambda x: F.floor(x)), lambda x: x + 0)[0],
        F.transform(F.coalesce(F.array(F.ceil(d)), F.array(F.lit(0))), lambda x: x)[0],
        F.transform(F.array(d), lambda x: F.floor(x))[0],
    ):
        value = F.round(item * 1).expression.unalias()
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(value)
        assert _is_integer_result(value), value
    for item in (
        F.array(F.floor(d), d)[0],
        F.transform(F.array(d), lambda x: F.round(x))[0],
        F.coalesce(F.array(F.floor(d)), F.array(d))[0],
    ):
        value = F.round(item * 1).expression.unalias()
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(value)
        assert not _is_integer_result(value), value


def test_rounded_array_consumer_type(session):
    if not isinstance(session, (DuckDBSession, PostgresSession)):
        pytest.skip("Check the Spark type used by the statement writers")
    F = Functions(session)
    d = F.col("d").cast("double")

    def consumed(array):
        values = F.coalesce(array, F.array(F.lit(1)))
        if isinstance(session, DuckDBSession):
            return (F.slice(values, 1, 1)[0],)
        return F.array_min(values), F.array_max(values)

    for argument, integral in ((F.floor(d), True), (F.ceil(d), True), (d, False)):
        for item in consumed(F.array(argument)):
            value = F.round(item * 1).expression.unalias()
            ContainerTypeAnnotator(schema=MappingSchema()).annotate(value)
            assert _is_integer_result(value) is integral, value


def test_rounded_array_consumer_sql_functions(session):
    if not isinstance(session, PostgresSession):
        pytest.skip("These Spark functions have no direct Postgres equivalent")
    for sql in (
        "array_min(a)",
        "array_max(a)",
        "slice(a, 1, 2)",
        "array_compact(a)",
        "array_distinct(a)",
        "array_except(a, a)",
        "array_intersect(a, a)",
        "json_object_keys(j)",
        "sort_array(a)",
        "array_sort(a)",
    ):
        call = sqlglot.parse_one(sql, dialect="spark")
        assert get_unverified_function_difference(call, session, is_condition=False)


@pytest.mark.parametrize(
    "array",
    [
        "array_compact(array({value}))",
        "nullif(array({value}), array(cast(0 as bigint)))",
    ],
)
def test_rounded_array_origin(session, array):
    if not isinstance(session, DuckDBSession):
        pytest.skip("DuckDB extrema over a transformed array")
    for value, integral in (
        ("floor(cast(d as double))", True),
        ("ceil(cast(d as double))", True),
        ("cast(d as double)", False),
    ):
        sql = f"round(array_min({array.format(value=value)}) * 1)"
        expression = sqlglot.parse_one(sql, dialect="spark")
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(expression)
        assert _is_integer_result(expression) is integral, expression


@pytest.mark.parametrize(
    "removed, keeps_long",
    [("0", True), ("cast(0 as bigint)", True), ("cast(0 as double)", False)],
)
def test_removed_array_origin(session, removed, keeps_long):
    if not isinstance(session, (DuckDBSession, PostgresSession)):
        pytest.skip("DuckDB and Postgres write checks")
    for value, integral in (
        ("floor(cast(d as double))", keeps_long),
        ("ceil(cast(d as double))", keeps_long),
        ("cast(d as double)", False),
    ):
        expression = sqlglot.parse_one(
            f"round(array_remove(array({value}), {removed})[0] * 1)", dialect="spark"
        )
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(expression)
        assert _is_integer_result(expression) is integral, expression


def test_parsed_array_union_in_statement(session):
    if not isinstance(session, (DuckDBSession, PostgresSession)):
        pytest.skip("DuckDB and Postgres write checks")
    call = sqlglot.parse_one("array_union(array(1), array(2))", dialect="spark")
    assert get_unverified_function_difference(call, session, is_condition=False)


@pytest.mark.parametrize("removed", ["double", "float", "bigint"])
def test_remove_numeric_coercion(session, removed):
    if not isinstance(session, (DuckDBSession, PostgresSession)):
        pytest.skip("DuckDB and Postgres write checks")
    for sql in (
        f"array_remove(array(cast(b as bigint)), cast(0 as {removed}))[0]",
        f"array_remove(cast(ba as array<bigint>), cast(0 as {removed}))[0]",
        f"transform(cast(ba as array<bigint>), x -> array_remove(array(x), cast(0 as {removed}))[0])[0]",
    ):
        expression = sqlglot.parse_one(f"round({sql} * 1)", dialect="spark")
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(expression)
        assert _is_double(expression.this) is (removed != "bigint"), expression


@pytest.mark.parametrize(
    "sql",
    [
        "map(1,1)",
        "map_keys(map(1,1))",
        "arrays_zip(array(1),array(2))",
        "regexp_extract_all('abc','(a)',1)",
        "split('abc','x')",
    ],
)
def test_dialect_specific_array_calls(session, sql):
    if not isinstance(session, (DuckDBSession, PostgresSession)):
        pytest.skip("DuckDB and Postgres write checks")
    call = sqlglot.parse_one(sql, dialect="spark")
    for condition in (True, False):
        reason = get_unverified_function_difference(call, session, is_condition=condition)
        assert bool(reason) is isinstance(session, PostgresSession)


@pytest.mark.parametrize(
    "value, integral",
    [
        ("floor(cast(d as double))", True),
        ("ceil(cast(d as double))", True),
        ("cast(d as double)", False),
        ("cast(d as decimal(20,0))", False),
    ],
)
def test_nullif_result_type(value, integral):
    # Spark coerces the arguments for comparison but returns the first
    # argument (or a NULL of its type). SQLGlot can infer DOUBLE for FLOOR.
    for other in ("0L", "cast(0 as double)"):
        expression = sqlglot.parse_one(f"nullif({value}, {other}) - 1", dialect="spark")
        ContainerTypeAnnotator(schema=MappingSchema()).annotate(expression)
        assert _is_integer_result(expression) is integral
