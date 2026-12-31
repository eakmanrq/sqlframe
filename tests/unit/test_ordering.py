import typing as t

import pytest
from sqlglot import exp, parse_one

from sqlframe.base.ordering import get_variables, has_no_effect, is_aggregate, is_constant
from sqlframe.standalone import functions as F


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("a", []),
        ("ABS(SUM(a)) + b", ["SUM(a)"]),
        ("ABS(a) + UNKNOWN(b)", ["UNKNOWN(b)"]),
        ("SUM(a) FILTER(WHERE b > 1)", ["SUM(a) FILTER(WHERE b > 1)", "SUM(a)"]),
        ("SUM(a) OVER (PARTITION BY MIN(b) ORDER BY MAX(c))", ["MIN(b)", "MAX(c)"]),
        ("LAST(a) IGNORE NULLS OVER (ORDER BY b)", []),
        ("UNKNOWN(a) OVER (ORDER BY b)", []),
    ],
)
def test_is_aggregate(expression: str, expected: t.List[str]):
    nodes = parse_one(expression, dialect="spark").walk()
    assert [node.sql(dialect="spark") for node in nodes if is_aggregate(node)] == expected


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("1", True),
        ("NULL", True),
        ("CAST('1' AS INT) + 2", True),
        ("CASE WHEN TRUE AND FALSE THEN 1 ELSE 2 END", True),
        ("a", False),
        ("CAST(a AS INT)", False),
        ("RAND()", False),
        ("CASE WHEN TRUE THEN RAND() END", False),
        ("COUNT(1)", False),
        ("(SELECT 1)", False),
    ],
)
def test_is_constant(expression: str, expected: bool):
    assert is_constant(parse_one(expression, dialect="spark")) == expected


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("FILTER(a, x -> x > b)", {"x"}),
        ("AGGREGATE(a, 0, (x, y) -> x + y)", {"x", "y"}),
        ("(SELECT MAX(x) FROM UNNEST(t.a) AS x)", {"x"}),
        ("ARRAY(SELECT x FROM UNNEST(a) AS x WITH OFFSET AS y WHERE y > b)", {"x", "y"}),
        ("(SELECT a)", set()),
    ],
)
def test_get_variables(expression: str, expected: t.Set[str]):
    scope = parse_one(expression, dialect="bigquery").find(exp.Lambda, exp.Select)
    assert scope is not None
    assert get_variables(scope) == expected


@pytest.mark.parametrize(
    "get_column, expected, expected_if_changed",
    [
        # The position of a column
        (lambda: F.lit(1), False, False),
        (lambda: F.lit(1).desc(), False, False),
        # A constant, because it has an alias
        (lambda: F.lit(1).alias("a"), True, True),
        (lambda: F.lit(1).alias("a").asc(), True, True),
        (lambda: F.lit(1).alias("a").desc(), True, True),
        (lambda: F.lit(1).alias("a").asc_nulls_last(), True, True),
        (lambda: F.expr("1 AS a").desc_nulls_first(), True, True),
        (lambda: F.when(F.lit(True), 1).desc(), True, True),
        # SQLGlot turns this constant into a position
        (lambda: F.lit(1) + 0, False, True),
        (lambda: (F.lit(1) + 0).asc(), False, True),
        (lambda: F.col("a").alias("b").asc(), False, False),
        (lambda: F.abs("a").desc(), False, False),
    ],
)
def test_has_no_effect(get_column: t.Callable, expected: bool, expected_if_changed: bool):
    key = get_column().expression

    for node in (key, key.copy()):
        assert has_no_effect(node, is_changed=False) == expected
        assert has_no_effect(node, is_changed=True) == expected_if_changed
