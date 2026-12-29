import typing as t

import pytest
from sqlglot import exp, parse_one

from sqlframe.base.ordering import get_variables, is_aggregate, is_constant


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
