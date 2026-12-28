"""The SQL text of Python lambdas. tests/lambda_cases.py has the rows that such SQL returns."""

import pytest

from sqlframe.standalone import StandaloneSession
from sqlframe.standalone import functions as SF

pytest_plugins = ["tests.common_fixtures", "tests.unit.standalone.fixtures"]


@pytest.mark.parametrize(
    "expression, expected",
    [
        (SF.transform("a", lambda x: x + 1), "TRANSFORM(a, x -> (x + 1))"),
        (SF.transform("a", lambda x: x + SF.col("y")), "TRANSFORM(a, x -> (x + y))"),
        (SF.transform("a", lambda x: x + SF.col("x")), "TRANSFORM(a, x_1 -> (x_1 + x))"),
        (
            SF.transform("a", lambda x: x + SF.col("x") + SF.col("x_1")),
            "TRANSFORM(a, x_2 -> ((x_2 + x) + x_1))",
        ),
        (
            SF.zip_with("a", "b", lambda x, y: x + y + SF.col("y")),
            "ZIP_WITH(a, b, (x, y_1) -> ((x + y_1) + y))",
        ),
        (
            SF.zip_with("a", "b", lambda x, x_1: x + x_1 + SF.col("x")),
            "ZIP_WITH(a, b, (x_2, x_1) -> ((x_2 + x_1) + x))",
        ),
    ],
)
def test_parameter_is_renamed_only_when_names_clash(expression, expected):
    assert expression.column_expression.sql(dialect="spark") == expected


def test_parameter_is_renamed_when_only_the_case_differs(sqlf_sf: StandaloneSession):
    expression = SF.transform("a", lambda x: x + SF.col("x")).column_expression

    assert expression.sql(dialect="snowflake") == "TRANSFORM(A, X_1 -> (X_1 + X))"


@pytest.mark.parametrize(
    "dialect, optimize, expected",
    [
        ("spark", True, "TRANSFORM(`t`.`a`, `e` -> `e` + `t`.`x`)"),
        ("spark", False, "TRANSFORM(`a`, `e` -> (`e` + `x`))"),
        ("oracle", True, 'TRANSFORM("t"."a", "e" -> "e" + "t"."x")'),
        ("oracle", False, 'TRANSFORM("A", "E" -> ("E" + "X"))'),
    ],
)
def test_parameter_is_quoted_like_a_column(
    standalone_session: StandaloneSession, dialect, optimize, expected
):
    standalone_session.catalog.add_table("t", {"x": "BIGINT", "a": "ARRAY<BIGINT>"})
    df = standalone_session.table("t").select(
        SF.transform("a", lambda e: e + SF.col("x")).alias("r")
    )

    assert expected in df.sql(dialect=dialect, optimize=optimize, pretty=False)
