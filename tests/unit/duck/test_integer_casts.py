"""
The SQL of casts to whole numbers.

tests/integration/engines/duck/test_duckdb_integer_casts.py compares the values with PySpark.
"""

import pytest
from sqlglot import parse_one

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


def cast_sql(session, value, target="INT"):
    """The SQL of a cast, before and after SQLFrame's own changes."""
    expression = parse_one(
        f"SELECT CAST({value} AS {target}) AS x FROM ("
        " SELECT CAST(a AS INT) AS i, CAST(a AS STRING) AS s, CAST(a AS DOUBLE) AS d,"
        " CAST(a AS DECIMAL(20, 5)) AS n, CAST(a AS ARRAY<DOUBLE>) AS l, a AS u FROM t) AS v",
        read="spark",
    )
    original = expression.copy()
    sql = session._to_sql(expression, quote_identifiers=False)

    assert expression == original
    return [query.split(" AS x FROM ")[0][7:] for query in (original.sql(dialect="duckdb"), sql)]


@pytest.mark.parametrize(
    "value",
    [
        "7",
        "'7'",
        "NULL",
        "i",
        "s",
        "i > 1.5",
        "-(i + 1) * 2",
        "COALESCE(i, 0)",
        "CASE WHEN d > 1 THEN i ELSE 0 END",
        "COUNT(d)",
        "SUM(i)",
        "MAX(i) OVER (PARTITION BY d)",
        "ROW_NUMBER() OVER (ORDER BY d)",
        "LENGTH(s)",
        "CAST(d AS DATE)",
        "CONCAT(s, '1')",
    ],
)
def test_cast_without_a_fraction_is_unchanged(session, value):
    before, after = cast_sql(session, value)

    assert after == before


@pytest.mark.parametrize(
    "value, target, expected",
    [
        ("d", "INT", "TRY_CAST(TRUNC(d) AS INT)"),
        ("d", "BIGINT", "TRY_CAST(TRUNC(d) AS BIGINT)"),
        ("n", "BIGINT", "TRY_CAST(TRUNC(n) AS BIGINT)"),
        # Spark casts a decimal to anything smaller than BIGINT through a double
        ("n", "INT", "TRY_CAST(TRUNC(CAST(n AS DOUBLE)) AS INT)"),
        ("SQRT(i)", "INT", "TRY_CAST(TRUNC(SQRT(i)) AS INT)"),
        ("l", "ARRAY<INT>", "[TRY_CAST(TRUNC(e) AS INT) FOR e IN l]"),
        ("(SELECT SQRT(2))", "INT", "TRY_CAST(TRUNC((SELECT SQRT(2))) AS INT)"),
        ("d", "STRING", "TRY_CAST(d AS TEXT)"),
        ("d", "DECIMAL(10, 0)", "TRY_CAST(d AS DECIMAL(10, 0))"),
    ],
)
def test_cast_of_a_known_type(session, value, target, expected):
    assert cast_sql(session, value, target)[1] == expected


def test_cast_of_an_unknown_type(session):
    # Only DuckDB knows the types of a table
    session._conn.execute(
        "CREATE TABLE t AS SELECT 1.5::DOUBLE AS d, -2.7::DECIMAL(9, 2) AS n, '7' AS s, TRUE AS b,"
        " 9007199254740993 AS i, 0.75::DECIMAL(2, 2) AS f, [1.5, NULL] AS l"
    )
    session.table("t").createOrReplaceTempView("v")
    df = session.sql(
        "SELECT CAST(d AS INT) AS d, CAST(n AS INT) AS n, CAST(s AS INT) AS s, CAST(b AS INT) AS b,"
        " CAST(i AS BIGINT) AS i, CAST(f AS BIGINT) AS f, CAST(l AS ARRAY<INT>) AS l,"
        " CAST(SIGN(CAST(d AS INT)) AS INT) AS nested,"
        " CAST((SELECT MAX(d) FROM v) AS INT) AS subquery,"
        " CAST(SIGN(CAST((SELECT MAX(d) FROM v) AS INT)) AS INT) AS nested_subquery FROM v"
    )
    expected = (1, -2, 7, 1, 9007199254740993, 0, [1, None], 1, 1, 1)

    assert tuple(df.collect()[0]) == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


def test_sql_stays_short_when_casts_are_nested(session):
    value = "a"
    for _ in range(8):
        value = f"CAST(F({value}) AS INT)"

    sql = session._to_sql(parse_one(f"SELECT {value} AS a FROM t", read="spark"))

    assert len(sql) < 8 * 500


@pytest.mark.parametrize("dialect", ["spark", "databricks", "bigquery", "postgres", "snowflake"])
def test_other_dialects_are_unchanged(session, dialect):
    df = session.createDataFrame([(1.5, [1.5])], "a double, l array<double>")
    df = df.select(F.col("a").cast("int").alias("a"), F.col("l").cast("array<int>").alias("l"))

    for optimize in (True, False):
        sql = df.sql(dialect=dialect, optimize=optimize)
        assert "TRUNC" not in sql and "TYPEOF" not in sql
